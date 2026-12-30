//! Атомарный чекпоинт WAL и durable-журнал DLQ.
//!
//! Чекпоинт записывается через временный файл, `sync_all`, атомарный `rename` и `fsync`
//! директории. DLQ хранится отдельным append-only журналом, чтобы retention сегментов WAL
//! не удалял отклонённые батчи и их причины.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use crc32c::crc32c;

use rouse_core::{BatchId, BatchMetadata};

use crate::error::OutboxError;
use crate::outbox::{BodyKind, Checkpoint, DlqEntry, DlqReason, OutboxEntry};

use super::frame::{append_columns_ext, decode_columns_ext, has_columns_ext};
use super::metrics::{WalMetrics, WalSyncFile, timed_sync_data};

const CHECKPOINT_MAGIC: [u8; 4] = *b"RWC1";
const CHECKPOINT_VERSION: u8 = 1;
const CHECKPOINT_LEN: usize = 4 + 1 + 8 + 8 + 8 + 8 + 4;

/// Метаданные чекпоинта на диске.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DiskCheckpoint {
    pub checkpoint: Checkpoint,
    /// Идентификатор следующего сегмента для ротации.
    pub next_segment_id: u64,
}

impl DiskCheckpoint {
    pub const fn empty() -> Self {
        Self {
            checkpoint: Checkpoint {
                last_sequence: 0,
                contiguous_sequence: 0,
                pending_count: 0,
                dlq_count: 0,
                pending_bytes: 0,
                oldest_unacked_unix_ms: None,
            },
            next_segment_id: 1,
        }
    }

    fn encode(&self) -> [u8; CHECKPOINT_LEN] {
        let mut buf = [0u8; CHECKPOINT_LEN];
        buf[0..4].copy_from_slice(&CHECKPOINT_MAGIC);
        buf[4] = CHECKPOINT_VERSION;
        buf[5..13].copy_from_slice(&self.checkpoint.last_sequence.to_le_bytes());
        buf[13..21].copy_from_slice(&self.checkpoint.contiguous_sequence.to_le_bytes());
        buf[21..29].copy_from_slice(&self.checkpoint.dlq_count.to_le_bytes());
        buf[29..37].copy_from_slice(&self.next_segment_id.to_le_bytes());
        let crc = crc32c(&buf[..37]);
        buf[37..41].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    fn decode(buf: &[u8; CHECKPOINT_LEN]) -> Result<Self, OutboxError> {
        if buf[0..4] != CHECKPOINT_MAGIC {
            return Err(OutboxError::Codec(
                "неверная сигнатура чекпоинта".to_owned(),
            ));
        }
        if buf[4] != CHECKPOINT_VERSION {
            return Err(OutboxError::Codec(
                "неподдерживаемая версия чекпоинта".to_owned(),
            ));
        }
        let expected_crc = u32::from_le_bytes(
            buf[37..41]
                .try_into()
                .map_err(|_| OutboxError::Codec("неверная длина чекпоинта".to_owned()))?,
        );
        if crc32c(&buf[..37]) != expected_crc {
            return Err(OutboxError::Codec(
                "CRC32C чекпоинта не совпадает".to_owned(),
            ));
        }
        let read_u64 = |range: std::ops::Range<usize>| -> Result<u64, OutboxError> {
            Ok(u64::from_le_bytes(buf[range].try_into().map_err(|_| {
                OutboxError::Codec("некорректное поле чекпоинта".to_owned())
            })?))
        };
        Ok(Self {
            checkpoint: Checkpoint {
                last_sequence: read_u64(5..13)?,
                contiguous_sequence: read_u64(13..21)?,
                pending_count: 0,
                dlq_count: read_u64(21..29)?,
                pending_bytes: 0,
                oldest_unacked_unix_ms: None,
            },
            next_segment_id: read_u64(29..37)?,
        })
    }
}

pub(crate) fn checkpoint_path(dir: &Path) -> PathBuf {
    dir.join("checkpoint.bin")
}

pub(crate) fn dlq_path(dir: &Path) -> PathBuf {
    dir.join("dlq.log")
}

/// Атомарно заменяет файл чекпоинта и синхронизирует директорию.
pub(crate) fn write_atomic_checkpoint(
    dir: &Path,
    state: &DiskCheckpoint,
) -> Result<(), OutboxError> {
    let tmp_path = dir.join("checkpoint.bin.tmp");
    let final_path = checkpoint_path(dir);
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;
        file.write_all(&state.encode())?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp_path, &final_path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Читает чекпоинт, если он существует. При отсутствии возвращает `Ok(None)`.
pub(crate) fn read_checkpoint(dir: &Path) -> Result<Option<DiskCheckpoint>, OutboxError> {
    let path = checkpoint_path(dir);
    match std::fs::read(&path) {
        Ok(bytes) => {
            let arr: &[u8; CHECKPOINT_LEN] = bytes.as_slice().try_into().map_err(|_| {
                OutboxError::Codec(format!("некорректный размер файла {}", path.display()))
            })?;
            Ok(Some(DiskCheckpoint::decode(arr)?))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(OutboxError::Io(err)),
    }
}

/// Кодирует запись DLQ: заголовок с CRC32C + метаданные + причина + payload.
///
/// При непустом `columns` или `body_kind != Standard` блок расширения дописывается внутрь
/// `meta`-секции (`meta_len` и CRC покрывают его); при дефолте формат побайтово прежний.
fn encode_dlq_record(entry: &DlqEntry) -> Result<Vec<u8>, OutboxError> {
    let mut meta = Vec::new();
    entry
        .entry
        .metadata
        .encode(&mut meta)
        .map_err(|e| OutboxError::Codec(e.to_string()))?;
    if has_columns_ext(entry.entry.body_kind, &entry.entry.columns) {
        append_columns_ext(&mut meta, entry.entry.body_kind, &entry.entry.columns)?;
    }
    let mut reason = Vec::new();
    encode_reason(&entry.reason, &mut reason);
    let payload = &entry.entry.payload;
    let mut header = Vec::with_capacity(28);
    header.extend_from_slice(&entry.entry.sequence.to_le_bytes());
    header.extend_from_slice(&(meta.len() as u32).to_le_bytes());
    header.extend_from_slice(&(reason.len() as u32).to_le_bytes());
    header.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    let mut crc = crc32c(&header);
    crc = crc32c_append(crc, &meta);
    crc = crc32c_append(crc, &reason);
    crc = crc32c_append(crc, payload);
    header.extend_from_slice(&crc.to_le_bytes());
    header.extend_from_slice(&meta);
    header.extend_from_slice(&reason);
    header.extend_from_slice(payload);
    Ok(header)
}

fn crc32c_append(crc: u32, data: &[u8]) -> u32 {
    crc32c::crc32c_append(crc, data)
}

fn encode_reason(reason: &DlqReason, out: &mut Vec<u8>) {
    let category = reason.category.as_bytes();
    let message = reason.message.as_bytes();
    out.extend_from_slice(&(category.len() as u32).to_le_bytes());
    out.extend_from_slice(category);
    out.extend_from_slice(&reason.http_status.unwrap_or(0).to_le_bytes());
    out.push(u8::from(reason.http_status.is_some()));
    out.extend_from_slice(&reason.clickhouse_code.unwrap_or(0).to_le_bytes());
    out.push(u8::from(reason.clickhouse_code.is_some()));
    out.extend_from_slice(&(message.len() as u32).to_le_bytes());
    out.extend_from_slice(message);
}

fn decode_reason(bytes: &[u8]) -> Result<(DlqReason, usize), OutboxError> {
    let mut pos = 0usize;
    let read_u32 = |bytes: &[u8], pos: &mut usize| -> Result<u32, OutboxError> {
        let end = pos
            .checked_add(4)
            .ok_or_else(|| OutboxError::Codec("переполнение DLQ".into()))?;
        let raw = bytes
            .get(*pos..end)
            .ok_or_else(|| OutboxError::Codec("обрезанная причина DLQ".into()))?;
        *pos = end;
        Ok(u32::from_le_bytes(
            raw.try_into()
                .map_err(|_| OutboxError::Codec("DLQ u32".into()))?,
        ))
    };
    let category_len = read_u32(bytes, &mut pos)? as usize;
    let category = read_utf8(bytes, &mut pos, category_len)?;
    let http_end = pos
        .checked_add(2)
        .ok_or_else(|| OutboxError::Codec("переполнение DLQ".into()))?;
    let http_raw = u16::from_le_bytes(
        bytes
            .get(pos..http_end)
            .ok_or_else(|| OutboxError::Codec("обрезанный http_status в DLQ".into()))?
            .try_into()
            .map_err(|_| OutboxError::Codec("DLQ u16".into()))?,
    );
    pos = http_end;
    let has_http = *bytes
        .get(pos)
        .ok_or_else(|| OutboxError::Codec("DLQ http flag".into()))?;
    pos += 1;
    let code_raw = read_u32(bytes, &mut pos)?;
    let has_code = *bytes
        .get(pos)
        .ok_or_else(|| OutboxError::Codec("DLQ code flag".into()))?;
    pos += 1;
    let msg_len = read_u32(bytes, &mut pos)? as usize;
    let message = read_utf8(bytes, &mut pos, msg_len)?;
    Ok((
        DlqReason {
            category,
            http_status: (has_http != 0).then_some(http_raw),
            clickhouse_code: (has_code != 0).then_some(code_raw),
            message,
        },
        pos,
    ))
}

fn read_utf8(bytes: &[u8], pos: &mut usize, len: usize) -> Result<String, OutboxError> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| OutboxError::Codec("переполнение DLQ".into()))?;
    let slice = bytes
        .get(*pos..end)
        .ok_or_else(|| OutboxError::Codec("обрезанная строка DLQ".into()))?;
    *pos = end;
    String::from_utf8(slice.to_vec())
        .map_err(|_| OutboxError::Codec("невалидный UTF-8 в DLQ".into()))
}

/// Открывает (или создаёт) `dlq.log` для дозаписи и синхронизирует директорию при создании.
pub(crate) fn open_dlq_file(dir: &Path) -> Result<File, OutboxError> {
    let path = dlq_path(dir);
    let existed = path.exists();
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(&path)?;
    if !existed {
        File::open(dir)?.sync_all()?;
    }
    Ok(file)
}

/// Добавляет запись в durable DLQ-журнал и выполняет `fdatasync`.
/// При ошибке записи хвост файла откатывается к исходной длине; при неудаче отката
/// возвращает [`OutboxError::Broken`] (actor переводит WAL в fail-stop режим).
pub(crate) fn append_dlq_record(
    file: &mut File,
    entry: &DlqEntry,
    metrics: &WalMetrics,
) -> Result<(), OutboxError> {
    let record = encode_dlq_record(entry)?;
    let offset = file.seek(SeekFrom::End(0))?;
    if let Err(err) = file
        .write_all(&record)
        .and_then(|()| timed_sync_data(file, metrics, WalSyncFile::Dlq))
    {
        if file.set_len(offset).is_err() || file.seek(SeekFrom::End(0)).is_err() {
            return Err(OutboxError::Broken(format!(
                "не удалось откатить хвост dlq.log: {err}"
            )));
        }
        return Err(OutboxError::Io(err));
    }
    Ok(())
}

/// Читает все целостные записи DLQ-журнала при восстановлении.
pub(crate) fn read_dlq_records(path: &Path) -> Result<Vec<DlqEntry>, OutboxError> {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(OutboxError::Io(err)),
    };
    let mut data = Vec::new();
    file.read_to_end(&mut data)?;
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 32 <= data.len() {
        let start = pos;
        let sequence = u64::from_le_bytes(
            data[pos..pos + 8]
                .try_into()
                .map_err(|_| OutboxError::Codec("dlq seq".into()))?,
        );
        let meta_len = u32::from_le_bytes(
            data[pos + 8..pos + 12]
                .try_into()
                .map_err(|_| OutboxError::Codec("dlq meta".into()))?,
        ) as usize;
        let reason_len = u32::from_le_bytes(
            data[pos + 12..pos + 16]
                .try_into()
                .map_err(|_| OutboxError::Codec("dlq reason".into()))?,
        ) as usize;
        let payload_len = u64::from_le_bytes(
            data[pos + 16..pos + 24]
                .try_into()
                .map_err(|_| OutboxError::Codec("dlq payload".into()))?,
        );
        let expected_crc = u32::from_le_bytes(
            data[pos + 24..pos + 28]
                .try_into()
                .map_err(|_| OutboxError::Codec("dlq crc".into()))?,
        );
        let total = 28usize
            .checked_add(meta_len)
            .and_then(|v| v.checked_add(reason_len))
            .and_then(|v| {
                usize::try_from(payload_len)
                    .ok()
                    .and_then(|p| v.checked_add(p))
            })
            .ok_or(OutboxError::FrameOverflow)?;
        if start + total > data.len() {
            // Неполный хвост DLQ после аварийной остановки игнорируется.
            break;
        }
        let body = &data[start + 28..start + total];
        let mut crc = crc32c(&data[start..start + 24]);
        crc = crc32c_append(crc, body);
        if crc != expected_crc {
            break;
        }
        let (metadata, consumed) = BatchMetadata::decode(&body[..meta_len])
            .map_err(|e| OutboxError::Codec(e.to_string()))?;
        let (body_kind, columns) = if consumed == meta_len {
            (BodyKind::Standard, Vec::new())
        } else {
            let (bk, cols, ext_read) =
                decode_columns_ext(&body[consumed..meta_len]).map_err(OutboxError::Codec)?;
            if consumed + ext_read != meta_len {
                return Err(OutboxError::Codec(
                    "некорректная длина расширения колонок в DLQ".into(),
                ));
            }
            (bk, cols)
        };
        let (reason, reason_read) = decode_reason(&body[meta_len..meta_len + reason_len])?;
        if reason_read != reason_len {
            return Err(OutboxError::Codec("некорректная длина причины DLQ".into()));
        }
        let payload = Bytes::copy_from_slice(&body[meta_len + reason_len..]);
        out.push(DlqEntry {
            entry: OutboxEntry {
                metadata,
                payload,
                sequence,
                columns,
                body_kind,
                #[cfg(feature = "otel")]
                trace_context: None,
            },
            reason,
        });
        pos = start + total;
    }
    Ok(out)
}

/// Возвращает идентификатор батча по записи DLQ.
pub(crate) fn dlq_batch_id(entry: &DlqEntry) -> BatchId {
    entry.entry.metadata.batch_id
}

#[cfg(test)]
mod tests {
    use super::*;
    use rouse_core::{BundleHash, Compression, Generation, PayloadFormat, RouteTarget, SchemaId};
    use tempfile::tempdir;

    #[test]
    fn atomic_checkpoint_roundtrip() {
        let dir = tempdir().unwrap();
        let mut state = DiskCheckpoint::empty();
        state.checkpoint.last_sequence = 42;
        state.checkpoint.contiguous_sequence = 40;
        state.checkpoint.dlq_count = 2;
        state.next_segment_id = 5;
        write_atomic_checkpoint(dir.path(), &state).unwrap();
        assert_eq!(read_checkpoint(dir.path()).unwrap(), Some(state));
        assert!(!dir.path().join("checkpoint.bin.tmp").exists());
    }

    #[test]
    fn dlq_journal_survives_reload() {
        let dir = tempdir().unwrap();
        let path = dlq_path(dir.path());
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        let entry = DlqEntry {
            entry: OutboxEntry {
                metadata: BatchMetadata {
                    batch_id: BatchId::new(),
                    bundle_hash: BundleHash::ZERO,
                    schema_id: SchemaId(1),
                    schema_generation: Generation::INITIAL,
                    route_generation: Generation::INITIAL,
                    stream: "db.t".into(),
                    target: RouteTarget::DefaultPool,
                    format: PayloadFormat::RawBytes,
                    compression: Compression::None,
                    row_count: 1,
                    uncompressed_bytes: 4,
                    created_at_unix_ms: 100,
                    pinned_route: None,
                },
                payload: Bytes::from_static(b"data"),
                sequence: 9,
                columns: Vec::new(),
                body_kind: BodyKind::Standard,
                #[cfg(feature = "otel")]
                trace_context: None,
            },
            reason: DlqReason::clickhouse_permanent(Some(404), Some(60), "no table".into()),
        };
        append_dlq_record(&mut file, &entry, &WalMetrics::new()).unwrap();
        let restored = read_dlq_records(&path).unwrap();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0].entry.sequence, 9);
        assert_eq!(
            restored[0].entry.metadata.batch_id,
            entry.entry.metadata.batch_id
        );
        assert_eq!(restored[0].reason, entry.reason);
        assert_eq!(restored[0].entry.payload, entry.entry.payload);
        assert!(restored[0].entry.columns.is_empty());
        assert_eq!(restored[0].entry.body_kind, BodyKind::Standard);
    }

    #[test]
    fn dlq_journal_roundtrips_columns_and_body_kind_and_reads_legacy() {
        let dir = tempdir().unwrap();
        let path = dlq_path(dir.path());
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        let make_entry = |seq: u64, cols: Vec<String>, kind: BodyKind| DlqEntry {
            entry: OutboxEntry {
                metadata: BatchMetadata {
                    batch_id: BatchId::new(),
                    bundle_hash: BundleHash::ZERO,
                    schema_id: SchemaId(1),
                    schema_generation: Generation::INITIAL,
                    route_generation: Generation::INITIAL,
                    stream: "db.t".into(),
                    target: RouteTarget::DefaultPool,
                    format: PayloadFormat::RawBytes,
                    compression: Compression::None,
                    row_count: 1,
                    uncompressed_bytes: 4,
                    created_at_unix_ms: 100,
                    pinned_route: None,
                },
                payload: Bytes::from_static(b"(1,'a'),(2,'b')"),
                sequence: seq,
                columns: cols,
                body_kind: kind,
                #[cfg(feature = "otel")]
                trace_context: None,
            },
            reason: DlqReason::clickhouse_permanent(Some(400), Some(62), "syntax".into()),
        };
        let legacy = make_entry(1, Vec::new(), BodyKind::Standard);
        let legacy_raw_len = encode_dlq_record(&legacy).unwrap().len();
        let ext = make_entry(
            2,
            vec!["id".to_owned(), "txt".to_owned()],
            BodyKind::ValuesTuples,
        );
        let ext_len = encode_dlq_record(&ext).unwrap().len();
        assert_eq!(
            legacy_raw_len,
            encode_dlq_record(&legacy).unwrap().len(),
            "дефолтный кодек длины стабилен"
        );
        assert!(ext_len > legacy_raw_len);
        append_dlq_record(&mut file, &legacy, &WalMetrics::new()).unwrap();
        append_dlq_record(&mut file, &ext, &WalMetrics::new()).unwrap();

        let restored = read_dlq_records(&path).unwrap();
        assert_eq!(restored.len(), 2);
        assert!(restored[0].entry.columns.is_empty());
        assert_eq!(restored[0].entry.body_kind, BodyKind::Standard);
        assert_eq!(restored[1].entry.columns, vec!["id", "txt"]);
        assert_eq!(restored[1].entry.body_kind, BodyKind::ValuesTuples);
        assert_eq!(restored[1].entry.payload, ext.entry.payload);
    }
}
