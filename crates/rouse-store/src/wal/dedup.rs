//! Durable-индекс дедупликации `BatchId` с ограниченным окном хранения и компактификацией.
//!
//! Каждая запись в `dedup.log` занимает фиксированные 28 байт (`batch_id[16] + sequence: u64 + crc32c: u32`).
//! Журнал дополняется при приёме батча и синхронизируется вместе с сегментом WAL.
//! Окно хранения ограничено `WalConfig::dedup_window_entries`: при превышении порога
//! журнал атомарно перезаписывается последними N записями, а старые идентификаторы
//! вытесняются и из дискового журнала, и из памяти.

use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crc32c::crc32c;
use rouse_core::BatchId;

use crate::error::OutboxError;

use super::metrics::{WalMetrics, WalSyncFile, timed_sync_data};

const RECORD_LEN: usize = 28;
const MAGIC: &[u8; 4] = b"RDD1";
pub(crate) const DEDUP_HEADER_LEN: u64 = 4;

pub(crate) fn dedup_path(dir: &Path) -> PathBuf {
    dir.join("dedup.log")
}

/// Компактный индекс известных `BatchId` с вытеснением самых старых по `sequence`.
pub(crate) struct DedupIndex {
    by_batch: HashMap<BatchId, u64>,
    by_seq: BTreeMap<u64, BatchId>,
    capacity: usize,
}

impl DedupIndex {
    pub fn new(capacity: usize) -> Self {
        Self {
            by_batch: HashMap::new(),
            by_seq: BTreeMap::new(),
            capacity: capacity.max(1),
        }
    }

    pub fn get(&self, batch_id: &BatchId) -> Option<u64> {
        self.by_batch.get(batch_id).copied()
    }

    pub fn contains_key(&self, batch_id: &BatchId) -> bool {
        self.by_batch.contains_key(batch_id)
    }

    pub fn len(&self) -> usize {
        self.by_batch.len()
    }

    /// Добавляет запись и вытесняет самые старые завершённые записи сверх `capacity`.
    /// Активные записи (`is_active(sequence) == true`, ещё хранящиеся в `entries` актора)
    /// не вытесняются, чтобы `mark_delivered`/`mark_dlq` всегда разрешали их `BatchId`.
    pub fn insert(&mut self, batch_id: BatchId, sequence: u64, is_active: impl Fn(u64) -> bool) {
        if let Some(old_seq) = self.by_batch.insert(batch_id, sequence) {
            self.by_seq.remove(&old_seq);
        }
        self.by_seq.insert(sequence, batch_id);
        while self.by_batch.len() > self.capacity {
            let candidate = self
                .by_seq
                .iter()
                .find(|(seq, _)| !is_active(**seq))
                .map(|(&seq, &id)| (seq, id));
            match candidate {
                Some((seq, id)) => {
                    self.by_seq.remove(&seq);
                    self.by_batch.remove(&id);
                }
                None => break,
            }
        }
    }

    pub fn snapshot(&self) -> Vec<(BatchId, u64)> {
        self.by_seq.iter().map(|(&seq, id)| (*id, seq)).collect()
    }
}

/// Результат чтения журнала дедупликации с границей валидного префикса.
pub(crate) struct DedupScan {
    pub records: Vec<(BatchId, u64)>,
    /// Длина файла до первого неполного или CRC-битого кадра.
    pub valid_len: u64,
    /// Есть ли после `valid_len` мусорный хвост, который нужно отсечь до дозаписи.
    pub needs_truncation: bool,
}

pub(crate) fn create_dedup_file(
    dir: &Path,
    scan: &DedupScan,
    metrics: &WalMetrics,
) -> Result<File, OutboxError> {
    let path = dedup_path(dir);
    let existed = path.exists();
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(&path)?;
    if !existed {
        file.write_all(MAGIC)?;
        // Гарантируем появление нового файла в директории после сбоя питания.
        File::open(dir)?.sync_all()?;
    } else if scan.needs_truncation {
        // Torn tail (частичная запись или битая CRC после power cut) отсекается до любой
        // дозаписи: иначе следующий reader снова остановится на нём и потеряет новые записи.
        file.set_len(scan.valid_len)?;
        timed_sync_data(&file, metrics, WalSyncFile::Dedup)?;
    }
    file.seek(SeekFrom::End(0))?;
    Ok(file)
}

pub(crate) fn append_dedup_record(
    file: &mut File,
    batch_id: BatchId,
    sequence: u64,
) -> Result<(), OutboxError> {
    let mut buf = [0u8; RECORD_LEN];
    buf[0..16].copy_from_slice(batch_id.as_bytes());
    buf[16..24].copy_from_slice(&sequence.to_le_bytes());
    let crc = crc32c(&buf[..24]);
    buf[24..28].copy_from_slice(&crc.to_le_bytes());
    file.write_all(&buf)?;
    Ok(())
}

/// Читает последние `limit` валидных записей журнала и возвращает offset конца валидного префикса.
pub(crate) fn read_dedup_records(path: &Path, limit: usize) -> Result<DedupScan, OutboxError> {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(DedupScan {
                records: Vec::new(),
                valid_len: 0,
                needs_truncation: false,
            });
        }
        Err(err) => return Err(OutboxError::Io(err)),
    };
    let mut data = Vec::new();
    file.read_to_end(&mut data)?;
    let mut out = Vec::new();
    if data.len() < DEDUP_HEADER_LEN as usize || &data[..DEDUP_HEADER_LEN as usize] != MAGIC {
        return Ok(DedupScan {
            records: out,
            valid_len: 0,
            needs_truncation: false,
        });
    }
    let mut pos = DEDUP_HEADER_LEN as usize;
    while pos + RECORD_LEN <= data.len() {
        let rec = &data[pos..pos + RECORD_LEN];
        let expected = u32::from_le_bytes([rec[24], rec[25], rec[26], rec[27]]);
        if crc32c(&rec[..24]) != expected {
            break;
        }
        let id = BatchId::from_slice(&rec[..16]).map_err(|e| OutboxError::Codec(e.to_string()))?;
        let seq = u64::from_le_bytes([
            rec[16], rec[17], rec[18], rec[19], rec[20], rec[21], rec[22], rec[23],
        ]);
        out.push((id, seq));
        pos += RECORD_LEN;
    }
    let valid_len = pos as u64;
    let needs_truncation = valid_len < data.len() as u64;
    if out.len() > limit {
        out.drain(..out.len() - limit);
    }
    Ok(DedupScan {
        records: out,
        valid_len,
        needs_truncation,
    })
}

/// Атомарно перезаписывает `dedup.log` текущим окном индекса.
pub(crate) fn compact_dedup_log(
    dir: &Path,
    snapshot: &[(BatchId, u64)],
) -> Result<File, OutboxError> {
    let tmp_path = dir.join("dedup.log.tmp");
    let final_path = dedup_path(dir);
    let mut buf = Vec::with_capacity(DEDUP_HEADER_LEN as usize + snapshot.len() * RECORD_LEN);
    buf.extend_from_slice(MAGIC);
    for (id, seq) in snapshot {
        let mut rec = [0u8; RECORD_LEN];
        rec[0..16].copy_from_slice(id.as_bytes());
        rec[16..24].copy_from_slice(&seq.to_le_bytes());
        let crc = crc32c(&rec[..24]);
        rec[24..28].copy_from_slice(&crc.to_le_bytes());
        buf.extend_from_slice(&rec);
    }
    {
        let mut tmp = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;
        tmp.write_all(&buf)?;
        tmp.sync_all()?;
    }
    std::fs::rename(&tmp_path, &final_path)?;
    File::open(dir)?.sync_all()?;
    // После rename открываем уже новый файл напрямую: старый FD больше не используется.
    OpenOptions::new()
        .read(true)
        .append(true)
        .open(&final_path)
        .map_err(|err| {
            OutboxError::Broken(format!(
                "dedup.log заменён, но не удалось открыть новый файл: {err}"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn dedup_index_evicts_oldest_beyond_capacity() {
        let mut idx = DedupIndex::new(2);
        let a = BatchId::new();
        let b = BatchId::new();
        let c = BatchId::new();
        idx.insert(a, 1, |_| false);
        idx.insert(b, 2, |_| false);
        idx.insert(c, 3, |_| false);
        assert!(!idx.contains_key(&a));
        assert!(idx.contains_key(&b) && idx.contains_key(&c));
    }

    #[test]
    fn dedup_index_keeps_active_entries_until_completed() {
        let mut idx = DedupIndex::new(2);
        let active = BatchId::new();
        let completed = BatchId::new();
        let next = BatchId::new();
        idx.insert(active, 1, |seq| seq == 1);
        idx.insert(completed, 2, |seq| seq == 1);
        // Активная запись seq=1 удерживается, вытесняется завершённая seq=2.
        idx.insert(next, 3, |seq| seq == 1);
        assert!(idx.contains_key(&active));
        assert!(idx.contains_key(&next));
        assert!(!idx.contains_key(&completed));
    }

    #[test]
    fn dedup_log_survives_reload_and_compaction() {
        let dir = tempdir().unwrap();
        let mut file = create_dedup_file(
            dir.path(),
            &DedupScan {
                records: Vec::new(),
                valid_len: 0,
                needs_truncation: false,
            },
            &WalMetrics::new(),
        )
        .unwrap();
        let mut idx = DedupIndex::new(16);
        for seq in 1..=5u64 {
            let id = BatchId::new();
            append_dedup_record(&mut file, id, seq).unwrap();
            idx.insert(id, seq, |_| false);
        }
        file.sync_data().unwrap();
        let loaded = read_dedup_records(&dedup_path(dir.path()), 16).unwrap();
        assert_eq!(loaded.records.len(), 5);
        assert!(!loaded.needs_truncation);
        let compacted = compact_dedup_log(dir.path(), &idx.snapshot()).unwrap();
        drop(compacted);
        let reloaded = read_dedup_records(&dedup_path(dir.path()), 3).unwrap();
        assert_eq!(reloaded.records.len(), 3);
        assert_eq!(reloaded.records[2].1, 5);
    }

    #[test]
    fn dedup_torn_tail_is_truncated_before_reopen() {
        let dir = tempdir().unwrap();
        let first_id = BatchId::new();
        let mut file = create_dedup_file(
            dir.path(),
            &DedupScan {
                records: Vec::new(),
                valid_len: 0,
                needs_truncation: false,
            },
            &WalMetrics::new(),
        )
        .unwrap();
        append_dedup_record(&mut file, first_id, 1).unwrap();
        file.sync_data().unwrap();
        drop(file);

        // Неполный хвост 1–27 байт и полный кадр с битой CRC отсекаются при открытии.
        for junk in [&[0xAB; 13][..], &[0xCD; 27][..], &[0x01; 28][..]] {
            let mut raw = OpenOptions::new()
                .append(true)
                .open(dedup_path(dir.path()))
                .unwrap();
            raw.write_all(junk).unwrap();
            raw.sync_data().unwrap();
            drop(raw);

            let scan = read_dedup_records(&dedup_path(dir.path()), 16).unwrap();
            assert!(scan.needs_truncation);
            assert_eq!(scan.valid_len, DEDUP_HEADER_LEN + 28);
            let mut reopened = create_dedup_file(dir.path(), &scan, &WalMetrics::new()).unwrap();
            let second_id = BatchId::new();
            append_dedup_record(&mut reopened, second_id, 2).unwrap();
            reopened.sync_data().unwrap();
            drop(reopened);
            let after = read_dedup_records(&dedup_path(dir.path()), 16).unwrap();
            assert_eq!(after.records.len(), 2);
            assert_eq!(after.records[1], (second_id, 2));
            assert!(!after.needs_truncation);

            std::fs::remove_file(dedup_path(dir.path())).unwrap();
            let mut fresh = create_dedup_file(
                dir.path(),
                &DedupScan {
                    records: Vec::new(),
                    valid_len: 0,
                    needs_truncation: false,
                },
                &WalMetrics::new(),
            )
            .unwrap();
            append_dedup_record(&mut fresh, first_id, 1).unwrap();
            fresh.sync_data().unwrap();
            drop(fresh);
        }
    }
}
