//! Выделенный поток-актор WAL: group commit, индекс активных записей, retention и recovery.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use bytes::Bytes;
use crc32c::crc32c_append;
use rouse_core::{BatchId, BatchMetadata};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::error::OutboxError;
use crate::outbox::{
    BodyKind, Checkpoint, DlqEntry, DlqReason, Durability, NewOutboxEntry, OutboxAck, OutboxCursor,
    OutboxEntry, ReadLimits, TableQuota,
};

use super::WalConfig;
use super::checkpoint::{
    DiskCheckpoint, append_dlq_record, dlq_batch_id, dlq_path, open_dlq_file, read_checkpoint,
    read_dlq_records, write_atomic_checkpoint,
};
use super::dedup::{
    DEDUP_HEADER_LEN, DedupIndex, DedupScan, append_dedup_record, compact_dedup_log,
    create_dedup_file, dedup_path, read_dedup_records,
};
use super::frame::{
    CRC_LEN, FIXED_HEADER_LEN, FrameKind, PreparedFrame, decode_metadata_block, frame_version,
    parse_header,
};
use super::metrics::{WalMetrics, WalSyncFile, timed_sync_data};

#[cfg(feature = "otel")]
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};

#[cfg(feature = "otel")]
const MAX_GROUP_SYNC_LINKS: usize = 128;

/// Максимальное число sequence в одном кадре `DeliveredMany` (один кадр + один `fdatasync`).
const MAX_DELIVERED_CHUNK: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryStatus {
    Pending,
    Delivered,
    Dlq,
}

pub(crate) struct IndexedEntry {
    metadata: BatchMetadata,
    segment_id: u64,
    offset: u64,
    frame_bytes: u64,
    /// Фактическая длина metadata-блока на диске (`header.metadata_len`), определяющая смещение payload.
    meta_len: u32,
    columns: Vec<String>,
    body_kind: BodyKind,
    status: EntryStatus,
    #[cfg(feature = "otel")]
    trace_context: Option<rouse_core::TraceContext>,
    _permits: Option<HeldPermits>,
}

pub(crate) struct SegmentInfo {
    id: u64,
    path: PathBuf,
    first_sequence: u64,
    max_sequence: u64,
    size_bytes: u64,
}

/// Результат восстановления журнала с диска.
pub(crate) struct RecoveredWal {
    pub next_sequence: u64,
    pub contiguous_sequence: u64,
    pub next_segment_id: u64,
    pub entries: BTreeMap<u64, IndexedEntry>,
    pub dedup_index: DedupIndex,
    /// Результат сканирования `dedup.log` с валидным offset конца (без torn tail).
    pub dedup_scan: DedupScan,
    /// Записи из валидных сегментов, которых не было в `dedup.log` (потеря при power cut).
    pub missing_dedup: Vec<(BatchId, u64)>,
    /// Нужна ли компактификация `dedup.log` для удаления orphan-записей.
    pub dedup_needs_compaction: bool,
    pub dlq: Vec<DlqEntry>,
    pub dlq_by_batch: HashMap<BatchId, usize>,
    pub segments: Vec<SegmentInfo>,
    pub pending_bytes: u64,
    pub oldest_unacked_unix_ms: Option<u64>,
    pub quarantined_count: u64,
}

/// Байтовые и штучные пермиты admission с гистерезисом high/low watermark.
pub(crate) struct AdmissionController {
    max_bytes: u64,
    high_watermark: u64,
    low_watermark: u64,
    byte_unit: u64,
    byte_sem: Arc<Semaphore>,
    batch_sem: Arc<Semaphore>,
    used_bytes: AtomicU64,
    used_batches: AtomicU64,
    blocked: AtomicBool,
}

impl AdmissionController {
    pub fn new(config: &WalConfig) -> Self {
        let max_bytes = config.max_wal_bytes;
        let high = config.high_watermark_pct.clamp(1, 100);
        let low = config.low_watermark_pct.min(high.saturating_sub(1));
        let high_watermark = max_bytes.saturating_mul(u64::from(high)) / 100;
        let low_watermark = max_bytes.saturating_mul(u64::from(low)) / 100;
        let max_batches = usize::try_from(config.max_pending_batches).unwrap_or(usize::MAX);
        // Ограничение `try_acquire_many_owned(u32)` относится к размеру одного кадра,
        // а ёмкость Semaphore ограничена `usize::MAX >> 3`. Подбираем минимальную единицу,
        // чтобы не завышать списание мелких кадров на больших WAL.
        const MAX_SEMAPHORE_PERMITS: u64 = (usize::MAX >> 3) as u64;
        let max_frame_units = config.max_frame_bytes.div_ceil(u64::from(u32::MAX));
        let total_units = max_bytes.div_ceil(MAX_SEMAPHORE_PERMITS);
        let unit = 1u64.max(max_frame_units).max(total_units);
        let permits_u64 = max_bytes.div_ceil(unit);
        let permits = usize::try_from(permits_u64).unwrap_or(usize::MAX);
        Self {
            max_bytes,
            high_watermark,
            low_watermark,
            byte_unit: unit,
            byte_sem: Arc::new(Semaphore::new(permits)),
            batch_sem: Arc::new(Semaphore::new(max_batches)),
            used_bytes: AtomicU64::new(0),
            used_batches: AtomicU64::new(0),
            blocked: AtomicBool::new(false),
        }
    }

    pub fn try_admit(self: &Arc<Self>, frame_bytes: u64) -> Result<HeldPermits, OutboxError> {
        if frame_bytes > self.max_bytes {
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available: 0,
            });
        }
        let current = self.used_bytes.load(Ordering::Acquire);
        let available = self.max_bytes.saturating_sub(current);
        if frame_bytes > available {
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available,
            });
        }
        if self.blocked.load(Ordering::Acquire) {
            if current > self.low_watermark {
                return Err(OutboxError::StorageFull {
                    requested: frame_bytes,
                    available: self.low_watermark.saturating_sub(current),
                });
            }
            self.blocked.store(false, Ordering::Release);
        }
        if current.saturating_add(frame_bytes) > self.high_watermark
            && current >= self.low_watermark
        {
            self.blocked.store(true, Ordering::Release);
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available: self.high_watermark.saturating_sub(current),
            });
        }

        let batch_permit =
            self.batch_sem
                .clone()
                .try_acquire_owned()
                .map_err(|_| OutboxError::StorageFull {
                    requested: frame_bytes,
                    available,
                })?;
        let units = frame_bytes.div_ceil(self.byte_unit);
        let byte_count = u32::try_from(units).map_err(|_| OutboxError::StorageFull {
            requested: frame_bytes,
            available,
        })?;
        let byte_permit = match self.byte_sem.clone().try_acquire_many_owned(byte_count) {
            Ok(permit) => permit,
            Err(_) => {
                drop(batch_permit);
                return Err(OutboxError::StorageFull {
                    requested: frame_bytes,
                    available,
                });
            }
        };
        self.used_bytes.fetch_add(frame_bytes, Ordering::AcqRel);
        self.used_batches.fetch_add(1, Ordering::AcqRel);
        Ok(HeldPermits {
            controller: Arc::clone(self),
            frame_bytes,
            _byte_permit: Some(byte_permit),
            _batch_permit: Some(batch_permit),
        })
    }

    pub fn release(&self, frame_bytes: u64) {
        self.used_bytes.fetch_sub(frame_bytes, Ordering::AcqRel);
        self.used_batches.fetch_sub(1, Ordering::AcqRel);
    }

    /// Восстанавливает пермиты для записей, уже существующих на диске при открытии WAL.
    /// Если конфигурационный лимит уменьшился относительно данных на диске, захватывает
    /// доступные пермиты, а остаток учитывает в `used_bytes`/`used_batches` (долг),
    /// блокируя новые `append` до освобождения места.
    pub fn reserve_recovered(self: &Arc<Self>, frame_bytes: u64) -> HeldPermits {
        self.used_bytes.fetch_add(frame_bytes, Ordering::AcqRel);
        self.used_batches.fetch_add(1, Ordering::AcqRel);
        // При нехватке пермитов удерживаем долг в счётчиках: HeldPermits возвращается всегда,
        // чтобы Drop при удалении записи гарантированно освободил и байты, и штучный лимит.
        let byte_permit = u32::try_from(frame_bytes.div_ceil(self.byte_unit))
            .ok()
            .and_then(|count| self.byte_sem.clone().try_acquire_many_owned(count).ok());
        let batch_permit = self.batch_sem.clone().try_acquire_owned().ok();
        HeldPermits {
            controller: Arc::clone(self),
            frame_bytes,
            _byte_permit: byte_permit,
            _batch_permit: batch_permit,
        }
    }

    pub fn used_bytes(&self) -> u64 {
        self.used_bytes.load(Ordering::Acquire)
    }
}

/// RAII-пермиты принятого батча; освобождаются при продвижении contiguous prefix.
pub(crate) struct HeldPermits {
    controller: Arc<AdmissionController>,
    frame_bytes: u64,
    _byte_permit: Option<OwnedSemaphorePermit>,
    _batch_permit: Option<OwnedSemaphorePermit>,
}

impl Drop for HeldPermits {
    fn drop(&mut self) {
        self.controller.release(self.frame_bytes);
    }
}

/// Команды actor-потока.
pub(crate) enum Command {
    Append {
        entry: Box<NewOutboxEntry>,
        encoded_metadata: Vec<u8>,
        version: u8,
        frame_bytes: u64,
        permits: HeldPermits,
        /// При наличии записи батч сразу переводится в DLQ, минуя видимое для чтения состояние Pending.
        dlq: Option<DlqReason>,
        reply: oneshot::Sender<Result<OutboxAck, OutboxError>>,
    },
    MarkDelivered {
        batch_id: BatchId,
        reply: oneshot::Sender<Result<(), OutboxError>>,
    },
    MarkDeliveredMany {
        batch_ids: Vec<BatchId>,
        reply: oneshot::Sender<Result<(), OutboxError>>,
    },
    MarkDlq {
        batch_id: BatchId,
        reason: DlqReason,
        reply: oneshot::Sender<Result<(), OutboxError>>,
    },
    Read {
        cursor: OutboxCursor,
        limits: ReadLimits,
        reply: oneshot::Sender<Result<Vec<OutboxEntry>, OutboxError>>,
    },
    Lookup {
        batch_id: BatchId,
        reply: oneshot::Sender<Option<OutboxAck>>,
    },
    DlqEntries {
        reply: oneshot::Sender<Vec<DlqEntry>>,
    },
    Flush {
        reply: oneshot::Sender<Result<(), OutboxError>>,
    },
    #[cfg(test)]
    InjectFault {
        fault: FaultKind,
        reply: oneshot::Sender<()>,
    },
    #[cfg(test)]
    SetRollbackFailure { reply: oneshot::Sender<()> },
    Shutdown {
        reply: oneshot::Sender<Result<(), OutboxError>>,
    },
}

impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Append {
                frame_bytes, dlq, ..
            } => f
                .debug_struct("Append")
                .field("frame_bytes", frame_bytes)
                .field("dlq", &dlq.is_some())
                .finish(),
            Self::MarkDelivered { batch_id, .. } => {
                f.debug_tuple("MarkDelivered").field(batch_id).finish()
            }
            Self::MarkDeliveredMany { batch_ids, .. } => f
                .debug_tuple("MarkDeliveredMany")
                .field(&batch_ids.len())
                .finish(),
            Self::MarkDlq { batch_id, .. } => f.debug_tuple("MarkDlq").field(batch_id).finish(),
            Self::Read { cursor, .. } => f.debug_tuple("Read").field(cursor).finish(),
            Self::Lookup { batch_id, .. } => f.debug_tuple("Lookup").field(batch_id).finish(),
            Self::DlqEntries { .. } => f.write_str("DlqEntries"),
            Self::Flush { .. } => f.write_str("Flush"),
            #[cfg(test)]
            Self::InjectFault { fault, .. } => f.debug_tuple("InjectFault").field(fault).finish(),
            #[cfg(test)]
            Self::SetRollbackFailure { .. } => f.write_str("SetRollbackFailure"),
            Self::Shutdown { .. } => f.write_str("Shutdown"),
        }
    }
}

/// Незавершённый объём и число батчей одного потока для per-table квот.
///
/// Ведётся для всех потоков (даже без квоты), чтобы при hot-reload с включением лимита
/// уже принятые записи учитывались без переоткрытия WAL.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct TablePending {
    bytes: u64,
    batches: usize,
}

/// Состояние открытого WAL внутри actor-потока.
struct WalActor {
    dir: PathBuf,
    config: WalConfig,
    active_file: File,
    active_segment: SegmentInfo,
    segments: Vec<SegmentInfo>,
    segment_created_at: Instant,
    dlq_file: File,
    dedup_file: File,
    dedup_index: DedupIndex,
    entries: BTreeMap<u64, IndexedEntry>,
    table_pending: HashMap<String, TablePending>,
    dlq: Vec<DlqEntry>,
    dlq_by_batch: HashMap<BatchId, usize>,
    next_sequence: u64,
    contiguous_sequence: u64,
    next_segment_id: u64,
    dlq_count: u64,
    quarantined_count: u64,
    pending_bytes: u64,
    oldest_unacked_unix_ms: Option<u64>,
    /// Монотонный счётчик успешных записей кадров в текущий активный сегмент.
    segment_write_counter: u64,
    /// Значение `segment_write_counter` на момент последнего успешного `fdatasync` сегмента.
    last_synced_counter: u64,
    /// Момент последнего успешного сброса сегмента (или последней попытки фонового сброса).
    last_segment_sync: Instant,
    published: Arc<ArcSwap<Checkpoint>>,
    metrics: Arc<WalMetrics>,
    broken: bool,
    #[cfg(test)]
    fault: Option<FaultKind>,
    #[cfg(test)]
    fail_rollback: bool,
}

/// Тестовая инъекция сбоев записи (ENOSPC / короткая запись).
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FaultKind {
    SegmentEnospc,
    DeliveredEnospc,
    /// Однократный сбой `fdatasync` сегмента ПОСЛЕ записи кадра в page cache.
    SegmentSyncFail,
    DedupShortWrite,
    DlqEnospc,
}

pub(crate) fn segment_file_name(id: u64) -> String {
    format!("wal-{id:020}.seg")
}

fn parse_segment_id(name: &str) -> Option<u64> {
    name.strip_prefix("wal-")
        .and_then(|rest| rest.strip_suffix(".seg"))
        .and_then(|digits| digits.parse::<u64>().ok())
}

fn sync_directory(dir: &Path) -> Result<(), OutboxError> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Векторная запись в `std::fs::File` через стабильный `write_vectored` с продвижением срезов.
fn write_all_vectored_std(
    file: &mut File,
    slices: &mut [std::io::IoSlice<'_>],
) -> Result<(), OutboxError> {
    let mut idx = 0usize;
    let mut offset = 0usize;
    while idx < slices.len() {
        let mut remaining = Vec::with_capacity(slices.len() - idx);
        remaining.push(std::io::IoSlice::new(&slices[idx].as_ref()[offset..]));
        remaining.extend(
            slices[idx + 1..]
                .iter()
                .map(|s| std::io::IoSlice::new(s.as_ref())),
        );
        let written = file.write_vectored(&remaining)?;
        if written == 0 {
            return Err(OutboxError::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "writev вернул 0 байт",
            )));
        }
        let mut left = written;
        while left > 0 {
            let cur_len = slices[idx].len() - offset;
            if left >= cur_len {
                left -= cur_len;
                idx += 1;
                offset = 0;
            } else {
                offset += left;
                left = 0;
            }
        }
    }
    Ok(())
}

fn open_segment(path: &Path) -> Result<File, OutboxError> {
    Ok(OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?)
}

enum ScanOutcome {
    Valid(SegmentInfo),
    TruncatedTail(SegmentInfo),
    Corrupt { offset: u64, reason: String },
}

/// Восстанавливает состояние WAL из сегментов, чекпоинта и DLQ-журнала.
pub(crate) fn recover_from_disk(
    dir: &Path,
    config: &WalConfig,
) -> Result<RecoveredWal, OutboxError> {
    std::fs::create_dir_all(dir)?;
    let disk_cp = read_checkpoint(dir)?.unwrap_or_else(DiskCheckpoint::empty);
    let dlq = read_dlq_records(&dlq_path(dir))?;
    let mut dlq_by_batch = HashMap::new();
    for (idx, entry) in dlq.iter().enumerate() {
        dlq_by_batch.insert(dlq_batch_id(entry), idx);
    }

    let mut segment_files: Vec<(u64, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if let Some(name_str) = name.to_str()
            && let Some(id) = parse_segment_id(name_str)
        {
            segment_files.push((id, entry.path()));
        }
    }
    segment_files.sort_by_key(|(id, _)| *id);

    let mut entries = BTreeMap::new();
    let mut wal_batches: Vec<(BatchId, u64)> = Vec::new();
    let mut segments = Vec::new();
    let mut last_frame_sequence = 0u64;
    let mut contiguous_sequence = disk_cp.checkpoint.contiguous_sequence;

    for (idx, (id, path)) in segment_files.iter().enumerate() {
        let is_last = idx + 1 == segment_files.len();
        match scan_segment(
            *id,
            path,
            config,
            is_last,
            disk_cp.checkpoint.contiguous_sequence,
            &mut entries,
            &mut wal_batches,
            &mut last_frame_sequence,
        )? {
            ScanOutcome::Valid(info) | ScanOutcome::TruncatedTail(info) => segments.push(info),
            ScanOutcome::Corrupt { offset, reason } => {
                let quarantine_dir = dir.join("quarantine");
                std::fs::create_dir_all(&quarantine_dir)?;
                let target = quarantine_dir.join(format!("wal-{id:020}.seg.corrupt"));
                let _ = std::fs::rename(path, &target);
                return Err(OutboxError::CorruptFrame {
                    offset,
                    reason: format!("{reason}; сегмент {id} помещён в карантин"),
                });
            }
        }
    }

    // Согласование dedup.log и сегментов WAL после возможного разрыва между их sync_data:
    // 1) orphan-записи из dedup.log без валидного кадра и вне contiguous prefix отбрасываются;
    // 2) валидные кадры WAL, отсутствующие в dedup.log, дописываются до ready.
    let dedup_scan = read_dedup_records(&dedup_path(dir), config.dedup_window_entries)?;
    let wal_map: HashMap<BatchId, u64> = wal_batches.iter().copied().collect();
    let dlq_ids: HashMap<BatchId, u64> = dlq
        .iter()
        .map(|e| (dlq_batch_id(e), e.entry.sequence))
        .collect();
    let mut dedup_index = DedupIndex::new(config.dedup_window_entries);
    let mut dedup_needs_compaction = false;
    for &(batch_id, seq) in &dedup_scan.records {
        let confirmed_by_wal = wal_map.get(&batch_id) == Some(&seq);
        let confirmed_by_dlq = dlq_ids.get(&batch_id) == Some(&seq);
        if seq <= contiguous_sequence || confirmed_by_wal || confirmed_by_dlq {
            dedup_index.insert(batch_id, seq, |s| entries.contains_key(&s));
        } else {
            dedup_needs_compaction = true;
        }
    }
    let mut missing_dedup = Vec::new();
    for (batch_id, seq) in wal_batches {
        if dedup_index.get(&batch_id) != Some(seq) {
            missing_dedup.push((batch_id, seq));
            dedup_index.insert(batch_id, seq, |s| entries.contains_key(&s));
        }
    }

    // Записи, уже покрытые contiguous prefix чекпоинта, больше не являются pending.
    entries.retain(|seq, _| *seq > disk_cp.checkpoint.contiguous_sequence);
    for entry in &dlq {
        if let Some(indexed) = entries.get_mut(&entry.entry.sequence) {
            indexed.status = EntryStatus::Dlq;
        }
    }

    while let Some((&seq, front)) = entries.first_key_value() {
        if front.status == EntryStatus::Pending {
            break;
        }
        let (_, stored) = entries.pop_first().expect("front существует");
        contiguous_sequence = contiguous_sequence.max(seq);
        dedup_index.insert(stored.metadata.batch_id, seq, |s| entries.contains_key(&s));
    }

    let mut pending_bytes = 0u64;
    let mut oldest_unacked_unix_ms: Option<u64> = None;
    for stored in entries.values() {
        pending_bytes = pending_bytes.saturating_add(stored.frame_bytes);
        if stored.status == EntryStatus::Pending {
            oldest_unacked_unix_ms = Some(match oldest_unacked_unix_ms {
                Some(ts) => ts.min(stored.metadata.created_at_unix_ms),
                None => stored.metadata.created_at_unix_ms,
            });
        }
    }

    let dlq_max_sequence = dlq.iter().map(|e| e.entry.sequence).max().unwrap_or(0);
    // Если хвост последнего сегмента был обрезан, продолжаем с последней реально
    // существующей записи (или с contiguous prefix), не оставляя дыр в нумерации.
    let next_sequence = last_frame_sequence
        .max(contiguous_sequence)
        .max(dlq_max_sequence)
        .saturating_add(1);
    if segments.is_empty() {
        let id = disk_cp.next_segment_id.max(1);
        let path = dir.join(segment_file_name(id));
        let file = open_segment(&path)?;
        sync_directory(dir)?;
        let info = SegmentInfo {
            id,
            path,
            first_sequence: next_sequence,
            max_sequence: 0,
            size_bytes: file.metadata()?.len(),
        };
        segments.push(info);
    }
    let next_segment_id = segments
        .last()
        .map_or(disk_cp.next_segment_id.max(1), |s| s.id.saturating_add(1))
        .max(disk_cp.next_segment_id.max(1));

    let quarantined_count = count_quarantined_segments(dir);
    Ok(RecoveredWal {
        next_sequence,
        contiguous_sequence,
        next_segment_id,
        entries,
        dedup_index,
        dedup_scan,
        missing_dedup,
        dedup_needs_compaction,
        dlq,
        dlq_by_batch,
        segments,
        pending_bytes,
        oldest_unacked_unix_ms,
        quarantined_count,
    })
}

fn count_quarantined_segments(dir: &Path) -> u64 {
    std::fs::read_dir(dir.join("quarantine"))
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().ends_with(".corrupt"))
                .count() as u64
        })
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
fn scan_segment(
    id: u64,
    path: &Path,
    config: &WalConfig,
    is_last: bool,
    checkpoint_contiguous: u64,
    entries: &mut BTreeMap<u64, IndexedEntry>,
    wal_batches: &mut Vec<(BatchId, u64)>,
    last_frame_sequence: &mut u64,
) -> Result<ScanOutcome, OutboxError> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let file_len = file.metadata()?.len();
    let mut offset = 0u64;
    let mut first_sequence = 0u64;
    let mut max_sequence = 0u64;
    let mut header_buf = [0u8; FIXED_HEADER_LEN];

    loop {
        if offset == file_len {
            break;
        }
        if file_len - offset < FIXED_HEADER_LEN as u64 {
            if is_last {
                truncate_tail(&file, offset)?;
                return Ok(ScanOutcome::TruncatedTail(SegmentInfo {
                    id,
                    path: path.to_owned(),
                    first_sequence,
                    max_sequence,
                    size_bytes: offset,
                }));
            }
            return Ok(ScanOutcome::Corrupt {
                offset,
                reason: "обрезанный заголовок кадра в середине журнала".to_owned(),
            });
        }
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut header_buf)?;
        let header = match parse_header(&header_buf) {
            Ok(h) => h,
            Err(reason) => {
                return classify_bad_frame(
                    is_last,
                    &file,
                    offset,
                    file_len,
                    first_sequence,
                    max_sequence,
                    path,
                    id,
                    config.max_frame_bytes,
                    reason,
                );
            }
        };
        let total_len = header.total_len()?;
        if total_len > config.max_frame_bytes {
            return classify_bad_frame(
                is_last,
                &file,
                offset,
                file_len,
                first_sequence,
                max_sequence,
                path,
                id,
                config.max_frame_bytes,
                "размер кадра превышает max_frame_bytes",
            );
        }
        if offset + total_len > file_len {
            if is_last {
                truncate_tail(&file, offset)?;
                return Ok(ScanOutcome::TruncatedTail(SegmentInfo {
                    id,
                    path: path.to_owned(),
                    first_sequence,
                    max_sequence,
                    size_bytes: offset,
                }));
            }
            return Ok(ScanOutcome::Corrupt {
                offset,
                reason: "кадр выходит за границу сегмента в середине журнала".to_owned(),
            });
        }
        let body_len = usize::try_from(total_len - FIXED_HEADER_LEN as u64)
            .map_err(|_| OutboxError::FrameOverflow)?;
        let mut body = vec![0u8; body_len];
        file.read_exact(&mut body)?;
        let crc_offset = body_len - CRC_LEN;
        let expected_crc = u32::from_le_bytes(
            body[crc_offset..]
                .try_into()
                .map_err(|_| OutboxError::Codec("CRC".into()))?,
        );
        let mut actual_crc = crc32c::crc32c(&header_buf);
        actual_crc = crc32c_append(actual_crc, &body[..crc_offset]);
        if actual_crc != expected_crc {
            return classify_bad_frame(
                is_last,
                &file,
                offset,
                file_len,
                first_sequence,
                max_sequence,
                path,
                id,
                config.max_frame_bytes,
                "CRC32C кадра не совпадает",
            );
        }
        let meta_bytes = &body[..header.metadata_len as usize];
        match header.kind {
            FrameKind::Batch => {
                let decoded = match decode_metadata_block(meta_bytes, header.version) {
                    Ok(decoded) => decoded,
                    Err(reason) => {
                        return classify_bad_frame(
                            is_last,
                            &file,
                            offset,
                            file_len,
                            first_sequence,
                            max_sequence,
                            path,
                            id,
                            config.max_frame_bytes,
                            reason,
                        );
                    }
                };
                if header.sequence <= *last_frame_sequence {
                    return Ok(ScanOutcome::Corrupt {
                        offset,
                        reason: format!(
                            "нарушен порядок sequence: {} после {}",
                            header.sequence, *last_frame_sequence
                        ),
                    });
                }
                *last_frame_sequence = header.sequence;
                wal_batches.push((decoded.metadata.batch_id, header.sequence));
                if header.sequence > checkpoint_contiguous {
                    if first_sequence == 0 {
                        first_sequence = header.sequence;
                    }
                    max_sequence = header.sequence;
                    #[cfg(not(feature = "otel"))]
                    let _ = decoded.trace_context;
                    entries.insert(
                        header.sequence,
                        IndexedEntry {
                            metadata: decoded.metadata,
                            segment_id: id,
                            offset,
                            frame_bytes: total_len,
                            meta_len: header.metadata_len,
                            columns: decoded.columns,
                            body_kind: decoded.body_kind,
                            status: EntryStatus::Pending,
                            #[cfg(feature = "otel")]
                            trace_context: decoded.trace_context,
                            _permits: None,
                        },
                    );
                }
            }
            FrameKind::Delivered => {
                // После retention старых сегментов отметка доставки в активном сегменте
                // может ссылаться на sequence <= checkpoint.contiguous_sequence.
                let max_known_sequence = (*last_frame_sequence).max(checkpoint_contiguous);
                if header.sequence == 0 || header.sequence > max_known_sequence {
                    return Ok(ScanOutcome::Corrupt {
                        offset,
                        reason: format!(
                            "некорректная отметка доставки sequence={}",
                            header.sequence
                        ),
                    });
                }
                if let Some(entry) = entries.get_mut(&header.sequence)
                    && entry.status == EntryStatus::Pending
                {
                    entry.status = EntryStatus::Delivered;
                }
            }
            FrameKind::DeliveredMany => {
                // CRC32C всего кадра уже проверен выше. Любая семантическая/длина ошибка
                // последнего кадра в хвосте классифицируется как torn tail через `classify_bad_frame`,
                // чтобы применить строго all-or-nothing или не применить ничего.
                let max_known_sequence = (*last_frame_sequence).max(checkpoint_contiguous);
                let payload = &body[header.metadata_len as usize..crc_offset];
                let mut bad_reason: Option<String> = None;
                if header.metadata_len != 0 {
                    bad_reason = Some("DeliveredMany с непустым metadata-блоком".to_owned());
                } else if header.sequence == 0 || header.sequence > max_known_sequence {
                    bad_reason = Some(format!(
                        "некорректный max sequence в DeliveredMany: {}",
                        header.sequence
                    ));
                }
                let mut seqs: Vec<u64> = Vec::new();
                if bad_reason.is_none() {
                    if payload.len() < 4 {
                        bad_reason = Some("обрезанный payload DeliveredMany".to_owned());
                    } else {
                        let count =
                            u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]])
                                as usize;
                        let expected = count.checked_mul(8).and_then(|n| n.checked_add(4));
                        if count == 0 || expected != Some(payload.len()) {
                            bad_reason = Some(format!(
                                "некорректная длина payload DeliveredMany: count={count}, len={}",
                                payload.len()
                            ));
                        } else {
                            seqs.reserve(count);
                            let mut prev = 0u64;
                            for i in 0..count {
                                let start = 4 + i * 8;
                                let seq = u64::from_le_bytes(
                                    payload[start..start + 8]
                                        .try_into()
                                        .map_err(|_| OutboxError::Codec("seq".into()))?,
                                );
                                if seq == 0 || seq <= prev || seq > max_known_sequence {
                                    bad_reason = Some(format!(
                                        "некорректный sequence {seq} внутри DeliveredMany (prev={prev})"
                                    ));
                                    break;
                                }
                                prev = seq;
                                seqs.push(seq);
                            }
                            if bad_reason.is_none() && seqs.last().copied() != Some(header.sequence)
                            {
                                bad_reason = Some(
                                    "header.sequence не равен max sequence в DeliveredMany"
                                        .to_owned(),
                                );
                            }
                        }
                    }
                }
                if let Some(reason) = bad_reason {
                    return classify_bad_frame(
                        is_last,
                        &file,
                        offset,
                        file_len,
                        first_sequence,
                        max_sequence,
                        path,
                        id,
                        config.max_frame_bytes,
                        reason,
                    );
                }
                for seq in seqs {
                    if let Some(entry) = entries.get_mut(&seq)
                        && entry.status == EntryStatus::Pending
                    {
                        entry.status = EntryStatus::Delivered;
                    }
                }
            }
        }
        offset += total_len;
    }

    Ok(ScanOutcome::Valid(SegmentInfo {
        id,
        path: path.to_owned(),
        first_sequence,
        max_sequence,
        size_bytes: file_len,
    }))
}

#[allow(clippy::too_many_arguments)]
fn classify_bad_frame(
    is_last: bool,
    file: &File,
    offset: u64,
    file_len: u64,
    first_sequence: u64,
    max_sequence: u64,
    path: &Path,
    id: u64,
    max_frame_bytes: u64,
    reason: impl Into<String>,
) -> Result<ScanOutcome, OutboxError> {
    if is_last && !has_valid_frame_after(file, offset, file_len, max_frame_bytes) {
        truncate_tail(file, offset)?;
        return Ok(ScanOutcome::TruncatedTail(SegmentInfo {
            id,
            path: path.to_owned(),
            first_sequence,
            max_sequence,
            size_bytes: offset,
        }));
    }
    Ok(ScanOutcome::Corrupt {
        offset,
        reason: reason.into(),
    })
}

/// Проверяет, есть ли после повреждённого кадра следующий валидный кадр (признак mid-log corruption).
fn has_valid_frame_after(
    file: &File,
    bad_offset: u64,
    file_len: u64,
    max_frame_bytes: u64,
) -> bool {
    let Ok(mut probe) = file.try_clone() else {
        return true;
    };
    let mut pos = bad_offset.saturating_add(FIXED_HEADER_LEN as u64);
    let mut header = [0u8; FIXED_HEADER_LEN];
    while pos + FIXED_HEADER_LEN as u64 <= file_len {
        if probe.seek(SeekFrom::Start(pos)).is_err() || probe.read_exact(&mut header).is_err() {
            return false;
        }
        if let Ok(h) = parse_header(&header)
            && let Ok(total) = h.total_len()
            && total <= max_frame_bytes
            && pos + total <= file_len
        {
            let Ok(rest_len) = usize::try_from(total - FIXED_HEADER_LEN as u64) else {
                return true;
            };
            let mut rest = vec![0u8; rest_len];
            if probe.read_exact(&mut rest).is_ok() && rest.len() >= CRC_LEN {
                let crc_end = rest.len() - CRC_LEN;
                let expected = u32::from_le_bytes(rest[crc_end..].try_into().unwrap_or([0; 4]));
                let mut actual = crc32c::crc32c(&header);
                actual = crc32c_append(actual, &rest[..crc_end]);
                if actual == expected {
                    return true;
                }
            }
        }
        pos += 1;
    }
    false
}

fn truncate_tail(file: &File, valid_len: u64) -> Result<(), OutboxError> {
    file.set_len(valid_len)?;
    file.sync_all()?;
    Ok(())
}

#[cfg(unix)]
fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> Result<(), OutboxError> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)?;
    Ok(())
}

#[cfg(not(unix))]
fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> Result<(), OutboxError> {
    let mut cloned = file.try_clone()?;
    cloned.seek(SeekFrom::Start(offset))?;
    cloned.read_exact(buf)?;
    Ok(())
}

impl WalActor {
    fn open(
        dir: PathBuf,
        config: WalConfig,
        published: Arc<ArcSwap<Checkpoint>>,
        permits: &Arc<AdmissionController>,
        metrics: Arc<WalMetrics>,
    ) -> Result<Self, OutboxError> {
        let recovered = recover_from_disk(&dir, &config)?;
        let mut segments = recovered.segments;
        let active_segment = segments
            .pop()
            .expect("recover_from_disk всегда создаёт активный сегмент");
        let active_file = open_segment(&active_segment.path)?;
        let dlq_file = open_dlq_file(&dir)?;
        let mut dedup_file = create_dedup_file(&dir, &recovered.dedup_scan, &metrics)?;
        if !recovered.missing_dedup.is_empty() {
            let valid_offset = dedup_file.metadata()?.len();
            let repair = (|| -> Result<(), OutboxError> {
                for (batch_id, seq) in &recovered.missing_dedup {
                    append_dedup_record(&mut dedup_file, *batch_id, *seq)?;
                }
                timed_sync_data(&dedup_file, &metrics, WalSyncFile::Dedup)?;
                Ok(())
            })();
            if let Err(err) = repair {
                // При ошибке дозаписи при recovery откатываемся к валидному offset;
                // открытие завершается ошибкой (fail-stop) до запуска actor-потока.
                let _ = dedup_file.set_len(valid_offset);
                return Err(err);
            }
        }
        if recovered.dedup_needs_compaction {
            dedup_file = compact_dedup_log(&dir, &recovered.dedup_index.snapshot())?;
        }
        let mut entries = recovered.entries;
        // Восстанавливаем резервирование места для всех удерживаемых записей (включая gap).
        for stored in entries.values_mut() {
            stored._permits = Some(permits.reserve_recovered(stored.frame_bytes));
        }
        let mut table_pending: HashMap<String, TablePending> = HashMap::new();
        // Учитываем только Pending: Delivered/Dlq за gap уже не занимают квоту таблицы.
        for stored in entries
            .values()
            .filter(|e| e.status == EntryStatus::Pending)
        {
            let pending = table_pending
                .entry(stored.metadata.stream.clone())
                .or_default();
            pending.bytes = pending.bytes.saturating_add(stored.frame_bytes);
            pending.batches = pending.batches.saturating_add(1);
        }
        let dlq_count = recovered.dlq.len() as u64;
        let actor = Self {
            dir,
            config,
            active_file,
            active_segment,
            segments,
            segment_created_at: Instant::now(),
            dlq_file,
            dedup_file,
            dedup_index: recovered.dedup_index,
            entries,
            table_pending,
            dlq: recovered.dlq,
            dlq_by_batch: recovered.dlq_by_batch,
            next_sequence: recovered.next_sequence,
            contiguous_sequence: recovered.contiguous_sequence,
            next_segment_id: recovered.next_segment_id,
            dlq_count,
            quarantined_count: recovered.quarantined_count,
            pending_bytes: recovered.pending_bytes,
            oldest_unacked_unix_ms: recovered.oldest_unacked_unix_ms,
            segment_write_counter: 0,
            last_synced_counter: 0,
            last_segment_sync: Instant::now(),
            published,
            metrics,
            broken: false,
            #[cfg(test)]
            fault: None,
            #[cfg(test)]
            fail_rollback: false,
        };
        actor.publish_checkpoint();
        Ok(actor)
    }

    fn current_checkpoint(&self) -> Checkpoint {
        let mut pending_count = 0u64;
        for stored in self.entries.values() {
            if stored.status == EntryStatus::Pending {
                pending_count += 1;
            }
        }
        Checkpoint {
            last_sequence: self.next_sequence.saturating_sub(1),
            contiguous_sequence: self.contiguous_sequence,
            pending_count,
            dlq_count: self.dlq_count,
            pending_bytes: self.pending_bytes,
            oldest_unacked_unix_ms: self.oldest_unacked_unix_ms,
        }
    }

    fn publish_checkpoint(&self) {
        self.published.store(Arc::new(self.current_checkpoint()));
    }

    fn persist_checkpoint(&self) -> Result<(), OutboxError> {
        let state = DiskCheckpoint {
            checkpoint: self.current_checkpoint(),
            next_segment_id: self.next_segment_id,
        };
        write_atomic_checkpoint(&self.dir, &state)
    }

    fn rotate_segment(&mut self) -> Result<(), OutboxError> {
        timed_sync_data(&self.active_file, &self.metrics, WalSyncFile::Segment)?;
        self.active_file.sync_all()?;
        let id = self.next_segment_id;
        self.next_segment_id = self.next_segment_id.saturating_add(1);
        let path = self.dir.join(segment_file_name(id));
        let file = open_segment(&path)?;
        sync_directory(&self.dir)?;
        self.segments.push(std::mem::replace(
            &mut self.active_segment,
            SegmentInfo {
                id,
                path,
                first_sequence: self.next_sequence,
                max_sequence: 0,
                size_bytes: 0,
            },
        ));
        self.active_file = file;
        self.segment_created_at = Instant::now();
        // Старый сегмент синхронизирован выше, новый активный сегмент пока пуст и чист.
        self.note_segment_synced();
        self.persist_checkpoint()?;
        Ok(())
    }

    fn maybe_rotate(&mut self, incoming_bytes: u64) -> Result<(), OutboxError> {
        let age_exceeded = self.active_segment.max_sequence > 0
            && self.segment_created_at.elapsed() >= self.config.max_segment_age;
        let size_exceeded = self.active_segment.max_sequence > 0
            && self
                .active_segment
                .size_bytes
                .saturating_add(incoming_bytes)
                > self.config.max_segment_bytes;
        if age_exceeded || size_exceeded {
            self.rotate_segment()?;
        }
        Ok(())
    }

    fn ensure_writable(&self) -> Result<(), OutboxError> {
        if self.broken {
            return Err(OutboxError::Io(std::io::Error::other(
                "WAL переведён в fail-stop режим после неустранимой ошибки записи",
            )));
        }
        Ok(())
    }

    /// Сегмент считается грязным, только если после последнего успешного `fdatasync` сегмента
    /// были успешно записаны новые кадры.
    ///
    /// При потере питания недостающие `Relaxed`-кадры могут остаться только на хвосте файла:
    /// файловые системы с `data=ordered` фиксируют данные страниц до расширения размера файла,
    /// а CRC32C каждого кадра отсекает неполный хвост штатным `TruncatedTail` при recovery
    /// (модель PostgreSQL `synchronous_commit=off` — дыры в середине журнала не возникают).
    fn segment_is_dirty(&self) -> bool {
        self.segment_write_counter != self.last_synced_counter
    }

    fn note_segment_synced(&mut self) {
        self.last_synced_counter = self.segment_write_counter;
        self.last_segment_sync = Instant::now();
    }

    fn rollback_tail(file: &mut File, offset: u64) -> Result<(), OutboxError> {
        file.set_len(offset)?;
        file.seek(SeekFrom::End(0))?;
        Ok(())
    }

    fn write_segment_frame(&mut self, frame: &PreparedFrame) -> Result<(), OutboxError> {
        let offset = self.active_segment.size_bytes;
        #[cfg(test)]
        if matches!(
            self.fault,
            Some(FaultKind::SegmentEnospc | FaultKind::DeliveredEnospc)
        ) {
            self.fault = None;
            // Записываем часть кадра перед ENOSPC и откатываем хвост.
            let _ = self.active_file.write_all(&[0u8; 16]);
            let rollback_res = if self.fail_rollback {
                Err(())
            } else {
                Self::rollback_tail(&mut self.active_file, offset).map_err(|_| ())
            };
            if rollback_res.is_err() {
                self.broken = true;
            }
            return Err(OutboxError::Io(std::io::Error::from_raw_os_error(28)));
        }
        let res = write_all_vectored_std(&mut self.active_file, &mut frame.as_io_slices());
        if res.is_err() {
            #[cfg(test)]
            let rollback_failed = self.fail_rollback;
            #[cfg(not(test))]
            let rollback_failed = false;
            if rollback_failed || Self::rollback_tail(&mut self.active_file, offset).is_err() {
                self.broken = true;
            }
        } else {
            self.segment_write_counter = self.segment_write_counter.saturating_add(1);
        }
        res
    }

    fn process_append(
        &mut self,
        entry: NewOutboxEntry,
        encoded_metadata: Vec<u8>,
        version: u8,
        held: HeldPermits,
        bypass_table_quota: bool,
    ) -> Result<OutboxAck, OutboxError> {
        self.ensure_writable()?;
        let batch_id = entry.metadata.batch_id;
        if self.dedup_index.contains_key(&batch_id) {
            return Err(OutboxError::DuplicateBatch(batch_id));
        }
        let sequence = self.next_sequence;
        let frame = PreparedFrame::encode(
            FrameKind::Batch,
            sequence,
            encoded_metadata,
            entry.payload.clone(),
            version,
        )?;
        if !bypass_table_quota {
            self.check_table_quota(&entry.metadata.stream, entry.table_quota, frame.total_len)?;
        }
        self.maybe_rotate(frame.total_len)?;
        let offset = self.active_segment.size_bytes;
        #[cfg(test)]
        if self.fault == Some(FaultKind::DedupShortWrite) {
            self.fault = None;
            let dedup_len = self.dedup_file.metadata()?.len();
            let _ = self.dedup_file.write_all(&[0u8; 7]);
            if Self::rollback_tail(&mut self.dedup_file, dedup_len).is_err() {
                self.broken = true;
            }
            return Err(OutboxError::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "injected short write in dedup.log",
            )));
        }
        let dedup_len = self.dedup_file.metadata()?.len();
        if let Err(err) = append_dedup_record(&mut self.dedup_file, batch_id, sequence) {
            if Self::rollback_tail(&mut self.dedup_file, dedup_len).is_err() {
                self.broken = true;
            }
            return Err(err);
        }
        if let Err(err) = self.write_segment_frame(&frame) {
            #[cfg(test)]
            let rollback_failed = self.fail_rollback;
            #[cfg(not(test))]
            let rollback_failed = false;
            if rollback_failed || Self::rollback_tail(&mut self.dedup_file, dedup_len).is_err() {
                self.broken = true;
            }
            return Err(err);
        }
        self.active_segment.size_bytes = self
            .active_segment
            .size_bytes
            .checked_add(frame.total_len)
            .ok_or(OutboxError::FrameOverflow)?;
        if self.active_segment.first_sequence == 0 {
            self.active_segment.first_sequence = sequence;
        }
        self.active_segment.max_sequence = sequence;
        self.next_sequence = self.next_sequence.saturating_add(1);

        self.pending_bytes = self.pending_bytes.saturating_add(frame.total_len);
        self.oldest_unacked_unix_ms = Some(match self.oldest_unacked_unix_ms {
            Some(ts) => ts.min(entry.metadata.created_at_unix_ms),
            None => entry.metadata.created_at_unix_ms,
        });
        // Неизменяемая запись попадает в индекс чтения ДО вставки в dedup_index и компактификации:
        // активная запись защищена от вытеснения, а сбой компактификации не отменяет durable батч.
        let stream = entry.metadata.stream.clone();
        self.entries.insert(
            sequence,
            IndexedEntry {
                metadata: entry.metadata,
                segment_id: self.active_segment.id,
                offset,
                frame_bytes: frame.total_len,
                meta_len: u32::try_from(frame.metadata.len())
                    .map_err(|_| OutboxError::FrameOverflow)?,
                columns: entry.columns,
                body_kind: entry.body_kind,
                status: EntryStatus::Pending,
                #[cfg(feature = "otel")]
                trace_context: entry.trace_context,
                _permits: Some(held),
            },
        );
        let pending = self.table_pending.entry(stream).or_default();
        pending.bytes = pending.bytes.saturating_add(frame.total_len);
        pending.batches = pending.batches.saturating_add(1);
        self.dedup_index
            .insert(batch_id, sequence, |s| self.entries.contains_key(&s));
        if let Err(err) = self.maybe_compact_dedup() {
            debug_assert!(!self.broken || matches!(err, OutboxError::Broken(_)));
        }
        Ok(OutboxAck {
            batch_id,
            sequence,
            frame_bytes: frame.total_len,
            durability: entry.durability,
        })
    }

    fn maybe_compact_dedup(&mut self) -> Result<(), OutboxError> {
        let threshold = self
            .config
            .dedup_window_entries
            .saturating_add(self.config.dedup_window_entries / 4)
            .max(4096);
        let journal_len = self.dedup_file.metadata()?.len();
        // Активные записи сверх dedup_window_entries не вытесняются: не компактифицируем
        // журнал на каждый append, пока их число ограничено max_pending_batches.
        let effective_threshold = u64::try_from(threshold)
            .unwrap_or(u64::MAX)
            .max(u64::try_from(self.dedup_index.len()).unwrap_or(u64::MAX));
        let max_len = DEDUP_HEADER_LEN + effective_threshold.saturating_mul(28);
        if journal_len > max_len {
            timed_sync_data(&self.dedup_file, &self.metrics, WalSyncFile::Dedup)?;
            match compact_dedup_log(&self.dir, &self.dedup_index.snapshot()) {
                Ok(file) => self.dedup_file = file,
                Err(err @ OutboxError::Broken(_)) => {
                    self.broken = true;
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// Проверяет per-table квоты до записи кадра на диск. `None` и `Some(0)` отключают лимит.
    fn check_table_quota(
        &self,
        stream: &str,
        quota: TableQuota,
        frame_bytes: u64,
    ) -> Result<(), OutboxError> {
        let max_bytes = quota.max_outbox_bytes.filter(|&limit| limit > 0);
        let max_batches = quota.max_pending_batches.filter(|&limit| limit > 0);
        if max_bytes.is_none() && max_batches.is_none() {
            return Ok(());
        }
        let pending = self.table_pending.get(stream);
        let used_bytes = pending.map_or(0, |p| p.bytes);
        let used_batches = pending.map_or(0, |p| p.batches);
        if let Some(limit) = max_bytes
            && frame_bytes > limit.saturating_sub(used_bytes)
        {
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available: limit.saturating_sub(used_bytes),
            });
        }
        if let Some(limit) = max_batches
            && used_batches >= limit
        {
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available: u64::try_from(limit.saturating_sub(used_batches)).unwrap_or(u64::MAX),
            });
        }
        Ok(())
    }

    /// Снимает запись потока с per-table учёта после durable-перехода из `Pending`.
    fn release_table_pending(&mut self, stream: &str, frame_bytes: u64) {
        let mut remove = false;
        if let Some(pending) = self.table_pending.get_mut(stream) {
            let bytes = pending.bytes.checked_sub(frame_bytes);
            debug_assert!(
                bytes.is_some(),
                "per-table bytes underflow для {stream}: {} < {frame_bytes}",
                pending.bytes
            );
            let batches = pending.batches.checked_sub(1);
            debug_assert!(
                batches.is_some(),
                "per-table batches underflow для {stream}"
            );
            pending.bytes = bytes.unwrap_or(0);
            pending.batches = batches.unwrap_or(0);
            remove = pending.batches == 0 && pending.bytes == 0;
        }
        if remove {
            self.table_pending.remove(stream);
        }
    }

    fn process_mark_delivered(&mut self, batch_id: BatchId) -> Result<(), OutboxError> {
        self.ensure_writable()?;
        let sequence = self
            .dedup_index
            .get(&batch_id)
            .ok_or(OutboxError::UnknownBatch(batch_id))?;
        let Some(stored) = self.entries.get(&sequence) else {
            if self.dlq_by_batch.contains_key(&batch_id) {
                return Err(OutboxError::InvalidTransition {
                    batch_id,
                    current: "Dlq",
                    requested: "Delivered",
                });
            }
            // Повторное подтверждение уже вытесненного retention'ом батча идемпотентно.
            return Ok(());
        };
        match stored.status {
            EntryStatus::Pending | EntryStatus::Delivered => {
                let was_pending = stored.status == EntryStatus::Pending;
                let frame = PreparedFrame::encode(
                    FrameKind::Delivered,
                    sequence,
                    Vec::new(),
                    Bytes::new(),
                    frame_version(false),
                )?;
                self.maybe_rotate(frame.total_len)?;
                self.write_segment_frame(&frame)?;
                timed_sync_data(&self.active_file, &self.metrics, WalSyncFile::Segment)?;
                self.note_segment_synced();
                self.active_segment.size_bytes = self
                    .active_segment
                    .size_bytes
                    .saturating_add(frame.total_len);
                self.active_segment.max_sequence = self.active_segment.max_sequence.max(sequence);
                if let Some(entry) = self.entries.get_mut(&sequence) {
                    entry.status = EntryStatus::Delivered;
                    if was_pending {
                        let stream = entry.metadata.stream.clone();
                        let frame_bytes = entry.frame_bytes;
                        self.release_table_pending(&stream, frame_bytes);
                    }
                }
                self.advance_checkpoint()?;
                Ok(())
            }
            EntryStatus::Dlq => Err(OutboxError::InvalidTransition {
                batch_id,
                current: "Dlq",
                requested: "Delivered",
            }),
        }
    }

    fn process_mark_delivered_many(&mut self, batch_ids: &[BatchId]) -> Result<(), OutboxError> {
        self.ensure_writable()?;
        if batch_ids.is_empty() {
            return Ok(());
        }
        // Фаза пре-валидации: ни одной записи на диск и ни одной мутации памяти до конца цикла.
        let mut seq_set = BTreeSet::new();
        for batch_id in batch_ids {
            let Some(seq) = self.dedup_index.get(batch_id) else {
                continue;
            };
            let Some(stored) = self.entries.get(&seq) else {
                continue;
            };
            match stored.status {
                EntryStatus::Pending => {
                    seq_set.insert(seq);
                }
                EntryStatus::Delivered => {}
                EntryStatus::Dlq => {
                    return Err(OutboxError::InvalidTransition {
                        batch_id: *batch_id,
                        current: "Dlq",
                        requested: "Delivered",
                    });
                }
            }
        }
        if seq_set.is_empty() {
            return Ok(());
        }
        let sorted: Vec<u64> = seq_set.into_iter().collect();
        for chunk in sorted.chunks(MAX_DELIVERED_CHUNK) {
            let Some(&max_seq) = chunk.last() else {
                continue;
            };
            let mut payload = Vec::with_capacity(4 + chunk.len() * 8);
            payload.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
            for &seq in chunk {
                payload.extend_from_slice(&seq.to_le_bytes());
            }
            let frame = PreparedFrame::encode(
                FrameKind::DeliveredMany,
                max_seq,
                Vec::new(),
                Bytes::from(payload),
                frame_version(false),
            )?;
            self.maybe_rotate(frame.total_len)?;
            // При ошибке записи `write_segment_frame` уже откатил хвост (или выставил `broken`),
            // а память `entries`/чекпоинт не тронуты.
            self.write_segment_frame(&frame)?;
            // Размер файла в page cache действительно вырос; статусы меняем только после `fdatasync`.
            self.active_segment.size_bytes = self
                .active_segment
                .size_bytes
                .saturating_add(frame.total_len);
            #[cfg(test)]
            if self.fault == Some(FaultKind::SegmentSyncFail) {
                self.fault = None;
                return Err(OutboxError::Io(std::io::Error::from_raw_os_error(5)));
            }
            timed_sync_data(&self.active_file, &self.metrics, WalSyncFile::Segment)?;
            self.note_segment_synced();

            self.active_segment.max_sequence = self.active_segment.max_sequence.max(max_seq);
            for &seq in chunk {
                if let Some(entry) = self.entries.get_mut(&seq)
                    && entry.status == EntryStatus::Pending
                {
                    entry.status = EntryStatus::Delivered;
                    let stream = entry.metadata.stream.clone();
                    let frame_bytes = entry.frame_bytes;
                    self.release_table_pending(&stream, frame_bytes);
                }
            }
            self.advance_checkpoint()?;
        }
        Ok(())
    }

    fn process_mark_dlq(
        &mut self,
        batch_id: BatchId,
        reason: DlqReason,
    ) -> Result<(), OutboxError> {
        self.ensure_writable()?;
        let sequence = self
            .dedup_index
            .get(&batch_id)
            .ok_or(OutboxError::UnknownBatch(batch_id))?;
        let Some(stored) = self.entries.get(&sequence) else {
            return Ok(());
        };
        if stored.status != EntryStatus::Pending {
            return Ok(());
        }
        let dlq_entry = DlqEntry {
            entry: OutboxEntry {
                metadata: stored.metadata.clone(),
                payload: self.read_payload_for_entry(sequence)?,
                sequence,
                columns: stored.columns.clone(),
                body_kind: stored.body_kind,
                #[cfg(feature = "otel")]
                trace_context: stored.trace_context.clone(),
            },
            reason,
        };
        #[cfg(test)]
        if self.fault == Some(FaultKind::DlqEnospc) {
            self.fault = None;
            let dlq_len = self.dlq_file.metadata()?.len();
            let _ = self.dlq_file.write_all(&[0u8; 12]);
            if Self::rollback_tail(&mut self.dlq_file, dlq_len).is_err() {
                self.broken = true;
            }
            return Err(OutboxError::Io(std::io::Error::from_raw_os_error(28)));
        }
        if let Err(err) = append_dlq_record(&mut self.dlq_file, &dlq_entry, &self.metrics) {
            #[cfg(test)]
            let rollback_failed = self.fail_rollback;
            #[cfg(not(test))]
            let rollback_failed = false;
            if rollback_failed || matches!(err, OutboxError::Broken(_)) {
                self.broken = true;
            }
            return Err(err);
        }
        self.dlq_by_batch.insert(batch_id, self.dlq.len());
        self.dlq.push(dlq_entry);
        self.dlq_count = self.dlq.len() as u64;
        if let Some(entry) = self.entries.get_mut(&sequence) {
            entry.status = EntryStatus::Dlq;
            let stream = entry.metadata.stream.clone();
            let frame_bytes = entry.frame_bytes;
            self.release_table_pending(&stream, frame_bytes);
        }
        self.advance_checkpoint()?;
        Ok(())
    }

    fn advance_checkpoint(&mut self) -> Result<(), OutboxError> {
        let mut changed = false;
        while let Some(front) = self.entries.first_key_value() {
            let seq = *front.0;
            if front.1.status == EntryStatus::Pending {
                break;
            }
            let (_, stored) = self.entries.pop_first().expect("front существует");
            self.pending_bytes = self.pending_bytes.saturating_sub(stored.frame_bytes);
            self.contiguous_sequence = seq;
            // RAII-пермиты освобождаются при drop записи.
            drop(stored);
            changed = true;
        }
        if changed {
            self.recompute_oldest_unacked();
            self.persist_checkpoint()?;
            self.apply_retention()?;
        }
        Ok(())
    }

    fn recompute_oldest_unacked(&mut self) {
        self.oldest_unacked_unix_ms = self
            .entries
            .values()
            .filter(|e| e.status == EntryStatus::Pending)
            .map(|e| e.metadata.created_at_unix_ms)
            .min();
    }

    fn apply_retention(&mut self) -> Result<(), OutboxError> {
        while let Some(front) = self.segments.first() {
            if front.max_sequence == 0 || front.max_sequence > self.contiguous_sequence {
                break;
            }
            let removed = self.segments.remove(0);
            match std::fs::remove_file(&removed.path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    // При ошибке удаления возвращаем сегмент в список, чтобы не потерять учёт.
                    self.segments.insert(0, removed);
                    return Err(OutboxError::Io(err));
                }
            }
        }
        Ok(())
    }

    fn segment_path_for(&self, segment_id: u64) -> Result<&Path, OutboxError> {
        if segment_id == self.active_segment.id {
            return Ok(&self.active_segment.path);
        }
        self.segments
            .iter()
            .find(|s| s.id == segment_id)
            .map(|s| s.path.as_path())
            .ok_or_else(|| OutboxError::Codec(format!("сегмент {segment_id} не найден")))
    }

    fn read_payload_for_entry(&self, sequence: u64) -> Result<Bytes, OutboxError> {
        let stored = self
            .entries
            .get(&sequence)
            .ok_or_else(|| OutboxError::Codec("запись не найдена для чтения payload".into()))?;
        let meta_len = usize::try_from(stored.meta_len).map_err(|_| OutboxError::FrameOverflow)?;
        let path = self.segment_path_for(stored.segment_id)?;
        let file = File::open(path)?;
        let payload_len = stored
            .frame_bytes
            .saturating_sub((FIXED_HEADER_LEN + meta_len + CRC_LEN) as u64);
        let mut buf =
            vec![0u8; usize::try_from(payload_len).map_err(|_| OutboxError::FrameOverflow)?];
        pread_exact(
            &file,
            &mut buf,
            stored.offset + FIXED_HEADER_LEN as u64 + meta_len as u64,
        )?;
        Ok(Bytes::from(buf))
    }

    fn process_read(
        &self,
        cursor: OutboxCursor,
        limits: ReadLimits,
    ) -> Result<Vec<OutboxEntry>, OutboxError> {
        if limits.max_entries == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut bytes = 0u64;
        for (seq, stored) in self.entries.range(cursor.from_sequence..) {
            if stored.status != EntryStatus::Pending {
                continue;
            }
            if out.len() >= limits.max_entries {
                break;
            }
            let meta_len =
                usize::try_from(stored.meta_len).map_err(|_| OutboxError::FrameOverflow)?;
            let payload_len = stored
                .frame_bytes
                .saturating_sub((FIXED_HEADER_LEN + meta_len + CRC_LEN) as u64);
            if !out.is_empty() && bytes.saturating_add(payload_len) > limits.max_bytes {
                break;
            }
            let path = self.segment_path_for(stored.segment_id)?;
            let file = File::open(path)?;
            let mut buf =
                vec![0u8; usize::try_from(payload_len).map_err(|_| OutboxError::FrameOverflow)?];
            pread_exact(
                &file,
                &mut buf,
                stored.offset + FIXED_HEADER_LEN as u64 + meta_len as u64,
            )?;
            bytes = bytes.saturating_add(payload_len);
            out.push(OutboxEntry {
                metadata: stored.metadata.clone(),
                payload: Bytes::from(buf),
                sequence: *seq,
                columns: stored.columns.clone(),
                body_kind: stored.body_kind,
                #[cfg(feature = "otel")]
                trace_context: stored.trace_context.clone(),
            });
        }
        Ok(out)
    }

    fn process_lookup(&self, batch_id: BatchId) -> Option<OutboxAck> {
        let sequence = self.dedup_index.get(&batch_id)?;
        let stored = self.entries.get(&sequence);
        Some(OutboxAck {
            batch_id,
            sequence,
            frame_bytes: stored.map_or(0, |s| s.frame_bytes),
            durability: Durability::GroupSync,
        })
    }

    fn process_shutdown(&mut self) -> Result<(), OutboxError> {
        timed_sync_data(&self.active_file, &self.metrics, WalSyncFile::Segment)?;
        self.note_segment_synced();
        self.active_file.sync_all()?;
        timed_sync_data(&self.dlq_file, &self.metrics, WalSyncFile::Dlq)?;
        timed_sync_data(&self.dedup_file, &self.metrics, WalSyncFile::Dedup)?;
        self.persist_checkpoint()?;
        sync_directory(&self.dir)?;
        Ok(())
    }
}

/// Запускает actor-поток и возвращает handle для ожидания завершения.
pub(crate) fn spawn_actor(
    config: WalConfig,
    published: Arc<ArcSwap<Checkpoint>>,
    permits: Arc<AdmissionController>,
    rx: Receiver<Command>,
    ready: oneshot::Sender<Result<u64, OutboxError>>,
    stopped: Arc<AtomicBool>,
    metrics: Arc<WalMetrics>,
) -> Result<std::thread::JoinHandle<()>, OutboxError> {
    let dir = config.dir.clone();
    std::thread::Builder::new()
        .name("rouse-wal-actor".to_owned())
        .spawn(move || {
            let actor = match WalActor::open(dir, config, Arc::clone(&published), &permits, metrics)
            {
                Ok(actor) => actor,
                Err(err) => {
                    let _ = ready.send(Err(err));
                    return;
                }
            };
            let quarantined = actor.quarantined_count;
            if ready.send(Ok(quarantined)).is_err() {
                return;
            }
            run_actor_loop(actor, rx, stopped);
        })
        .map_err(OutboxError::Io)
}

fn run_actor_loop(mut actor: WalActor, rx: Receiver<Command>, stopped: Arc<AtomicBool>) {
    let mut group: Vec<Command> = Vec::with_capacity(actor.config.group_commit_max_commands);
    let mut shutting_down = false;
    let mut graceful_shutdown_done = false;
    while !shutting_down {
        let interval = actor.config.relaxed_sync_interval;
        if interval > Duration::ZERO
            && actor.segment_is_dirty()
            && actor.last_segment_sync.elapsed() >= interval
        {
            match timed_sync_data(&actor.active_file, &actor.metrics, WalSyncFile::Segment) {
                Ok(()) => actor.note_segment_synced(),
                Err(err) => {
                    // Повторная попытка не чаще одного интервала, чтобы ошибка диска не создавала busy-loop.
                    actor.last_segment_sync = Instant::now();
                    tracing::error!(%err, "фоновый fdatasync сегмента WAL завершился ошибкой");
                }
            }
        }
        // На грязном сегменте ждём команду не дольше остатка интервала: по таймауту цикл просыпается
        // и сбрасывает накопленные `Relaxed` кадры ровно один раз. Чистый сегмент блокируется в `recv()`.
        let first = if interval > Duration::ZERO && actor.segment_is_dirty() {
            let remaining = interval.saturating_sub(actor.last_segment_sync.elapsed());
            match rx.recv_timeout(remaining.max(Duration::from_millis(1))) {
                Ok(cmd) => cmd,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            }
        } else {
            match rx.recv() {
                Ok(cmd) => cmd,
                Err(_) => break,
            }
        };
        let first_bytes = match &first {
            Command::Append { frame_bytes, .. } => *frame_bytes,
            _ => 0,
        };
        group.clear();
        group.push(first);
        let mut group_bytes = first_bytes;
        let wants_sync = group.iter().any(|c| {
            matches!(c, Command::Append { entry, .. } if entry.durability == Durability::GroupSync)
        });
        let deadline = Instant::now() + actor.config.group_sync_delay;
        loop {
            if group.len() >= actor.config.group_commit_max_commands
                || group_bytes >= actor.config.group_commit_max_bytes
            {
                break;
            }
            match rx.try_recv() {
                Ok(cmd) => {
                    if let Command::Append { frame_bytes, .. } = &cmd {
                        group_bytes = group_bytes.saturating_add(*frame_bytes);
                    }
                    group.push(cmd);
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    if !wants_sync || actor.config.group_sync_delay.is_zero() {
                        break;
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        break;
                    }
                    match rx.recv_timeout(deadline - now) {
                        Ok(cmd) => {
                            if let Command::Append { frame_bytes, .. } = &cmd {
                                group_bytes = group_bytes.saturating_add(*frame_bytes);
                            }
                            group.push(cmd);
                        }
                        Err(RecvTimeoutError::Timeout) => break,
                        Err(RecvTimeoutError::Disconnected) => break,
                    }
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    shutting_down = true;
                    break;
                }
            }
        }

        let has_group_sync = group.iter().any(|c| {
            matches!(c, Command::Append { entry, .. } if entry.durability == Durability::GroupSync)
        });
        #[cfg(feature = "otel")]
        let group_sync_span = if has_group_sync {
            let span = otel_span!(OtelSpanKind::Internal, "rouse.wal.group_sync", None);
            span.set_u64("rouse.wal.group_commands", group.len() as u64);
            span.set_u64("rouse.wal.group_bytes", group_bytes);
            let mut links = 0usize;
            let mut dropped_links = 0u64;
            for cmd in &group {
                if let Command::Append { entry, .. } = cmd
                    && let Some(ctx) = &entry.trace_context
                {
                    if links < MAX_GROUP_SYNC_LINKS {
                        span.add_link(ctx);
                        links += 1;
                    } else {
                        dropped_links += 1;
                    }
                }
            }
            if dropped_links > 0 {
                span.set_u64("rouse.trace_links_dropped", dropped_links);
            }
            span
        } else {
            OtelSpan::noop()
        };
        let mut pending_writes = Vec::new();
        let mut pending_transitions = Vec::new();
        let mut shutdown_reply = None;
        for cmd in group.drain(..) {
            match cmd {
                Command::Append {
                    entry,
                    encoded_metadata,
                    version,
                    permits,
                    dlq,
                    reply,
                    ..
                } => {
                    // `append_dlq` обходит per-table квоту: DLQ не должен блокироваться
                    // переполненной таблицей, а `process_mark_dlq` сразу снимает учёт записи.
                    let res = actor.process_append(
                        *entry,
                        encoded_metadata,
                        version,
                        permits,
                        dlq.is_some(),
                    );
                    if let (Ok(ack), Some(reason)) = (&res, dlq)
                        && let Err(err) = actor.process_mark_dlq(ack.batch_id, reason)
                    {
                        // Батч уже durable в сегменте: отвечаем ошибкой перевода в DLQ, а повторный
                        // append вернёт DuplicateBatch и клиент идемпотентно повторит mark_dlq.
                        let _ = reply.send(Err(err));
                        continue;
                    }
                    pending_writes.push((res, reply));
                }
                Command::MarkDelivered { batch_id, reply } => {
                    let res = actor.process_mark_delivered(batch_id);
                    pending_transitions.push((res, reply));
                }
                Command::MarkDeliveredMany { batch_ids, reply } => {
                    let res = actor.process_mark_delivered_many(&batch_ids);
                    pending_transitions.push((res, reply));
                }
                Command::MarkDlq {
                    batch_id,
                    reason,
                    reply,
                } => {
                    let res = actor.process_mark_dlq(batch_id, reason);
                    pending_transitions.push((res, reply));
                }
                Command::Read {
                    cursor,
                    limits,
                    reply,
                } => {
                    let res = actor.process_read(cursor, limits);
                    let _ = reply.send(res);
                }
                Command::Lookup { batch_id, reply } => {
                    let res = actor.process_lookup(batch_id);
                    let _ = reply.send(res);
                }
                Command::DlqEntries { reply } => {
                    let _ = reply.send(actor.dlq.clone());
                }
                Command::Flush { reply } => {
                    let res =
                        timed_sync_data(&actor.active_file, &actor.metrics, WalSyncFile::Segment)
                            .map_err(OutboxError::Io);
                    if res.is_ok() {
                        actor.note_segment_synced();
                    }
                    let _ = reply.send(res);
                }
                #[cfg(test)]
                Command::InjectFault { fault, reply } => {
                    actor.fault = Some(fault);
                    let _ = reply.send(());
                }
                #[cfg(test)]
                Command::SetRollbackFailure { reply } => {
                    actor.fail_rollback = true;
                    let _ = reply.send(());
                }
                Command::Shutdown { reply } => {
                    shutdown_reply = Some(reply);
                    shutting_down = true;
                }
            }
        }
        let sync_res: Option<Result<(), OutboxError>> = {
            // Перемещаем владение спаном во внутренний блок: спан завершается и попадает в
            // SpanExporter до `publish_checkpoint` и до отправки ACK клиентам.
            #[cfg(feature = "otel")]
            let group_sync_span = group_sync_span;
            if has_group_sync {
                #[cfg(feature = "otel")]
                let res = sync_group(&actor, &group_sync_span);
                #[cfg(not(feature = "otel"))]
                let res = sync_group(&actor);
                Some(res)
            } else {
                None
            }
        };
        // Общий `fdatasync` группы сбрасывает и все предшествующие `Relaxed` записи этого файла.
        if matches!(sync_res, Some(Ok(()))) {
            actor.note_segment_synced();
        }
        // Публикуем чекпоинт до отправки ACK, чтобы `checkpoint()` сразу после `append()`
        // или `mark_delivered`/`mark_dlq` (в том числе при gap в голове) видел новое состояние.
        actor.publish_checkpoint();
        for (res, reply) in pending_transitions {
            let _ = reply.send(res);
        }
        for (res, reply) in pending_writes {
            let final_res = match (res, &sync_res) {
                (Ok(ack), Some(Ok(())) | None) => Ok(ack),
                (_, Some(Err(err))) => Err(OutboxError::Io(std::io::Error::other(err.to_string()))),
                (Err(err), Some(Ok(())) | None) => Err(err),
            };
            let _ = reply.send(final_res);
        }
        if let Some(reply) = shutdown_reply {
            let res = actor.process_shutdown();
            graceful_shutdown_done = true;
            let _ = reply.send(res);
        }
    }
    stopped.store(true, Ordering::Release);
    // При явном `Command::Shutdown` синхронизация уже выполнена до ответа вызывающему: повторный
    // `process_shutdown` здесь писал бы `checkpoint.bin.tmp` параллельно с уже открытым новым WAL.
    if !graceful_shutdown_done {
        let _ = actor.process_shutdown();
    }
}

#[cfg(feature = "otel")]
fn sync_group(actor: &WalActor, span: &OtelSpan) -> Result<(), OutboxError> {
    if let Err(err) = sync_group_file(
        &actor.active_file,
        &actor.metrics,
        WalSyncFile::Segment,
        span,
    ) {
        span.set_str("rouse.wal.sync_result", "error");
        span.set_error("wal_sync_error");
        return Err(err);
    }
    if let Err(err) = sync_group_file(&actor.dedup_file, &actor.metrics, WalSyncFile::Dedup, span) {
        span.set_str("rouse.wal.sync_result", "error");
        span.set_error("wal_sync_error");
        return Err(err);
    }
    span.set_str("rouse.wal.sync_result", "ok");
    Ok(())
}

#[cfg(feature = "otel")]
fn sync_group_file(
    file: &File,
    metrics: &WalMetrics,
    kind: WalSyncFile,
    span: &OtelSpan,
) -> Result<(), OutboxError> {
    let started = Instant::now();
    let result = timed_sync_data(file, metrics, kind);
    let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
    let result_str = if result.is_ok() { "ok" } else { "error" };
    if let Some(ts) = span.as_tracing_span() {
        match kind {
            WalSyncFile::Segment => tracing::event!(
                name: "segment_fdatasync",
                target: "rouse",
                parent: ts,
                tracing::Level::INFO,
                duration_ms = duration_ms,
                result = result_str,
            ),
            WalSyncFile::Dedup => tracing::event!(
                name: "dedup_fdatasync",
                target: "rouse",
                parent: ts,
                tracing::Level::INFO,
                duration_ms = duration_ms,
                result = result_str,
            ),
            WalSyncFile::Dlq => {}
        }
    }
    result.map_err(OutboxError::Io)
}

#[cfg(not(feature = "otel"))]
fn sync_group(actor: &WalActor) -> Result<(), OutboxError> {
    timed_sync_data(&actor.active_file, &actor.metrics, WalSyncFile::Segment)
        .map_err(OutboxError::Io)?;
    timed_sync_data(&actor.dedup_file, &actor.metrics, WalSyncFile::Dedup).map_err(OutboxError::Io)
}
