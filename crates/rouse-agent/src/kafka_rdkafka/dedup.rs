//! Идемпотентная дедупликация записей Kafka по диапазонам offsets, уже сохранённым в WAL.
//!
//! `BatchId` микробатча зависит от его границ: при повторном чтении после рестарта, rebalance
//! или сброса consumer group тот же offset может попасть в другой микробатч. Журнал
//! `kafka_dedup.log` в каталоге WAL хранит непрерывные диапазоны `[start, end)` offsets,
//! для которых запись в WAL (или DLQ) уже подтверждена, чтобы не писать их повторно.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use rouse_core::BatchId;

use crate::kafka::KafkaPartition;

const FILE_NAME: &str = "kafka_dedup.log";
const MAGIC: &[u8; 4] = b"RKD1";
const TAG_LEN: usize = 16;
const MAX_RECORD_LEN: u32 = 1 << 20;
const COMPACT_THRESHOLD_BYTES: u64 = 256 << 10;

/// Ключ дедупликации: группа потребителей и партиция Kafka.
///
/// Схема в ключ не входит: одна позиция `(topic, partition, offset)` при повторном чтении
/// является той же позицией независимо от схемы, а чередование схем в партиции не должно
/// разбивать непрерывные диапазоны offsets на разрозненные единичные интервалы.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct OffsetKey {
    pub group_id: String,
    pub partition: KafkaPartition,
}

/// Проверяет, покрыт ли `offset` одним из непересекающихся отсортированных диапазонов `[start, end)`.
pub(crate) fn is_covered(ranges: &[(i64, i64)], offset: i64) -> bool {
    let idx = ranges.partition_point(|&(start, _)| start <= offset);
    idx > 0 && ranges[idx - 1].1 > offset
}

/// Добавляет непрерывный диапазон `[start, end)` в отсортированный список, сливая соседние
/// и пересекающиеся диапазоны. Возвращает `true`, если список изменился.
pub(crate) fn insert_range(ranges: &mut Vec<(i64, i64)>, mut start: i64, mut end: i64) -> bool {
    if start >= end {
        return false;
    }
    let mut merged = Vec::with_capacity(ranges.len() + 1);
    let mut tail_open = false;
    for &(s, e) in ranges.iter() {
        if e < start {
            merged.push((s, e));
        } else if s > end {
            if !tail_open {
                merged.push((start, end));
                tail_open = true;
            }
            merged.push((s, e));
        } else {
            start = start.min(s);
            end = end.max(e);
            if tail_open {
                if let Some(last) = merged.last_mut() {
                    *last = (start, end);
                }
            } else {
                merged.push((start, end));
                tail_open = true;
            }
        }
    }
    if !tail_open {
        merged.push((start, end));
    }
    if *ranges == merged {
        false
    } else {
        *ranges = merged;
        true
    }
}

/// Журнал и индекс диапазонов offsets, уже записанных в WAL.
pub(crate) struct KafkaOffsetIndex {
    dir: PathBuf,
    file: File,
    sync_writes: bool,
    ranges: HashMap<OffsetKey, Vec<(i64, i64)>>,
    file_bytes: u64,
}

impl KafkaOffsetIndex {
    /// Открывает журнал в каталоге WAL, отсекает повреждённый хвост и восстанавливает индекс.
    pub fn open(dir: &Path, sync_writes: bool) -> std::io::Result<Self> {
        let path = dir.join(FILE_NAME);
        let existed = path.exists();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        if !existed {
            file.write_all(MAGIC)?;
            file.sync_data()?;
            File::open(dir)?.sync_all()?;
        }
        let mut file_bytes = file.metadata()?.len();
        if file_bytes < MAGIC.len() as u64 {
            file.set_len(0)?;
            file.write_all(MAGIC)?;
            file.sync_data()?;
            file_bytes = MAGIC.len() as u64;
        }
        let mut index = Self {
            dir: dir.to_path_buf(),
            file,
            sync_writes,
            ranges: HashMap::new(),
            file_bytes,
        };
        let valid_len = index.scan()?;
        if valid_len < index.file_bytes {
            index.file.set_len(valid_len)?;
            index.file.sync_data()?;
            index.file_bytes = valid_len;
        }
        index.file.seek(SeekFrom::Start(valid_len))?;
        if valid_len > COMPACT_THRESHOLD_BYTES {
            index.compact()?;
        }
        Ok(index)
    }

    /// Возвращает `true`, если запись `(key, offset)` уже сохранена в WAL.
    pub fn contains(&self, key: &OffsetKey, offset: i64) -> bool {
        self.ranges
            .get(key)
            .is_some_and(|ranges| is_covered(ranges, offset))
    }

    /// Фиксирует пакет диапазонов как сохранённые в WAL одним `sync_data` журнала.
    pub fn mark_durable_batch(
        &mut self,
        updates: impl IntoIterator<Item = (OffsetKey, i64, i64)>,
    ) -> std::io::Result<()> {
        let mut changed = Vec::new();
        for (key, start, end) in updates {
            if start >= end {
                continue;
            }
            let entry = self.ranges.entry(key.clone()).or_default();
            if insert_range(entry, start, end) {
                changed.push((key, entry.clone()));
            }
        }
        if changed.is_empty() {
            return Ok(());
        }
        for (key, ranges) in &changed {
            let encoded = encode_record(key, ranges);
            self.file.write_all(&encoded)?;
            self.file_bytes += encoded.len() as u64;
        }
        if self.sync_writes {
            self.file.sync_data()?;
        }
        if self.file_bytes > COMPACT_THRESHOLD_BYTES {
            self.compact()?;
        }
        Ok(())
    }

    fn scan(&mut self) -> std::io::Result<u64> {
        self.file.seek(SeekFrom::Start(MAGIC.len() as u64))?;
        let mut offset = MAGIC.len() as u64;
        let mut len_buf = [0u8; 4];
        loop {
            match self.file.read_exact(&mut len_buf) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(err) => return Err(err),
            }
            let len = u32::from_le_bytes(len_buf);
            if len == 0 || len > MAX_RECORD_LEN {
                break;
            }
            let mut buf = vec![0u8; len as usize + TAG_LEN];
            match self.file.read_exact(&mut buf) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(err) => return Err(err),
            }
            let (body, tag) = buf.split_at(len as usize);
            if !verify_tag(len, body, tag) {
                break;
            }
            let Some((key, ranges)) = decode_body(body) else {
                break;
            };
            self.ranges.insert(key, ranges);
            offset += 4 + u64::from(len) + TAG_LEN as u64;
        }
        Ok(offset)
    }

    /// Атомарно перезаписывает журнал одной записью на ключ и синхронизирует каталог.
    fn compact(&mut self) -> std::io::Result<()> {
        let tmp_path = self.dir.join(format!("{FILE_NAME}.tmp"));
        {
            let mut tmp = File::create(&tmp_path)?;
            tmp.write_all(MAGIC)?;
            let mut keys: Vec<&OffsetKey> = self.ranges.keys().collect();
            keys.sort_by(|a, b| {
                (&a.group_id, &a.partition.topic, a.partition.partition).cmp(&(
                    &b.group_id,
                    &b.partition.topic,
                    b.partition.partition,
                ))
            });
            for key in keys {
                if let Some(ranges) = self.ranges.get(key) {
                    tmp.write_all(&encode_record(key, ranges))?;
                }
            }
            tmp.sync_all()?;
        }
        std::fs::rename(&tmp_path, self.dir.join(FILE_NAME))?;
        File::open(&self.dir)?.sync_all()?;
        self.file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join(FILE_NAME))?;
        self.file.seek(SeekFrom::End(0))?;
        self.file_bytes = self.file.metadata()?.len();
        Ok(())
    }
}

fn record_tag(len: u32, body: &[u8]) -> [u8; TAG_LEN] {
    let mut material = Vec::with_capacity(4 + body.len());
    material.extend_from_slice(&len.to_le_bytes());
    material.extend_from_slice(body);
    let digest = BatchId::from_dedup_key(&material);
    let mut tag = [0u8; TAG_LEN];
    tag.copy_from_slice(&digest.as_bytes()[..TAG_LEN]);
    tag
}

fn verify_tag(len: u32, body: &[u8], tag: &[u8]) -> bool {
    record_tag(len, body).as_slice() == tag
}

fn encode_record(key: &OffsetKey, ranges: &[(i64, i64)]) -> Vec<u8> {
    let mut body = Vec::with_capacity(64 + key.group_id.len() + key.partition.topic.len());
    body.extend_from_slice(&(key.group_id.len() as u16).to_le_bytes());
    body.extend_from_slice(key.group_id.as_bytes());
    body.extend_from_slice(&(key.partition.topic.len() as u16).to_le_bytes());
    body.extend_from_slice(key.partition.topic.as_bytes());
    body.extend_from_slice(&key.partition.partition.to_le_bytes());
    body.extend_from_slice(&(ranges.len() as u32).to_le_bytes());
    for &(start, end) in ranges {
        body.extend_from_slice(&start.to_le_bytes());
        body.extend_from_slice(&end.to_le_bytes());
    }
    let len = body.len() as u32;
    let tag = record_tag(len, &body);
    let mut out = Vec::with_capacity(4 + body.len() + TAG_LEN);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&tag);
    out
}

fn decode_body(body: &[u8]) -> Option<(OffsetKey, Vec<(i64, i64)>)> {
    let mut cursor = 0usize;
    let group = read_str(body, &mut cursor)?;
    let topic = read_str(body, &mut cursor)?;
    let partition = i32::from_le_bytes(body.get(cursor..cursor + 4)?.try_into().ok()?);
    cursor += 4;
    let range_count = u32::from_le_bytes(body.get(cursor..cursor + 4)?.try_into().ok()?) as usize;
    cursor += 4;
    if range_count > body.len() / 16 || cursor + range_count * 16 != body.len() {
        return None;
    }
    let mut ranges = Vec::with_capacity(range_count);
    for _ in 0..range_count {
        let start = read_i64(body, &mut cursor)?;
        let end = read_i64(body, &mut cursor)?;
        if start >= end {
            return None;
        }
        ranges.push((start, end));
    }
    Some((
        OffsetKey {
            group_id: group,
            partition: KafkaPartition { topic, partition },
        },
        ranges,
    ))
}

fn read_str(buf: &[u8], cursor: &mut usize) -> Option<String> {
    let len = u16::from_le_bytes(buf.get(*cursor..*cursor + 2)?.try_into().ok()?) as usize;
    *cursor += 2;
    let bytes = buf.get(*cursor..*cursor + len)?;
    *cursor += len;
    std::str::from_utf8(bytes).ok().map(str::to_owned)
}

fn read_i64(buf: &[u8], cursor: &mut usize) -> Option<i64> {
    let value = i64::from_le_bytes(buf.get(*cursor..*cursor + 8)?.try_into().ok()?);
    *cursor += 8;
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(partition: i32) -> OffsetKey {
        OffsetKey {
            group_id: "cg".to_owned(),
            partition: KafkaPartition {
                topic: "events".to_owned(),
                partition,
            },
        }
    }

    #[test]
    fn range_insert_merges_contiguous_and_keeps_out_of_order_gaps() {
        let mut ranges = Vec::new();
        assert!(insert_range(&mut ranges, 10, 15));
        assert!(insert_range(&mut ranges, 0, 5));
        assert!(!is_covered(&ranges, 5));
        assert!(!is_covered(&ranges, 9));
        // Сдвиг границ и соседние диапазоны сливаются в один непрерывный префикс.
        assert!(insert_range(&mut ranges, 5, 10));
        assert_eq!(ranges, vec![(0, 15)]);
        assert!(is_covered(&ranges, 0));
        assert!(is_covered(&ranges, 14));
        assert!(!is_covered(&ranges, 15));
        assert!(!insert_range(&mut ranges, 3, 12));
        assert_eq!(ranges, vec![(0, 15)]);
    }

    #[test]
    fn journal_recovers_after_reopen_and_truncates_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut index = KafkaOffsetIndex::open(dir.path(), true).unwrap();
            index
                .mark_durable_batch([(key(0), 0, 10), (key(0), 10, 32)])
                .unwrap();
            index.mark_durable_batch([(key(1), 5, 6)]).unwrap();
        }
        // Дописываем оборванный кадр (имитация сбоя питания при записи журнала).
        let path = dir.path().join(FILE_NAME);
        let valid_len = std::fs::metadata(&path).unwrap().len();
        {
            use std::io::Write;
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(&[9, 0, 0, 0, 1, 2, 3]).unwrap();
        }
        let index = KafkaOffsetIndex::open(dir.path(), true).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), valid_len);
        assert!(index.contains(&key(0), 0));
        assert!(index.contains(&key(0), 31));
        assert!(!index.contains(&key(0), 32));
        assert!(index.contains(&key(1), 5));
        assert!(!index.contains(&key(1), 4));
        assert!(!index.contains(&key(1), 6));
    }

    #[test]
    fn journal_compacts_atomically_preserving_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        index.mark_durable_batch([(key(0), 0, 100)]).unwrap();
        let batches = (100..2_000).map(|offset| (key(0), offset, offset + 1));
        index.mark_durable_batch(batches).unwrap();
        index.mark_durable_batch([(key(1), 7, 9)]).unwrap();
        assert!(!dir.path().join(format!("{FILE_NAME}.tmp")).exists());
        drop(index);

        let reopened = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        assert!(reopened.contains(&key(0), 0));
        assert!(reopened.contains(&key(0), 1_999));
        assert!(!reopened.contains(&key(0), 2_000));
        assert!(reopened.contains(&key(1), 8));
    }

    #[test]
    fn interleaved_schemas_merge_into_bounded_ranges_across_compaction_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut index = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        // Чередование «схем 1 и 2» в одной партиции: чётные и нечётные offsets идут отдельными батчами.
        for offset in (0..4_000).step_by(2) {
            index
                .mark_durable_batch([(key(0), offset, offset + 1)])
                .unwrap();
            index
                .mark_durable_batch([(key(0), offset + 1, offset + 2)])
                .unwrap();
        }
        // Дополнительные партиции создают достаточный объём журнала для атомарной компактификации.
        for partition in 1..24 {
            for offset in 0..600 {
                index
                    .mark_durable_batch([(key(partition), offset, offset + 1)])
                    .unwrap();
            }
        }
        assert_eq!(index.ranges.len(), 24);
        assert!(index.ranges.values().all(|ranges| ranges.len() == 1));
        // Без компактификации 22 400 единичных обновлений заняли бы > 1 МиБ.
        assert!(index.file_bytes < 2 * COMPACT_THRESHOLD_BYTES);
        index.compact().unwrap();
        assert!(
            index.file_bytes < 4 << 10,
            "после компактификации журнал должен хранить по одному диапазону на ключ: {} байт",
            index.file_bytes
        );
        drop(index);

        let reopened = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        assert_eq!(reopened.ranges.len(), 24);
        for partition in 0..24 {
            let expected_end = if partition == 0 { 4_000 } else { 600 };
            assert_eq!(reopened.ranges[&key(partition)], vec![(0, expected_end)]);
            for offset in [0, 1, 599, 2_999, 3_999] {
                if offset < expected_end {
                    assert!(reopened.contains(&key(partition), offset));
                } else {
                    assert!(!reopened.contains(&key(partition), offset));
                }
            }
        }
    }
}
