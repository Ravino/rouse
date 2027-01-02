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
const LOCK_FILE_NAME: &str = "kafka_dedup.lock";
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
///
/// Несколько `KafkaPullEngine` (по одному на поток) разделяют один каталог WAL и один файл
/// `kafka_dedup.log`. Поэтому все операции с журналом сериализуются эксклюзивным `flock`
/// на соседнем `kafka_dedup.lock`, а перед компактификацией и дозаписью сливаются записи,
/// дописанные другими экземплярами.
pub(crate) struct KafkaOffsetIndex {
    dir: PathBuf,
    file: File,
    sync_writes: bool,
    ranges: HashMap<OffsetKey, Vec<(i64, i64)>>,
    file_bytes: u64,
    /// Позиция в файле, до которой записи уже прочитаны и слиты в `ranges`.
    /// Отличается от позиции записи: другой экземпляр мог дописать диапазоны между нашими
    /// записями, и без чтения этого хвоста компактификация перезаписала бы их старым снимком.
    merged_offset: u64,
    /// Идентификатор `(dev, ino)` открытого файла для распознавания атомарной замены при
    /// компактификации: длина нового файла может быть больше старого `merged_offset`.
    file_id: Option<(u64, u64)>,
}

impl KafkaOffsetIndex {
    /// Открывает журнал в каталоге WAL, отсекает повреждённый хвост и восстанавливает индекс.
    pub fn open(dir: &Path, sync_writes: bool) -> std::io::Result<Self> {
        let _lock = lock_journal(dir)?;
        cleanup_stale_tmp_files(dir)?;
        let file = open_log_file(dir)?;
        let metadata = file.metadata()?;
        let file_bytes = metadata.len();
        let file_id = file_identity(&metadata);
        let mut index = Self {
            dir: dir.to_path_buf(),
            file,
            sync_writes,
            ranges: HashMap::new(),
            file_bytes,
            merged_offset: MAGIC.len() as u64,
            file_id,
        };
        let valid_len = index.scan(MAGIC.len() as u64)?;
        if valid_len < index.file_bytes {
            index.file.set_len(valid_len)?;
            index.file.sync_data()?;
            index.file_bytes = valid_len;
        }
        index.merged_offset = valid_len;
        index.file.seek(SeekFrom::Start(valid_len))?;
        if valid_len > COMPACT_THRESHOLD_BYTES {
            index.compact_locked()?;
        }
        Ok(index)
    }

    /// Возвращает `true`, если запись `(key, offset)` уже сохранена в WAL.
    ///
    /// Читает локальный снимок `ranges`: для актуальности между движками перед проверкой
    /// вызывайте [`Self::refresh`] под общей блокировкой.
    pub fn contains(&self, key: &OffsetKey, offset: i64) -> bool {
        self.ranges
            .get(key)
            .is_some_and(|ranges| is_covered(ranges, offset))
    }

    /// Сливает в индекс записи других движков под эксклюзивной блокировкой журнала.
    pub fn refresh(&mut self) -> std::io::Result<()> {
        let _lock = lock_journal(&self.dir)?;
        self.refresh_locked()
    }

    /// Фиксирует пакет диапазонов как сохранённые в WAL одним `sync_data` журнала.
    pub fn mark_durable_batch(
        &mut self,
        updates: impl IntoIterator<Item = (OffsetKey, i64, i64)>,
    ) -> std::io::Result<()> {
        let _lock = lock_journal(&self.dir)?;
        self.refresh_locked()?;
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
            let len = encoded.len() as u64;
            self.file_bytes += len;
            self.merged_offset += len;
        }
        if self.sync_writes {
            self.file.sync_data()?;
        }
        if self.file_bytes > COMPACT_THRESHOLD_BYTES {
            self.compact_locked()?;
        }
        Ok(())
    }

    /// Забывает диапазоны указанных партиций этого `group_id` (под общей блокировкой, с атомарной
    /// перезаписью журнала).
    ///
    /// Вызывается при `Revoke` партиций: после отзыва и повторного назначения consumer читает
    /// с committed offset на брокере. Если брокер при жёстком рестарте усечал хвост лога и
    /// переиспользовал offsets под НОВЫЕ сообщения, старые диапазоны дедупликации ошибочно
    /// отбрасывали бы эти новые записи как «уже записанные в WAL». Сброс на `Revoke` сохраняет
    /// дедупликацию внутри поколения чтения (и между рестартами без отзыва), устраняя пропуск.
    pub fn forget_partitions(&mut self, keys: &[OffsetKey]) -> std::io::Result<()> {
        let _lock = lock_journal(&self.dir)?;
        self.refresh_locked()?;
        let mut removed = false;
        for key in keys {
            if self.ranges.remove(key).is_some() {
                removed = true;
            }
        }
        if removed {
            self.compact_locked()?;
        }
        Ok(())
    }

    /// Переоткрывает актуальный `kafka_dedup.log` и сливает хвост, дописанный другими движками.
    ///
    /// После атомарной компактификации соседним движком прежний FD указывает на отвязанный inode,
    /// поэтому писать в него без переоткрытия означало бы молча потерять запись.
    /// Вызывается под эксклюзивной блокировкой каталога.
    fn refresh_locked(&mut self) -> std::io::Result<()> {
        let file = open_log_file(&self.dir)?;
        let metadata = file.metadata()?;
        let current_len = metadata.len();
        let current_id = file_identity(&metadata);
        // Если соседний движок выполнил компактификацию, новый файл может быть не короче
        // прежнего merged_offset: инкрементальное чтение со старого смещения попало бы в середину
        // чужого кадра, а отсечение «хвоста» уничтожило бы валидный журнал. При замене inode
        // (или неизвестной идентичности на не-Unix) перечитываем журнал с начала.
        let same_file = match (self.file_id, current_id) {
            (Some(prev), Some(curr)) => prev == curr && current_len >= self.merged_offset,
            _ => false,
        };
        if !same_file {
            self.ranges.clear();
            self.merged_offset = MAGIC.len() as u64;
        }
        self.file = file;
        self.file_id = current_id;
        self.file_bytes = current_len;
        if self.merged_offset < current_len {
            let valid_len = self.scan(self.merged_offset)?;
            if valid_len < current_len {
                self.file.set_len(valid_len)?;
                self.file.sync_data()?;
            }
            self.file_bytes = valid_len;
            self.merged_offset = valid_len;
        }
        self.file.seek(SeekFrom::End(0))?;
        Ok(())
    }

    /// Дочитывает и проверяет кадры журнала начиная со смещения `from`.
    fn scan(&mut self, from: u64) -> std::io::Result<u64> {
        self.file.seek(SeekFrom::Start(from))?;
        let mut offset = from;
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
    #[cfg(test)]
    fn compact(&mut self) -> std::io::Result<()> {
        let _lock = lock_journal(&self.dir)?;
        self.refresh_locked()?;
        self.compact_locked()
    }

    /// Компактификация под уже удерживаемой блокировкой каталога.
    fn compact_locked(&mut self) -> std::io::Result<()> {
        // Уникальный суффикс PID защищает от гонки за общий .tmp даже с некооперативным процессом.
        let tmp_path = self
            .dir
            .join(format!("{FILE_NAME}.{}.tmp", std::process::id()));
        let write_result = (|| -> std::io::Result<()> {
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
            Ok(())
        })();
        if let Err(err) = write_result {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(err);
        }
        let final_path = self.dir.join(FILE_NAME);
        if let Err(err) = std::fs::rename(&tmp_path, &final_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(err);
        }
        File::open(&self.dir)?.sync_all()?;
        // create(true) страхует от внешней ротации/удаления файла между rename и reopen.
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&final_path)?;
        let len = file.metadata()?.len();
        if len < MAGIC.len() as u64 {
            file.set_len(0)?;
            file.write_all(MAGIC)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::End(0))?;
        self.file_bytes = file.metadata()?.len();
        self.merged_offset = self.file_bytes;
        self.file_id = file_identity(&file.metadata()?);
        self.file = file;
        Ok(())
    }
}

/// Идентификатор файла для отличия дозаписи от атомарной замены при компактификации.
#[cfg(unix)]
fn file_identity(metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((metadata.dev(), metadata.ino()))
}

/// На платформах без `(dev, ino)` возвращаем `None`: refresh перечитывает журнал целиком.
#[cfg(not(unix))]
fn file_identity(_metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    None
}

/// Удаляет временные файлы компактификации, оставшиеся после аварийного завершения процесса.
/// Вызывается при `open` под эксклюзивной блокировкой каталога.
fn cleanup_stale_tmp_files(dir: &Path) -> std::io::Result<()> {
    let prefix = format!("{FILE_NAME}.");
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with(&prefix) && name.ends_with(".tmp") {
            match std::fs::remove_file(entry.path()) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
    }
    Ok(())
}

/// Захватывает эксклюзивную блокировку журнала; снимается при закрытии FD (включая панику и kill).
fn lock_journal(dir: &Path) -> std::io::Result<File> {
    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(dir.join(LOCK_FILE_NAME))?;
    rustix::fs::flock(&lock_file, rustix::fs::FlockOperation::LockExclusive)?;
    Ok(lock_file)
}

/// Открывает журнал на чтение/запись без усечения, создавая заголовок при первом создании.
fn open_log_file(dir: &Path) -> std::io::Result<File> {
    let path = dir.join(FILE_NAME);
    let existed = path.exists();
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)?;
    if !existed || file.metadata()?.len() < MAGIC.len() as u64 {
        file.set_len(0)?;
        file.write_all(MAGIC)?;
        file.sync_data()?;
        File::open(dir)?.sync_all()?;
    }
    Ok(file)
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

    fn tmp_files(dir: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        name.starts_with("kafka_dedup.log.") && name.ends_with(".tmp")
                    })
            })
            .collect()
    }

    #[test]
    fn journal_compacts_atomically_preserving_state() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(format!("{FILE_NAME}.999999.tmp")), b"stale").unwrap();
        let mut index = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        assert!(tmp_files(dir.path()).is_empty());
        index.mark_durable_batch([(key(0), 0, 100)]).unwrap();
        let batches = (100..2_000).map(|offset| (key(0), offset, offset + 1));
        index.mark_durable_batch(batches).unwrap();
        index.mark_durable_batch([(key(1), 7, 9)]).unwrap();
        assert!(tmp_files(dir.path()).is_empty());
        drop(index);

        let reopened = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        assert!(reopened.contains(&key(0), 0));
        assert!(reopened.contains(&key(0), 1_999));
        assert!(!reopened.contains(&key(0), 2_000));
        assert!(reopened.contains(&key(1), 8));
    }

    #[test]
    fn refresh_after_neighbor_compaction_with_larger_file_preserves_all_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let mut first = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        let mut second = KafkaOffsetIndex::open(dir.path(), false).unwrap();

        // Второй движок видел журнал с двумя отдельными записями одного ключа.
        first.mark_durable_batch([(key(0), 0, 10)]).unwrap();
        first.mark_durable_batch([(key(0), 10, 20)]).unwrap();
        second.refresh().unwrap();
        let old_merged_offset = second.merged_offset;
        assert_eq!(second.ranges[&key(0)], vec![(0, 20)]);

        // Первый движок дописывает ещё ключи и уплотняет журнал в новый inode: после слияния
        // диапазонов key(0) старое смещение оказывается внутри более длинной записи key(1),
        // а длина нового файла — больше прежнего merged_offset.
        first
            .mark_durable_batch([(key(1), 0, 50), (key(1), 100, 150)])
            .unwrap();
        for partition in 2..6 {
            first.mark_durable_batch([(key(partition), 0, 50)]).unwrap();
        }
        first.compact().unwrap();
        let compacted_len = std::fs::metadata(dir.path().join(FILE_NAME)).unwrap().len();
        assert!(compacted_len > old_merged_offset);
        assert!(!second.contains(&key(3), 25));

        second.refresh().unwrap();
        assert_eq!(
            std::fs::metadata(dir.path().join(FILE_NAME)).unwrap().len(),
            compacted_len,
            "refresh не должен обрезать заменённый журнал с середины кадра"
        );
        for partition in 0..6 {
            let end = if partition == 0 { 20 } else { 50 };
            assert!(second.contains(&key(partition), end - 1));
            assert!(!second.contains(&key(partition), end));
        }
        second.mark_durable_batch([(key(7), 100, 200)]).unwrap();
        drop(first);
        drop(second);

        let reopened = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        for partition in 0..6 {
            let end = if partition == 0 { 20 } else { 50 };
            assert!(reopened.contains(&key(partition), end - 1));
        }
        assert!(reopened.contains(&key(7), 150));
    }

    #[test]
    fn refresh_makes_neighbor_committed_offsets_visible_before_own_write() {
        let dir = tempfile::tempdir().unwrap();
        let mut first = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        let mut second = KafkaOffsetIndex::open(dir.path(), false).unwrap();

        first.mark_durable_batch([(key(0), 10, 20)]).unwrap();
        assert!(!second.contains(&key(0), 15));
        second.refresh().unwrap();
        assert!(second.contains(&key(0), 10));
        assert!(second.contains(&key(0), 19));
        assert!(!second.contains(&key(0), 20));
    }

    #[test]
    fn concurrent_compaction_from_shared_wal_engines_does_not_fail_or_lose_ranges() {
        let dir = tempfile::tempdir().unwrap();
        // Два движка Kafka pull (по одному на поток) разделяют каталог одного WalOutbox
        // и открывают независимые экземпляры индекса над общим kafka_dedup.log.
        let mut first = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        let mut second = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        first.mark_durable_batch([(key(0), 0, 10)]).unwrap();
        second.mark_durable_batch([(key(1), 0, 10)]).unwrap();

        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|s| {
            s.spawn(|| {
                barrier.wait();
                for offset in 10..4_010 {
                    first
                        .mark_durable_batch([(key(0), offset, offset + 1)])
                        .unwrap();
                }
            });
            s.spawn(|| {
                barrier.wait();
                for offset in 10..4_010 {
                    second
                        .mark_durable_batch([(key(1), offset, offset + 1)])
                        .unwrap();
                }
            });
        });

        // Запись после компактификации соседнего движка должна попасть в актуальный файл.
        second.mark_durable_batch([(key(2), 100, 200)]).unwrap();
        drop(first);
        drop(second);

        let reopened = KafkaOffsetIndex::open(dir.path(), false).unwrap();
        assert!(reopened.contains(&key(0), 0));
        assert!(reopened.contains(&key(0), 4_009));
        assert!(!reopened.contains(&key(0), 4_010));
        assert!(reopened.contains(&key(1), 0));
        assert!(reopened.contains(&key(1), 4_009));
        assert!(!reopened.contains(&key(1), 4_010));
        assert!(reopened.contains(&key(2), 150));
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

    #[test]
    fn forget_partitions_clears_only_selected_group_and_refreshes_neighbors() {
        let dir = tempfile::tempdir().unwrap();
        let mut idx1 = KafkaOffsetIndex::open(dir.path(), true).unwrap();
        let other_key = OffsetKey {
            group_id: "cg-other".to_owned(),
            partition: KafkaPartition {
                topic: "events".to_owned(),
                partition: 0,
            },
        };
        idx1.mark_durable_batch([(key(0), 0, 10), (key(1), 0, 10), (other_key.clone(), 0, 10)])
            .unwrap();
        let mut idx2 = KafkaOffsetIndex::open(dir.path(), true).unwrap();
        assert!(idx2.contains(&key(0), 5));

        idx1.forget_partitions(std::slice::from_ref(&key(0)))
            .unwrap();
        assert!(!idx1.contains(&key(0), 5));
        assert!(idx1.contains(&key(1), 5));
        assert!(idx1.contains(&other_key, 5));

        // Соседний handle перечитывает атомарно заменённый файл и продолжает писать в новый inode.
        idx2.refresh().unwrap();
        assert!(!idx2.contains(&key(0), 5));
        assert!(idx2.contains(&key(1), 5));
        idx2.mark_durable_batch([(key(0), 0, 4)]).unwrap();
        idx1.refresh().unwrap();
        assert!(idx1.contains(&key(0), 3));
        assert!(!idx1.contains(&key(0), 4));
    }
}
