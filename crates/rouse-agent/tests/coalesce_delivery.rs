//! Интеграционные тесты post-WAL coalescer'а (`DeliveryLoop` + `Outbox` + публичный `Egress`):
//! склейка 1-строчных пушей, перестановка колонок, изоляция подмножеств/шардов, дедуп-токен,
//! per-entry fallback на `Permanent`, фикс `Native` с `row_count == 0` и shutdown-флаш.

#![cfg(feature = "clickhouse")]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{ArrayRef, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::{BatchingConfig, Egress, EgressBatch, EgressError};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, DeliveryAck, Generation, PayloadFormat,
    RouteTarget, SchemaId,
};
use rouse_store::{
    Durability, InMemoryOutbox, NewOutboxEntry, Outbox, TableQuota, WalConfig, WalOutbox,
};
use tokio_util::sync::CancellationToken;

fn field(name: &str, ty: DataType, ch: &str) -> Field {
    Field::new(name, ty, false).with_metadata(
        [(CH_TYPE_METADATA_KEY.to_owned(), ch.to_owned())]
            .into_iter()
            .collect(),
    )
}

/// Arrow IPC кадр с колонками `A UInt64` и/или `C String`; `a_first` задаёт исходный порядок колонок.
fn ac_ipc(pairs: &[(u64, &str)], a_first: bool) -> Bytes {
    let col_a: ArrayRef = Arc::new(UInt64Array::from(
        pairs.iter().map(|(a, _)| *a).collect::<Vec<_>>(),
    ));
    let col_c: ArrayRef = Arc::new(StringArray::from(
        pairs.iter().map(|(_, c)| *c).collect::<Vec<&str>>(),
    ));
    let fa = field("A", DataType::UInt64, "UInt64");
    let fc = field("C", DataType::Utf8, "String");
    let (fields, cols): (Vec<Field>, Vec<ArrayRef>) = if a_first {
        (vec![fa, fc], vec![col_a, col_c])
    } else {
        (vec![fc, fa], vec![col_c, col_a])
    };
    let batch = arrow_array::RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

fn a_only_ipc(vals: &[u64]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![field("A", DataType::UInt64, "UInt64")]));
    let batch =
        arrow_array::RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vals.to_vec()))])
            .unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

async fn append_arrow(
    outbox: &InMemoryOutbox,
    payload: Bytes,
    target: RouteTarget,
    stream: &str,
) -> BatchId {
    let id = BatchId::new();
    outbox
        .append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: stream.to_owned(),
                target,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: payload.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload,
            durability: Durability::Relaxed,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();
    id
}

async fn append_raw(
    outbox: &InMemoryOutbox,
    format: PayloadFormat,
    row_count: u64,
    payload: Bytes,
) -> BatchId {
    let id = BatchId::new();
    outbox
        .append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.t".to_owned(),
                target: RouteTarget::DefaultPool,
                format,
                compression: Compression::None,
                row_count,
                uncompressed_bytes: payload.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload,
            durability: Durability::Relaxed,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();
    id
}

struct NativeDecoded {
    names: Vec<String>,
    rows: Vec<BTreeMap<String, String>>,
}

fn read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut out = 0u64;
    let mut shift = 0u32;
    loop {
        let b = *buf.get(*pos)?;
        *pos += 1;
        if shift >= 63 && b > 1 {
            return None;
        }
        out |= u64::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return Some(out);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

fn read_ch_str(buf: &[u8], pos: &mut usize) -> Option<String> {
    let len = usize::try_from(read_varint(buf, pos)?).ok()?;
    let slice = buf.get(*pos..pos.checked_add(len)?)?;
    *pos += len;
    String::from_utf8(slice.to_vec()).ok()
}

fn decode_native(buf: &[u8]) -> Option<NativeDecoded> {
    let mut pos = 0usize;
    let ncols = usize::try_from(read_varint(buf, &mut pos)?).ok()?;
    let nrows = usize::try_from(read_varint(buf, &mut pos)?).ok()?;
    let mut names = Vec::with_capacity(ncols);
    let mut rows = vec![BTreeMap::new(); nrows];
    for _ in 0..ncols {
        let name = read_ch_str(buf, &mut pos)?;
        let ty = read_ch_str(buf, &mut pos)?;
        names.push(name.clone());
        for row in &mut rows {
            let value = match ty.as_str() {
                "UInt64" => {
                    let b: [u8; 8] = buf.get(pos..pos + 8)?.try_into().ok()?;
                    pos += 8;
                    u64::from_le_bytes(b).to_string()
                }
                "Int64" => {
                    let b: [u8; 8] = buf.get(pos..pos + 8)?.try_into().ok()?;
                    pos += 8;
                    i64::from_le_bytes(b).to_string()
                }
                "String" => read_ch_str(buf, &mut pos)?,
                _ => return None,
            };
            row.insert(name.clone(), value);
        }
    }
    if pos != buf.len() {
        return None;
    }
    Some(NativeDecoded { names, rows })
}

#[derive(Clone)]
struct AttemptRecord {
    batch_id: BatchId,
    dedup_token: String,
    attempt: u32,
    target: RouteTarget,
    stream: String,
    columns: Option<Vec<String>>,
    row_count: u64,
    rows: Vec<BTreeMap<String, String>>,
    raw: Bytes,
}

#[derive(Default)]
struct MockInner {
    attempts: Vec<AttemptRecord>,
    successes: Vec<AttemptRecord>,
    transient_budget: usize,
    poison_a: Option<String>,
    errors: Vec<String>,
}

#[derive(Default)]
struct RecordingEgress {
    inner: Mutex<MockInner>,
}

impl Egress for RecordingEgress {
    async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        let mut inner = self.inner.lock().unwrap();
        let columns_opt: Option<Vec<String>> =
            batch.columns.as_ref().map(|c| c.iter().cloned().collect());
        let mut rows = Vec::new();
        if let Some(cols) = &columns_opt {
            if batch.metadata.format != PayloadFormat::Native {
                inner.errors.push("mock ожидал Native payload".into());
            } else if let Some(decoded) = decode_native(&batch.payload) {
                if &decoded.names != cols {
                    inner.errors.push(format!(
                        "порядок колонок в теле {:?} != список INSERT {:?}",
                        decoded.names, cols
                    ));
                } else {
                    rows = decoded.rows;
                }
            } else {
                eprintln!(
                    "DBG hex={}",
                    batch
                        .payload
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>()
                );
                inner
                    .errors
                    .push("не удалось разобрать Native payload".into());
            }
        }
        let rec = AttemptRecord {
            batch_id: batch.metadata.batch_id,
            dedup_token: batch.dedup_token.clone(),
            attempt: batch.attempt,
            target: batch.metadata.target,
            stream: batch.metadata.stream.clone(),
            columns: columns_opt,
            row_count: batch.metadata.row_count,
            rows,
            raw: batch.payload.clone(),
        };
        inner.attempts.push(rec.clone());

        if !inner.errors.is_empty() {
            return Err(EgressError::Permanent {
                http_status: Some(400),
                code: Some(20),
                message: "mock generic permanent error".into(),
            });
        }
        if inner.transient_budget > 0 {
            inner.transient_budget -= 1;
            return Err(EgressError::Transient("injected transient".into()));
        }
        if let Some(poison) = &inner.poison_a
            && rec.rows.iter().any(|r| r.get("A") == Some(poison))
        {
            return Err(EgressError::Permanent {
                http_status: Some(400),
                // Код 20 — generic Permanent вне флагов 16/60 (флаги 16/60 проверяются отдельно).
                code: Some(20),
                message: "generic permanent poison fixture".into(),
            });
        }
        inner.successes.push(rec);
        Ok(DeliveryAck::delivered(
            batch.metadata.batch_id,
            batch.metadata.row_count,
        ))
    }
}

fn batching_cfg(max_wait_ms: u64) -> BatchingConfig {
    BatchingConfig {
        enabled: true,
        max_rows: 100_000,
        max_bytes: 64 << 20,
        max_wait_ms,
        max_buffered_bytes: 256 << 20,
        max_open_groups: 128,
        drop_missing_table: true,
        drop_missing_column: true,
    }
}

fn delivery_cfg(max_concurrency: usize) -> DeliveryConfig {
    DeliveryConfig {
        max_concurrency,
        output_format: PayloadFormat::Native,
        compression: Compression::None,
        idle_poll_interval: Duration::from_millis(2),
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(50),
        shutdown_timeout: Duration::from_secs(5),
        ..Default::default()
    }
}

async fn wait_delivered(stats: &rouse_agent::DeliveryStats, target: u64) {
    for _ in 0..2500 {
        if stats.delivered() >= target {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn coalesces_1000_small_and_large_pushes_into_few_inserts() {
    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    for i in 0..1000u64 {
        let ipc = ac_ipc(&[(i, &format!("val{i}"))], i % 2 == 0);
        append_arrow(&outbox, ipc, RouteTarget::DefaultPool, "db.t").await;
    }
    let egress = Arc::new(RecordingEgress::default());
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress.clone(),
        delivery_cfg(4),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(40));
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    wait_delivered(&stats, 1000).await;
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(stats.delivered(), 1000);
    assert_eq!(stats.dlq(), 0);
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    let inner = egress.inner.lock().unwrap();
    assert!(inner.errors.is_empty(), "{:?}", inner.errors);
    assert!(
        inner.successes.len() < 50,
        "1000 мелких пушей должны склеиться в малое число INSERT, получено {}",
        inner.successes.len()
    );
    let mut total_rows = 0usize;
    for call in &inner.successes {
        assert_eq!(call.row_count, call.rows.len() as u64);
        total_rows += call.rows.len();
        for row in &call.rows {
            let a = row["A"].as_str();
            let expected_c = format!("val{a}");
            assert_eq!(
                row["C"], expected_c,
                "значения A и C перепутались при склейке"
            );
        }
    }
    assert_eq!(total_rows, 1000);
}

#[tokio::test]
async fn permutations_merge_with_sorted_columns_and_aligned_values() {
    let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
    let id1 = append_arrow(
        &outbox,
        ac_ipc(&[(10, "val10"), (11, "val11")], true),
        RouteTarget::DefaultPool,
        "db.t",
    )
    .await;
    let id2 = append_arrow(
        &outbox,
        ac_ipc(&[(20, "val20"), (21, "val21")], false),
        RouteTarget::DefaultPool,
        "db.t",
    )
    .await;
    let egress = Arc::new(RecordingEgress::default());
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress.clone(),
        delivery_cfg(1),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(40));
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    wait_delivered(&stats, 2).await;
    cancel.cancel();
    handle.await.unwrap();

    let inner = egress.inner.lock().unwrap();
    assert!(inner.errors.is_empty());
    assert_eq!(
        inner.successes.len(),
        1,
        "перестановки должны попасть в один INSERT"
    );
    let call = &inner.successes[0];
    assert_eq!(call.columns, Some(vec!["A".to_owned(), "C".to_owned()]));
    assert_eq!(call.rows.len(), 4);
    assert_ne!(call.batch_id, id1);
    assert_ne!(call.batch_id, id2);
    assert_eq!(call.dedup_token, call.batch_id.dedup_token());
}

#[tokio::test]
async fn subsets_and_shard_targets_never_merge() {
    let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
    append_arrow(
        &outbox,
        a_only_ipc(&[1, 2]),
        RouteTarget::DefaultPool,
        "db.t",
    )
    .await;
    append_arrow(
        &outbox,
        ac_ipc(&[(3, "val3"), (4, "val4")], true),
        RouteTarget::DefaultPool,
        "db.t",
    )
    .await;
    let egress = Arc::new(RecordingEgress::default());
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress.clone(),
        delivery_cfg(2),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(30));
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    wait_delivered(&stats, 2).await;
    cancel.cancel();
    handle.await.unwrap();

    {
        let inner = egress.inner.lock().unwrap();
        assert!(inner.errors.is_empty(), "{:?}", inner.errors);
        assert_eq!(
            inner.successes.len(),
            2,
            "подмножества (A) и (A,C) не склеиваются"
        );
        assert!(
            inner
                .successes
                .iter()
                .any(|c| c.columns == Some(vec!["A".to_owned()]))
        );
        assert!(
            inner
                .successes
                .iter()
                .any(|c| c.columns == Some(vec!["A".to_owned(), "C".to_owned()]))
        );
    }

    // Изоляция @1 / @2 / DefaultPool (и базового имени без суффикса) в одной таблице.
    let outbox2 = Arc::new(InMemoryOutbox::new(1 << 20));
    for base in 0..4u64 {
        let (stream, target) = match base {
            0 => ("db.t", RouteTarget::Shard(1)),
            1 => ("db.t", RouteTarget::Shard(2)),
            2 => ("db.t", RouteTarget::DefaultPool),
            _ => ("db.t@1", RouteTarget::DefaultPool),
        };
        for k in 0..3u64 {
            let v = (base + 1) * 100 + k;
            let s = format!("val{v}");
            let ipc = ac_ipc(&[(v, &s)], true);
            append_arrow(&outbox2, ipc, target, stream).await;
        }
    }
    let egress2 = Arc::new(RecordingEgress::default());
    let cancel2 = CancellationToken::new();
    let loop2 = DeliveryLoop::new(
        outbox2.clone(),
        egress2.clone(),
        delivery_cfg(2),
        cancel2.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(40));
    let stats2 = loop2.stats();
    let handle2 = tokio::spawn(loop2.run());
    wait_delivered(&stats2, 12).await;
    cancel2.cancel();
    handle2.await.unwrap();

    assert_eq!(stats2.delivered(), 12);
    let inner2 = egress2.inner.lock().unwrap();
    assert!(inner2.errors.is_empty(), "{:?}", inner2.errors);
    assert_eq!(
        inner2.successes.len(),
        4,
        "каждая цель склеивается только в свою группу"
    );
    for call in &inner2.successes {
        assert_eq!(call.rows.len(), 3);
        let first_band = call.rows[0]["A"].parse::<u64>().unwrap() / 100;
        for row in &call.rows {
            let a: u64 = row["A"].parse().unwrap();
            assert_eq!(a / 100, first_band, "в INSERT попали строки разных шардов");
        }
        match first_band {
            1 => {
                assert_eq!(call.target, RouteTarget::Shard(1));
                assert_eq!(call.stream, "db.t");
            }
            2 => {
                assert_eq!(call.target, RouteTarget::Shard(2));
                assert_eq!(call.stream, "db.t");
            }
            4 => {
                assert_eq!(call.target, RouteTarget::DefaultPool);
                assert_eq!(call.stream, "db.t@1");
            }
            _ => {
                assert_eq!(call.target, RouteTarget::DefaultPool);
                assert_eq!(call.stream, "db.t");
            }
        }
    }
}

#[tokio::test]
async fn merged_dedup_token_stable_across_retries() {
    let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
    for i in 0..5u64 {
        let ipc = ac_ipc(&[(i, "ok")], true);
        append_arrow(&outbox, ipc, RouteTarget::DefaultPool, "db.t").await;
    }
    let egress = Arc::new(RecordingEgress::default());
    egress.inner.lock().unwrap().transient_budget = 2;
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress.clone(),
        delivery_cfg(1),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(30));
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    wait_delivered(&stats, 5).await;
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(stats.delivered(), 5);
    assert_eq!(stats.retries(), 2);
    let inner = egress.inner.lock().unwrap();
    assert!(inner.errors.is_empty());
    assert_eq!(inner.successes.len(), 1);
    let merged_attempts: Vec<_> = inner
        .attempts
        .iter()
        .filter(|a| a.batch_id == inner.successes[0].batch_id)
        .collect();
    assert_eq!(
        merged_attempts.len(),
        3,
        "2 неудачные попытки + 1 успех той же merged задачи"
    );
    let token = &merged_attempts[0].dedup_token;
    for att in &merged_attempts {
        assert_eq!(&att.dedup_token, token);
        // Отложенный ретрай идёт через перечитывание Outbox новой задачей с attempt = 0,
        // при этом тот же merged состав и токен сохраняются.
        assert_eq!(att.attempt, 0);
    }
}

#[tokio::test]
async fn permanent_merged_failure_falls_back_and_dlqs_only_poison() {
    let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
    let mut good_ids = Vec::new();
    let mut poison_id = BatchId::new();
    for i in 1..=8u64 {
        let a = if i == 5 { 6666 } else { i * 10 };
        let id = append_arrow(
            &outbox,
            ac_ipc(&[(a, "row")], true),
            RouteTarget::DefaultPool,
            "db.t",
        )
        .await;
        if a == 6666 {
            poison_id = id;
        } else {
            good_ids.push(id);
        }
    }
    let egress = Arc::new(RecordingEgress::default());
    egress.inner.lock().unwrap().poison_a = Some("6666".to_owned());
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress.clone(),
        delivery_cfg(2),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(30));
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    for _ in 0..2500 {
        if stats.delivered() == 7 && stats.dlq() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(
        stats.delivered(),
        7,
        "здоровые кадры обязаны дойти через fallback"
    );
    assert_eq!(stats.dlq(), 1);
    assert_eq!(
        stats.retries(),
        0,
        "Permanent не должен ретраиться в merged задаче"
    );
    let cp = outbox.checkpoint().await.unwrap();
    assert_eq!(cp.pending_count, 0);
    assert_eq!(cp.dlq_count, 1);
    assert_eq!(
        outbox.dlq_entries().unwrap()[0].entry.metadata.batch_id,
        poison_id
    );

    let inner = egress.inner.lock().unwrap();
    assert!(inner.errors.is_empty());
    // Ни один успешный INSERT не содержит poison-строку.
    for ok in &inner.successes {
        assert!(
            ok.rows
                .iter()
                .all(|r| r.get("A") != Some(&"6666".to_owned()))
        );
    }
    // Каждый исходный кадр был отправлен индивидуально в fallback со своим batch_id и исходным токеном.
    for orig_id in good_ids.iter().chain(std::iter::once(&poison_id)) {
        let single_sends: Vec<_> = inner
            .attempts
            .iter()
            .filter(|a| a.batch_id == *orig_id)
            .collect();
        assert_eq!(
            single_sends.len(),
            1,
            "каждый кадр из fallback идёт ровно один раз"
        );
        let att = single_sends[0];
        assert_eq!(att.dedup_token, orig_id.dedup_token());
        assert_eq!(att.columns, Some(vec!["A".to_owned(), "C".to_owned()]));
    }
}

#[tokio::test]
async fn native_passthrough_without_row_count_is_sent_without_coalesce_wait() {
    let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
    // Валидные мультиблочные Native пакеты с разными наборами колонок -> Direct passthrough без склейки.
    let block = |name: &[u8], val: u64| {
        let mut b = vec![1u8, 1u8, name.len() as u8];
        b.extend_from_slice(name);
        b.push(6);
        b.extend_from_slice(b"UInt64");
        b.extend_from_slice(&val.to_le_bytes());
        b
    };
    let make_direct = |i: u64| {
        let mut b = block(b"a", i * 2);
        b.extend_from_slice(&block(b"b", i * 2 + 1));
        Bytes::from(b)
    };
    let bodies = [make_direct(1), make_direct(2), make_direct(3)];
    let mut ids = Vec::new();
    for body in &bodies {
        ids.push(append_raw(&outbox, PayloadFormat::Native, 0, body.clone()).await);
    }
    let egress = Arc::new(RecordingEgress::default());
    let cancel = CancellationToken::new();
    // max_wait_ms огромный: если Native попадёт в буфер склейки, тест не дождётся доставки за 1 с.
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress.clone(),
        delivery_cfg(4),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(60_000));
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    for _ in 0..500 {
        if stats.delivered() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(
        stats.delivered(),
        3,
        "Native с row_count=0 обязан отправиться сразу"
    );
    assert_eq!(stats.dlq(), 0);
    let inner = egress.inner.lock().unwrap();
    assert_eq!(inner.successes.len(), 3);
    for call in &inner.successes {
        assert!(
            call.columns.is_none(),
            "Native passthrough идёт без списка колонок"
        );
        assert!(
            bodies.contains(&call.raw),
            "тело Native passthrough изменилось"
        );
        assert!(ids.contains(&call.batch_id));
        assert_eq!(call.dedup_token, call.batch_id.dedup_token());
    }
}

#[tokio::test]
async fn shutdown_flushes_open_arrow_groups_before_timeout() {
    let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
    for i in 0..4u64 {
        let s = format!("val{i}");
        append_arrow(
            &outbox,
            ac_ipc(&[(i, &s)], true),
            RouteTarget::DefaultPool,
            "db.t",
        )
        .await;
    }
    let egress = Arc::new(RecordingEgress::default());
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress.clone(),
        delivery_cfg(2),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(60_000));
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    // Даём циклу прочитать все 4 кадра в открытую группу (таймер 60 с её ещё не сбрасывает).
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        stats.delivered(),
        0,
        "до cancel группа должна копиться в буфере"
    );
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(4), handle)
        .await
        .expect("shutdown drain должен завершиться в пределах shutdown_timeout")
        .unwrap();
    assert_eq!(
        stats.delivered(),
        4,
        "open_groups дофлашиваются при shutdown"
    );
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
}

#[tokio::test]
async fn wal_outbox_coalesces_replayed_entries() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    for i in 0..40u64 {
        let ipc = ac_ipc(&[(i, "wal")], i % 2 == 0);
        wal.append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.t".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: ipc.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: ipc,
            durability: Durability::Relaxed,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();
    }
    let egress = Arc::new(RecordingEgress::default());
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        egress.clone(),
        delivery_cfg(4),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(40));
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    wait_delivered(&stats, 40).await;
    cancel.cancel();
    handle.await.unwrap();
    assert_eq!(stats.delivered(), 40);
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);
    assert!(egress.inner.lock().unwrap().successes.len() < 10);
    wal.shutdown().await.unwrap();
}
