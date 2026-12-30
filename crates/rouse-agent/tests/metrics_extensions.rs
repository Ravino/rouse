//! Расширенные проверки метрик Rouse Agent: golden-совместимость 17 исходных семейств,
//! durable DLQ/fdatasync WAL, P2P offload и отсутствие дублей/высококардинальных labels.

#![cfg(feature = "clickhouse")]

use std::collections::HashSet;
use std::time::Duration;

use bytes::Bytes;
use rouse_agent::telemetry::{ChErrorClass, Telemetry};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{
    Checkpoint, DlqReason, Durability, NewOutboxEntry, Outbox, WalConfig, WalOutbox,
};

/// Проверяет, что в Prometheus text output нет повторяющихся `{metric, label-set}` и EOF — `\n`.
fn assert_unique_samples(text: &str) {
    assert!(
        text.ends_with('\n'),
        "вывод должен заканчиваться переводом строки"
    );
    let mut seen = HashSet::new();
    for line in text.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let sample = line.split_whitespace().next().expect("sample name");
        assert!(
            seen.insert(sample.to_owned()),
            "повторяющийся sample {sample} в:\n{text}"
        );
    }
    for forbidden in [
        "agent_id=",
        "batch_id=",
        "query_id=",
        "bundle_hash=",
        "topic=",
        "partition=",
        "peer_id=",
        "broker_id=",
        "origin=",
        "generation=",
    ] {
        assert!(!text.contains(forbidden), "запрещённый label {forbidden}");
    }
}

fn assert_russian_help(text: &str, metric: &str) {
    let prefix = format!("# HELP {metric} ");
    let help = text
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("нет HELP для {metric}"));
    assert!(
        help.chars()
            .any(|ch| ('\u{0400}'..='\u{04FF}').contains(&ch)),
        "HELP {metric} должен быть на русском: {help}"
    );
}

#[test]
fn golden_agent_families_preserve_names_types_and_values() {
    let telemetry = Telemetry::new();
    telemetry.inc_ingress_accepted();
    telemetry.inc_ingress_deduplicated();
    telemetry.inc_ingress_rejected();
    telemetry.inc_ingress_backpressure();
    telemetry.observe_ingress_ack(Duration::from_millis(2));
    telemetry.inc_delivery_delivered();
    telemetry.inc_delivery_decode_error();
    telemetry.inc_delivery_dlq();
    telemetry.inc_delivery_retry();
    telemetry.inc_delivery_outbox_error();
    telemetry.inc_delivery_ch_error(ChErrorClass::Permanent);
    telemetry.inc_delivery_ch_error(ChErrorClass::Transient);
    telemetry.inc_delivery_ch_error(ChErrorClass::Backpressure);
    telemetry.observe_delivery_attempt(Duration::from_millis(12));
    telemetry.update_wal_checkpoint(
        &Checkpoint {
            last_sequence: 9,
            contiguous_sequence: 4,
            pending_count: 5,
            dlq_count: 3,
            pending_bytes: 8192,
            oldest_unacked_unix_ms: Some(1_800_000_000_000),
        },
        1_800_000_004_500,
    );
    telemetry.set_config_active_generation(11);
    telemetry.inc_config_activation_error();

    let text = telemetry.render_prometheus();
    for (name, kind) in [
        ("rouse_ingress_accepted_total", "counter"),
        ("rouse_ingress_deduplicated_total", "counter"),
        ("rouse_ingress_rejected_total", "counter"),
        ("rouse_ingress_backpressure_total", "counter"),
        ("rouse_ingress_ack_duration_seconds", "histogram"),
        ("rouse_delivery_delivered_total", "counter"),
        ("rouse_delivery_decode_errors_total", "counter"),
        ("rouse_delivery_dlq_total", "counter"),
        ("rouse_delivery_retries_total", "counter"),
        ("rouse_delivery_outbox_errors_total", "counter"),
        ("rouse_delivery_ch_errors_total", "counter"),
        ("rouse_delivery_attempt_duration_seconds", "histogram"),
        ("rouse_wal_pending_batches", "gauge"),
        ("rouse_wal_pending_bytes", "gauge"),
        ("rouse_wal_oldest_unacked_age_seconds", "gauge"),
        ("rouse_config_active_generation", "gauge"),
        ("rouse_config_activation_errors_total", "counter"),
    ] {
        assert!(
            text.contains(&format!("# TYPE {name} {kind}\n")),
            "изменился тип или имя {name} ({kind}):\n{text}"
        );
    }
    for expected in [
        "rouse_ingress_accepted_total 1",
        "rouse_ingress_deduplicated_total 1",
        "rouse_ingress_rejected_total 1",
        "rouse_ingress_backpressure_total 1",
        "rouse_delivery_delivered_total 1",
        "rouse_delivery_decode_errors_total 1",
        "rouse_delivery_dlq_total 1",
        "rouse_delivery_retries_total 1",
        "rouse_delivery_outbox_errors_total 1",
        "rouse_delivery_ch_errors_total{class=\"permanent\"} 1",
        "rouse_delivery_ch_errors_total{class=\"transient\"} 1",
        "rouse_delivery_ch_errors_total{class=\"backpressure\"} 1",
        "rouse_wal_pending_batches 5",
        "rouse_wal_pending_bytes 8192",
        "rouse_wal_oldest_unacked_age_seconds 4.5",
        "rouse_wal_dlq_batches 3",
        "rouse_config_active_generation 11",
        "rouse_config_activation_errors_total 1",
        "rouse_p2p_cache_hits_total 0",
        "rouse_p2p_cache_misses_total{reason=\"no_peers\"} 0",
        "rouse_p2p_cache_misses_total{reason=\"timeout\"} 0",
        "rouse_p2p_cache_misses_total{reason=\"transport\"} 0",
        "rouse_p2p_cache_misses_total{reason=\"integrity\"} 0",
        "rouse_p2p_cache_misses_total{reason=\"limit\"} 0",
        "rouse_p2p_fetch_bytes_total{source=\"peer\"} 0",
        "rouse_p2p_fetch_bytes_total{source=\"origin\"} 0",
        "rouse_p2p_origin_fetch_errors_total 0",
    ] {
        assert!(text.contains(expected), "нет {expected:?} в:\n{text}");
    }
    assert_eq!(
        text.matches("# TYPE rouse_delivery_ch_errors_total")
            .count(),
        1
    );
    assert_russian_help(&text, "rouse_wal_dlq_batches");
    assert_russian_help(&text, "rouse_p2p_cache_hits_total");
    assert_russian_help(&text, "rouse_p2p_cache_misses_total");
    assert_russian_help(&text, "rouse_p2p_fetch_bytes_total");
    assert_russian_help(&text, "rouse_p2p_origin_fetch_errors_total");
    assert_unique_samples(&text);
}

fn wal_entry() -> NewOutboxEntry {
    let batch_id = BatchId::new();
    NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::compute(b"bundle"),
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::RawBytes,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 4,
            created_at_unix_ms: 1_800_000_000_000,
            pinned_route: None,
        },
        payload: Bytes::from_static(b"data"),
        durability: Durability::GroupSync,
        table_quota: rouse_store::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    }
}

#[tokio::test]
async fn wal_dlq_gauge_and_fdatasync_histogram_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let config = WalConfig::new(dir.path(), 64 << 20);
    let wal = WalOutbox::open(config.clone()).await.unwrap();
    let telemetry = Telemetry::new();
    telemetry.register_collector(wal.metrics());

    let first = wal.append(wal_entry()).await.unwrap();
    let second = wal.append(wal_entry()).await.unwrap();
    wal.mark_delivered(first.batch_id).await.unwrap();
    wal.mark_dlq(
        second.batch_id,
        DlqReason::clickhouse_permanent(Some(404), Some(60), "no table".into()),
    )
    .await
    .unwrap();
    let checkpoint = wal.checkpoint().await.unwrap();
    assert_eq!(checkpoint.dlq_count, 1);
    telemetry.update_wal_checkpoint(&checkpoint, 1_800_000_004_500);

    let text = telemetry.render_prometheus();
    assert!(text.contains("rouse_wal_dlq_batches 1\n"), "{text}");
    assert_russian_help(&text, "rouse_wal_fdatasync_duration_seconds");
    for file in ["segment", "dedup", "dlq"] {
        assert!(
            text.contains(&format!(
                "rouse_wal_fdatasync_duration_seconds_bucket{{file=\"{file}\",le=\"+Inf\"}} "
            )),
            "нет +Inf для {file}:\n{text}"
        );
        assert!(
            text.contains(&format!(
                "rouse_wal_fdatasync_duration_seconds_bucket{{file=\"{file}\",le=\"0.00005\"}} "
            )),
            "нет первого бакета для {file}:\n{text}"
        );
    }
    assert!(text.contains("rouse_wal_fdatasync_duration_seconds_count{file=\"dlq\"} 1\n"));
    assert_unique_samples(&text);

    wal.shutdown().await.unwrap();
    drop(wal);

    let reopened = WalOutbox::open(config).await.unwrap();
    let restored = reopened.checkpoint().await.unwrap();
    assert_eq!(restored.dlq_count, 1);
    telemetry.update_wal_checkpoint(&restored, 1_800_000_010_000);
    let text = telemetry.render_prometheus();
    assert!(text.contains("rouse_wal_dlq_batches 1\n"), "{text}");
    reopened.shutdown().await.unwrap();
}

#[cfg(feature = "p2p")]
mod p2p_metrics {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rouse_agent::p2p::P2pBundleFetcher;
    use rouse_agent::{BundleFetcher, ConfigError};
    use rouse_p2p::{BundleSource, ChunkSlice, P2pConfig, P2pNode};
    use tokio_util::sync::CancellationToken;

    use super::*;

    struct StaticSource {
        hash: BundleHash,
        bytes: Bytes,
    }

    impl BundleSource for StaticSource {
        async fn read_chunk(
            &self,
            hash: BundleHash,
            offset: u64,
            length: u32,
        ) -> Result<Option<ChunkSlice>, String> {
            if hash != self.hash || offset >= self.bytes.len() as u64 {
                return Ok(None);
            }
            let start = offset as usize;
            let end = (start + length as usize).min(self.bytes.len());
            Ok(Some(ChunkSlice::new(
                self.bytes.slice(start..end),
                offset,
                self.bytes.len() as u64,
            )))
        }
    }

    struct StaticOrigin {
        result: Result<Bytes, ()>,
        calls: AtomicUsize,
    }

    impl BundleFetcher for StaticOrigin {
        async fn fetch(
            &self,
            _expected_hash: BundleHash,
            _max_bytes: u64,
        ) -> Result<Bytes, ConfigError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result
                .clone()
                .map_err(|()| ConfigError::ControlTransport("origin unavailable".into()))
        }
    }

    fn p2p_config(bootstrap: Vec<String>) -> P2pConfig {
        P2pConfig {
            listen: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
            bootstrap_peers: bootstrap,
            distribution_group: "fleet".into(),
            region: "eu-1".into(),
            chunk_bytes: 64 << 10,
            max_inflight_chunks: 8,
            max_inflight_per_peer: 2,
            fetch_timeout: Duration::from_secs(2),
            request_timeout: Duration::from_secs(1),
            ..P2pConfig::default()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn p2p_fetcher_counts_verified_peer_hits_and_single_origin_misses() {
        let bundle = Bytes::from(vec![0x5A; 150 * 1024]);
        let hash = BundleHash::compute(&bundle);
        let cancel = CancellationToken::new();
        let mut seeder = P2pNode::start(
            p2p_config(Vec::new()),
            Arc::new(StaticSource {
                hash,
                bytes: bundle.clone(),
            }),
            cancel.child_token(),
        )
        .unwrap();
        let seeder_addr = seeder.wait_listen_addr().await.unwrap();
        let leecher = P2pNode::start(
            p2p_config(vec![seeder_addr]),
            Arc::new(StaticSource {
                hash: BundleHash::ZERO,
                bytes: Bytes::new(),
            }),
            cancel.child_token(),
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(4), async {
            while seeder.handle.announce(Generation(1), hash).await.is_err() {
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("объявление бандла не опубликовано за 4 секунды");
        tokio::time::sleep(Duration::from_millis(150)).await;

        let origin = Arc::new(StaticOrigin {
            result: Ok(bundle.clone()),
            calls: AtomicUsize::new(0),
        });
        let telemetry = Telemetry::new();
        let fetcher = P2pBundleFetcher::new(
            Arc::clone(&origin),
            leecher.handle.clone(),
            Duration::from_secs(3),
        )
        .unwrap()
        .with_telemetry(telemetry.clone());

        let fetched = fetcher.fetch(hash, 1 << 20).await.unwrap();
        assert_eq!(fetched, bundle);
        assert_eq!(origin.calls.load(Ordering::SeqCst), 0);
        let text = telemetry.render_prometheus();
        assert!(text.contains("rouse_p2p_cache_hits_total 1\n"), "{text}");
        assert!(
            text.contains(&format!(
                "rouse_p2p_fetch_bytes_total{{source=\"peer\"}} {}\n",
                bundle.len()
            )),
            "{text}"
        );
        assert!(
            text.contains("rouse_p2p_fetch_bytes_total{source=\"origin\"} 0\n"),
            "{text}"
        );
        assert!(
            text.contains("rouse_p2p_origin_fetch_errors_total 0\n"),
            "{text}"
        );
        assert!(
            !text.contains(&hash.to_hex()),
            "хеш бандла не должен попадать в метрики"
        );

        // Узел без пиров получает `NoPeers` -> ровно один miss + успешный origin.
        let mut lonely = P2pNode::start(
            p2p_config(Vec::new()),
            Arc::new(StaticSource {
                hash: BundleHash::ZERO,
                bytes: Bytes::new(),
            }),
            cancel.child_token(),
        )
        .unwrap();
        lonely.wait_listen_addr().await.unwrap();
        let miss_fetcher = P2pBundleFetcher::new(
            Arc::clone(&origin),
            lonely.handle.clone(),
            Duration::from_millis(500),
        )
        .unwrap()
        .with_telemetry(telemetry.clone());
        miss_fetcher.fetch(hash, 1 << 20).await.unwrap();
        let text = telemetry.render_prometheus();
        assert!(text.contains("rouse_p2p_cache_hits_total 1\n"), "{text}");
        assert!(
            text.contains("rouse_p2p_cache_misses_total{reason=\"no_peers\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains(&format!(
                "rouse_p2p_fetch_bytes_total{{source=\"origin\"}} {}\n",
                bundle.len()
            )),
            "{text}"
        );
        assert_unique_samples(&text);

        // Ошибка origin после miss увеличивает `origin_fetch_errors`, но не байты.
        let failing_origin = Arc::new(StaticOrigin {
            result: Err(()),
            calls: AtomicUsize::new(0),
        });
        let fail_fetcher = P2pBundleFetcher::new(
            Arc::clone(&failing_origin),
            lonely.handle.clone(),
            Duration::from_millis(500),
        )
        .unwrap()
        .with_telemetry(telemetry.clone());
        assert!(fail_fetcher.fetch(hash, 1 << 20).await.is_err());
        assert_eq!(failing_origin.calls.load(Ordering::SeqCst), 1);
        let text = telemetry.render_prometheus();
        assert!(
            text.contains("rouse_p2p_cache_misses_total{reason=\"no_peers\"} 2\n"),
            "{text}"
        );
        assert!(
            text.contains("rouse_p2p_origin_fetch_errors_total 1\n"),
            "{text}"
        );
        assert!(
            text.contains(&format!(
                "rouse_p2p_fetch_bytes_total{{source=\"origin\"}} {}\n",
                bundle.len()
            )),
            "{text}"
        );
        assert_unique_samples(&text);

        cancel.cancel();
        leecher.task.await.unwrap().unwrap();
        lonely.task.await.unwrap().unwrap();
        seeder.task.await.unwrap().unwrap();
    }
}
