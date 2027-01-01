//! Fuzz-smoke M14: декодеры Meow, Arrow IPC, JSON Control и UDP-конверт `RU1`
//! не паникуют и не выделяют память сверх лимитов на повреждённых/случайных входах.

#![cfg(feature = "clickhouse")]

use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::{Bytes, BytesMut};
use proptest::prelude::*;
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::{AgentConfig, IngressConfig, UdpIngressConfig};
use rouse_codec::arrow::{decode_arrow_ipc, encode_arrow_ipc};
use rouse_core::{ApplyReport, BatchId, BundleHash, DesiredManifest, Generation, SnapshotStore};
use rouse_proto::meow::MeowFrame;
use rouse_store::{Outbox, WalConfig, WalOutbox};
use tokio_util::sync::CancellationToken;

fn deterministic_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

fn sample_ipc() -> Bytes {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let cols: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from(vec![1u64, 2, 3]))];
    let batch = RecordBatch::try_new(schema, cols).unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    #[test]
    fn decoders_survive_random_and_mutated_payloads(
        seed in 0u64..100_000,
        len in 0usize..2048,
        flip in 0usize..64,
    ) {
        let mut random = deterministic_bytes(seed, len);
        let meow_valid = {
            let mut out = BytesMut::new();
            MeowFrame::Cancel {
                batch_id: BatchId::new(),
                sequence: 1,
                query_id: "q-1".into(),
            }
            .encode(&mut out)
            .unwrap();
            out.to_vec()
        };
        let ipc_valid = sample_ipc();
        let hash = BundleHash::compute(b"m14-fuzz");
        let json_valid = serde_json::to_vec(&DesiredManifest {
            manifest: rouse_core::BundleManifest {
                generation: Generation(1),
                bundle_hash: hash,
                previous_known_good: None,
                target_cohorts: vec!["canary".into()],
                created_at_unix_ms: 1,
            },
            expected_active_hash: BundleHash::ZERO,
        }).unwrap();

        for _ in 0..8 {
            let pos = (flip + seed as usize) % (random.len().max(1));
            if !random.is_empty() {
                random[pos] ^= 0xff;
            }
            let _ = MeowFrame::decode(&random, 1 << 20);
            let _ = decode_arrow_ipc(&random);
            let _ = serde_json::from_slice::<DesiredManifest>(&random);
            let _ = serde_json::from_slice::<ApplyReport>(&random);
        }

        // Подмена префикса длины Meow на u32::MAX отклоняется до аллокации тела.
        let mut forged_meow = u32::MAX.to_le_bytes().to_vec();
        forged_meow.extend_from_slice(&meow_valid);
        assert!(MeowFrame::decode(&forged_meow, 1 << 20).is_err());

        // Подмена длины метаданных Arrow IPC на i32::MAX отклоняется preflight-проверкой.
        let mut forged_ipc = 0xffff_ffffu32.to_le_bytes().to_vec();
        forged_ipc.extend_from_slice(&i32::MAX.to_le_bytes());
        forged_ipc.extend_from_slice(&[0u8; 64]);
        assert!(decode_arrow_ipc(&forged_ipc).is_err());

        for valid in [&meow_valid[..], &ipc_valid[..], &json_valid[..]] {
            for cut in [0, 1, valid.len() / 2, valid.len().saturating_sub(1)] {
                let truncated = &valid[..cut.min(valid.len())];
                let _ = MeowFrame::decode(truncated, 1 << 20);
                let _ = decode_arrow_ipc(truncated);
                let _ = serde_json::from_slice::<DesiredManifest>(truncated);
            }
            let mut bitflip = valid.to_vec();
            let idx = flip % bitflip.len().max(1);
            if !bitflip.is_empty() {
                bitflip[idx] ^= 0x80;
            }
            let _ = MeowFrame::decode(&bitflip, 1 << 20);
            let _ = decode_arrow_ipc(&bitflip);
            let _ = serde_json::from_slice::<DesiredManifest>(&bitflip);
            let _ = serde_json::from_slice::<ApplyReport>(&bitflip);
        }

        // Глубокая вложенность JSON не приводит к переполнению стека.
        let mut nested = vec![b'['; 256];
        nested.extend_from_slice(b"null");
        nested.extend(std::iter::repeat_n(b']', 256));
        assert!(serde_json::from_slice::<DesiredManifest>(&nested).is_err());
    }
}

#[tokio::test]
async fn udp_envelope_fuzz_preserves_ingress_liveness() {
    let udp_socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let udp_addr = udp_socket.local_addr().unwrap();
    drop(udp_socket);
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut initial_schemas = std::collections::BTreeMap::new();
    initial_schemas.insert(
        rouse_core::SchemaId(1),
        rouse_core::SchemaDefinition {
            id: rouse_core::SchemaId(1),
            generation: Generation(1),
            format: rouse_core::SchemaFormat::JsonSchema,
            subject: "db.events-value".to_owned(),
            version: 1,
            definition: r#"{"type":"object"}"#.to_owned(),
            columns: vec![rouse_core::ColumnMapping {
                source_path: "payload".to_owned(),
                ch_column: "payload".to_owned(),
                ch_type: "String".to_owned(),
                nullable: false,
            }],
        },
    );
    let store = Arc::new(SnapshotStore::new(rouse_core::RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(1),
            streams: [(
                "db.events".to_owned(),
                rouse_core::StreamRoute {
                    storage: rouse_core::StorageBackend::Disk,
                    push_schema: None,
                    default_pool: "default".to_owned(),
                    policy: rouse_core::ShardPolicy::Explicit,
                    shards: Default::default(),
                    pools: [(
                        "default".to_owned(),
                        rouse_core::PoolConfig {
                            replicas: vec![rouse_core::ReplicaConfig {
                                endpoint: "http://127.0.0.1:1".to_owned(),
                                weight: 1,
                            }],
                            compression: rouse_core::Compression::None,
                            max_in_flight: 4,
                        },
                    )]
                    .into_iter()
                    .collect(),
                    max_outbox_bytes: None,
                    max_pending_batches: None,
                    schema_validation: true,
                    batching: None,
                    durability: None,
                },
            )]
            .into_iter()
            .collect(),
        },
        schemas: rouse_core::SchemaSnapshot {
            generation: Generation(1),
            schemas: initial_schemas,
        },
        transforms: Vec::new(),
        created_at_unix_ms: 0,
    }));
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    wal.recover().await.unwrap();
    let cancel = CancellationToken::new();
    let servers = IngressServers::start(
        http_listener,
        &AgentConfig {
            clickhouse: Default::default(),
            batching: rouse_agent::BatchingConfig::default(),
            memory_store: rouse_agent::MemoryStoreConfig::default(),
            schema_registries: ::std::collections::BTreeMap::new(),
            generation: 1,
            listen_http: "127.0.0.1:0".parse().unwrap(),
            outbox_dir: dir.path().to_owned(),
            max_outbox_bytes: 16 << 20,
            ingress: IngressConfig {
                udp: Some(UdpIngressConfig {
                    listen: udp_addr,
                    max_datagram_bytes: 512,
                    default_stream: "db.events".into(),
                    udp_ack: true,
                }),
                ..IngressConfig::default()
            },
            routes: Default::default(),
            schemas: Default::default(),
            transforms: Vec::new(),
            control: None,
            kafka_pull: Vec::new(),
            p2p: None,
            otel: None,
            config_source: Default::default(),
        },
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.connect(udp_addr).await.unwrap();
    for i in 0..200u64 {
        let mut bytes = deterministic_bytes(i, (i % 600) as usize);
        if i % 2 == 0 && bytes.len() >= 5 {
            bytes[..3].copy_from_slice(b"RU1");
            let stream_len = u16::MAX;
            bytes[3..5].copy_from_slice(&stream_len.to_le_bytes());
        }
        client.send(&bytes).await.unwrap();
    }
    // Валидный RU1 с флагом ACK (1) обрабатывается после потока мусора.
    let batch_id = BatchId::new();
    let mut valid = Vec::new();
    valid.extend_from_slice(b"RU1");
    valid.extend_from_slice(&(9u16).to_le_bytes());
    valid.extend_from_slice(b"db.events");
    valid.push(1);
    valid.extend_from_slice(batch_id.as_bytes());
    valid.extend_from_slice(b"after-fuzz");
    client.send(&valid).await.unwrap();

    let mut ack_buf = [0u8; 64];
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let n = client.recv(&mut ack_buf).await.unwrap();
            assert_eq!(n, 29);
            if &ack_buf[4..20] == batch_id.as_bytes() {
                assert_eq!(ack_buf[20], 1);
                break;
            }
        }
    })
    .await
    .expect("UDP ingress обязан остаться живым и подтвердить валидный RU1 после fuzz-датаграмм");

    cancel.cancel();
    servers.shutdown().await;
    wal.shutdown().await.unwrap();
}
