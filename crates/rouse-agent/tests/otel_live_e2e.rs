//! Живая приёмка Этапа 4 (WP5): `rouse-agent` и `rouse-edge` как два разных процесса
//! с `sample_ratio = 1.0`, in-process OTLP/gRPC коллектором и mock ClickHouse HTTP.
//!
//! Сценарии:
//! 1. Сквозной trace через процессы Agent и Edge + рестарт Agent с неподтверждённой записью WAL v2.
//! 2. Недоступный OTLP-коллектор не влияет на HTTP 202, доставку в ClickHouse и graceful shutdown.
//! 3. Выключенная секция `[otel]` не добавляет `log_comment` и не экспортирует спаны.

#![cfg(feature = "otel")]
#![forbid(unsafe_code)]

mod common;

use std::time::Duration;

use common::otel_live::{
    CollectedSpan, FAST_EXPORT_TOML, MockClickHouse, OtlpCollector, ProcessGuard, edge_bin,
    http_push, otel_toml, parse_traceparent, sample_arrow_ipc, unhex, write_agent_config,
    write_edge_config,
};
use hyper::StatusCode;

const REMOTE_TRACE_ID: &str = "0123456789abcdef0123456789abcdef";
const REMOTE_TRACEPARENT: &str = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";

fn find_span<'a>(spans: &'a [&CollectedSpan], service: &str, name: &str) -> &'a CollectedSpan {
    spans
        .iter()
        .copied()
        .find(|s| s.service_name == service && s.name == name)
        .unwrap_or_else(|| {
            let seen: Vec<_> = spans
                .iter()
                .map(|s| format!("{}:{}", s.service_name, s.name))
                .collect();
            panic!("спан {service}:{name} не найден среди {seen:?}")
        })
}

/// Проверяет сквозную иерархию реальных процессов Agent -> Edge (HTTP reverse-proxy) -> mock CH
/// для конкретной попытки Agent и возвращает её спан.
fn assert_agent_edge_proxy_chain<'a>(
    spans: &'a [CollectedSpan],
    trace_id_hex: &str,
    attempt_span_id_hex: &str,
) -> &'a CollectedSpan {
    let expected_trace = unhex::<16>(trace_id_hex).unwrap();
    let expected_attempt = unhex::<8>(attempt_span_id_hex).unwrap();
    let trace_spans: Vec<_> = spans
        .iter()
        .filter(|s| s.trace_id == expected_trace)
        .collect();
    assert!(
        !trace_spans.is_empty(),
        "спаны trace {trace_id_hex} отсутствуют"
    );
    assert!(
        trace_spans
            .iter()
            .all(|s| s.end_time_unix_nano >= s.start_time_unix_nano)
    );

    let receive = find_span(&trace_spans, "rouse-agent", "rouse.ingress.receive");
    let wal_append = find_span(&trace_spans, "rouse-agent", "rouse.wal.append");
    let group_sync = spans
        .iter()
        .find(|s| {
            s.service_name == "rouse-agent"
                && s.name == "rouse.wal.group_sync"
                && s.links
                    .iter()
                    .any(|(tid, sid)| *tid == expected_trace && *sid == wal_append.span_id)
        })
        .expect("rouse.wal.group_sync со ссылкой на wal.append");
    let agent_attempt = trace_spans
        .iter()
        .copied()
        .find(|s| {
            s.service_name == "rouse-agent"
                && s.name == "rouse.ch_insert_attempt"
                && s.span_id == expected_attempt
        })
        .expect("попытка Agent с ожидаемым span_id");
    let delivery = trace_spans
        .iter()
        .copied()
        .find(|s| {
            s.service_name == "rouse-agent"
                && s.name == "rouse.delivery"
                && s.span_id == agent_attempt.parent_span_id
        })
        .expect("спан delivery для данной попытки Agent");
    let edge_proxy = trace_spans
        .iter()
        .copied()
        .find(|s| {
            s.service_name == "rouse-edge"
                && s.name == "rouse.edge.http_proxy"
                && s.parent_span_id == expected_attempt
        })
        .expect("спан Edge http_proxy для данной попытки Agent");
    let edge_ch = trace_spans
        .iter()
        .copied()
        .find(|s| {
            s.service_name == "rouse-edge"
                && s.name == "rouse.edge.clickhouse"
                && s.parent_span_id == edge_proxy.span_id
        })
        .expect("спан Edge clickhouse_proxy для данной попытки Agent");

    let (_, remote_parent) = parse_traceparent(REMOTE_TRACEPARENT).unwrap();
    assert_eq!(receive.parent_span_id, remote_parent);
    assert_eq!(receive.kind, 2, "ingress.receive должен быть Server");

    assert_eq!(wal_append.parent_span_id, receive.span_id);
    assert_eq!(delivery.parent_span_id, wal_append.span_id);
    assert_eq!(agent_attempt.parent_span_id, delivery.span_id);
    assert_eq!(agent_attempt.attr("rouse.target"), Some("direct_http"));

    assert_eq!(
        group_sync.parent_span_id, [0u8; 8],
        "group_sync — root-спан"
    );
    assert_ne!(
        group_sync.trace_id, expected_trace,
        "group_sync живёт в отдельном root trace и связывается через links"
    );
    assert!(
        group_sync
            .links
            .iter()
            .any(|(tid, sid)| *tid == expected_trace && *sid == wal_append.span_id),
        "rouse.wal.group_sync должен содержать link на rouse.wal.append"
    );

    assert_eq!(
        edge_proxy.parent_span_id, agent_attempt.span_id,
        "Edge должен продолжать trace от attempt-спана Agent"
    );
    assert_eq!(edge_ch.parent_span_id, edge_proxy.span_id);
    agent_attempt
}

/// Непаникующий предикат: в срезе уже доставлены экспортёром все спаны, которые
/// проверяет `assert_agent_edge_proxy_chain` и последующие проверки `ch.query_id`.
fn agent_edge_proxy_chain_ready(
    spans: &[CollectedSpan],
    trace_id_hex: &str,
    attempt_span_id_hex: &str,
    ch_parent_span_id: [u8; 8],
) -> bool {
    let (Some(expected_trace), Some(expected_attempt)) =
        (unhex::<16>(trace_id_hex), unhex::<8>(attempt_span_id_hex))
    else {
        return false;
    };
    let trace_spans: Vec<_> = spans
        .iter()
        .filter(|s| s.trace_id == expected_trace)
        .collect();
    let find_in_trace = |service: &str, name: &str| {
        trace_spans
            .iter()
            .find(|s| s.service_name == service && s.name == name)
            .copied()
    };
    if find_in_trace("rouse-agent", "rouse.ingress.receive").is_none() {
        return false;
    }
    let Some(wal_append) = find_in_trace("rouse-agent", "rouse.wal.append") else {
        return false;
    };
    let has_group_sync = spans.iter().any(|s| {
        s.service_name == "rouse-agent"
            && s.name == "rouse.wal.group_sync"
            && s.links
                .iter()
                .any(|(tid, sid)| *tid == expected_trace && *sid == wal_append.span_id)
    });
    if !has_group_sync {
        return false;
    }
    let Some(agent_attempt) = trace_spans.iter().copied().find(|s| {
        s.service_name == "rouse-agent"
            && s.name == "rouse.ch_insert_attempt"
            && s.span_id == expected_attempt
    }) else {
        return false;
    };
    let has_delivery = trace_spans.iter().any(|s| {
        s.service_name == "rouse-agent"
            && s.name == "rouse.delivery"
            && s.span_id == agent_attempt.parent_span_id
    });
    if !has_delivery {
        return false;
    }
    let Some(edge_proxy) = trace_spans.iter().find(|s| {
        s.service_name == "rouse-edge"
            && s.name == "rouse.edge.http_proxy"
            && s.parent_span_id == expected_attempt
    }) else {
        return false;
    };
    trace_spans.iter().any(|s| {
        s.service_name == "rouse-edge"
            && s.name == "rouse.edge.clickhouse"
            && s.parent_span_id == edge_proxy.span_id
            && s.span_id == ch_parent_span_id
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_agent_restart_continues_trace_from_wal_v2() {
    let dir = tempfile::tempdir().unwrap();
    let collector = OtlpCollector::start().await;
    let ch = MockClickHouse::start().await;
    // Блокируем подтверждение INSERT, чтобы батч остался неподтверждённым в WAL v2.
    ch.set_fail_503(true);

    let edge_addr = common::reserve_addr();
    let edge_cfg = dir.path().join("edge.toml");
    write_edge_config(
        &edge_cfg,
        edge_addr,
        &ch.url(),
        &otel_toml(&collector.endpoint(), "rouse-edge", FAST_EXPORT_TOML),
    );
    let mut edge = ProcessGuard::spawn(edge_bin(), &edge_cfg, &dir.path().join("edge.log"));
    edge.wait_ready(edge_addr).await;

    let agent_http = common::reserve_addr();
    let wal_dir = dir.path().join("wal");
    std::fs::create_dir_all(&wal_dir).unwrap();
    let agent_cfg = dir.path().join("agent.toml");
    write_agent_config(
        &agent_cfg,
        agent_http,
        &wal_dir,
        &format!("http://{edge_addr}"),
        &otel_toml(&collector.endpoint(), "rouse-agent", FAST_EXPORT_TOML),
    );
    let agent_log = dir.path().join("agent.log");
    let mut agent = ProcessGuard::spawn(env!("CARGO_BIN_EXE_rouse-agent"), &agent_cfg, &agent_log);
    agent.wait_ready(agent_http).await;

    let batch_id = "11111111-2222-4333-8444-555555555555";
    let (status, _, body) = http_push(
        agent_http,
        "/v1/batches",
        &[
            ("x-rouse-table", "db.events"),
            ("x-rouse-batch-id", batch_id),
            ("x-rouse-format", "arrow_ipc"),
            ("traceparent", REMOTE_TRACEPARENT),
        ],
        &sample_arrow_ipc(1),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "{}",
        String::from_utf8_lossy(&body)
    );

    // Ждём экспорта `rouse.wal.append`, `group_sync` и первой попытки записи (503 от mock CH).
    let before_restart = collector
        .wait_until(Duration::from_secs(10), || {
            let spans = collector.spans_for_trace(REMOTE_TRACE_ID);
            let has_chain = spans.iter().any(|s| s.name == "rouse.wal.append")
                && spans.iter().any(|s| s.name == "rouse.ch_insert_attempt");
            let has_link = collector
                .spans()
                .iter()
                .any(|s| s.name == "rouse.wal.group_sync" && !s.links.is_empty());
            (has_chain && has_link && !ch.requests().is_empty()).then_some(spans)
        })
        .await;
    let before_refs: Vec<_> = before_restart.iter().collect();
    let first_attempt = find_span(&before_refs, "rouse-agent", "rouse.ch_insert_attempt");
    let first_attempt_id = first_attempt.span_id;
    let wal_append_id = find_span(&before_refs, "rouse-agent", "rouse.wal.append").span_id;

    let exit1 = agent.sigterm_and_wait().await;
    assert!(exit1.success(), "первый запуск Agent завершился с {exit1}");

    // Восстанавливаем ClickHouse и перезапускаем Agent на том же WAL.
    ch.set_fail_503(false);
    let restart_log = dir.path().join("agent_restart.log");
    let mut agent2 =
        ProcessGuard::spawn(env!("CARGO_BIN_EXE_rouse-agent"), &agent_cfg, &restart_log);
    agent2.wait_ready(agent_http).await;

    // Дожидаемся новой попытки Agent после рестарта (новый span_id) и её запроса в mock CH.
    let post_restart_attempt = collector
        .wait_until(Duration::from_secs(10), || {
            collector
                .spans_for_trace(REMOTE_TRACE_ID)
                .into_iter()
                .find(|s| {
                    s.service_name == "rouse-agent"
                        && s.name == "rouse.ch_insert_attempt"
                        && s.span_id != first_attempt_id
                })
        })
        .await;
    let reqs = ch.wait_for_requests(2).await;
    let expected_prefix = format!(
        "rouse_trace={REMOTE_TRACE_ID};rouse_span={}",
        post_restart_attempt.span_id_hex()
    );
    let delivered = reqs
        .iter()
        .find(|r| {
            r.param("log_comment")
                .as_deref()
                .unwrap_or_default()
                .starts_with(&expected_prefix)
        })
        .expect("после рестарта Agent должен выполнить INSERT с log_comment новой попытки");
    assert!(!delivered.body.is_empty());
    assert!(
        delivered
            .param("query")
            .as_deref()
            .unwrap_or_default()
            .contains("FORMAT Native")
    );

    let (ch_trace, ch_parent) = parse_traceparent(
        delivered
            .traceparent
            .as_deref()
            .expect("Edge передаёт W3C traceparent в ClickHouse"),
    )
    .unwrap();

    // HTTP-запрос в mock CH приходит раньше, чем batch-экспортёр доставляет спаны в коллектор.
    // Ждём появления всех проверяемых спанов цепочки этой попытки, затем строго проверяем их.
    let attempt_hex = post_restart_attempt.span_id_hex();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let all_spans = loop {
        let spans = collector.spans();
        if agent_edge_proxy_chain_ready(&spans, REMOTE_TRACE_ID, &attempt_hex, ch_parent) {
            break spans;
        }
        if tokio::time::Instant::now() >= deadline {
            let mut seen: Vec<String> = spans
                .iter()
                .map(|s| format!("{}:{}", s.service_name, s.name))
                .collect();
            seen.sort();
            seen.dedup();
            panic!(
                "таймаут ожидания цепочки спанов для попытки {attempt_hex}; видны спаны: {seen:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let attempt = assert_agent_edge_proxy_chain(&all_spans, REMOTE_TRACE_ID, &attempt_hex);
    let all_refs: Vec<_> = all_spans.iter().collect();
    // Контекст WAL v2 пережил рестарт: delivery после рестарта ссылается на исходный wal.append.
    let post_restart_delivery = all_refs
        .iter()
        .copied()
        .find(|s| {
            s.service_name == "rouse-agent"
                && s.name == "rouse.delivery"
                && s.span_id == post_restart_attempt.parent_span_id
        })
        .expect("delivery после рестарта");
    assert_eq!(post_restart_delivery.parent_span_id, wal_append_id);
    assert_eq!(attempt.span_id, post_restart_attempt.span_id);
    assert_eq!(
        all_refs
            .iter()
            .filter(|s| s.service_name == "rouse-agent" && s.name == "rouse.wal.append")
            .count(),
        1,
        "запись после рестарта восстанавливается из WAL без повторного ingress"
    );

    assert_eq!(ch_trace, attempt.trace_id);
    let edge_ch = all_refs
        .iter()
        .copied()
        .find(|s| {
            s.service_name == "rouse-edge"
                && s.name == "rouse.edge.clickhouse"
                && s.span_id == ch_parent
        })
        .expect("Edge clickhouse_proxy для доставленного запроса");
    assert_eq!(delivered.query_id.as_deref(), edge_ch.attr("ch.query_id"));

    let exit2 = agent2.sigterm_and_wait().await;
    assert!(exit2.success(), "второй запуск Agent завершился с {exit2}");
    let edge_exit = edge.sigterm_and_wait().await;
    assert!(edge_exit.success(), "Edge завершился с {edge_exit}");
    ch.shutdown().await;
    collector.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_collector_outage_preserves_delivery_and_shutdown() {
    // Поднимаем коллектор на эфемерном порту и сразу останавливаем его.
    let stopped = OtlpCollector::start().await;
    let dead_endpoint = stopped.endpoint();
    stopped.shutdown().await;

    let dir = tempfile::tempdir().unwrap();
    let ch = MockClickHouse::start().await;
    let otel_extra = "max_queue_size = 8\nmax_export_batch_size = 4\nscheduled_delay_ms = 20\nexport_timeout_ms = 150\nshutdown_timeout_ms = 300\n";

    let edge_addr = common::reserve_addr();
    let edge_cfg = dir.path().join("edge.toml");
    write_edge_config(
        &edge_cfg,
        edge_addr,
        &ch.url(),
        &otel_toml(&dead_endpoint, "rouse-edge", otel_extra),
    );
    let mut edge = ProcessGuard::spawn(edge_bin(), &edge_cfg, &dir.path().join("edge.log"));
    edge.wait_ready(edge_addr).await;

    let agent_http = common::reserve_addr();
    let agent_cfg = dir.path().join("agent.toml");
    write_agent_config(
        &agent_cfg,
        agent_http,
        &dir.path().join("wal"),
        &format!("http://{edge_addr}"),
        &otel_toml(&dead_endpoint, "rouse-agent", otel_extra),
    );
    let mut agent = ProcessGuard::spawn(
        env!("CARGO_BIN_EXE_rouse-agent"),
        &agent_cfg,
        &dir.path().join("agent.log"),
    );
    agent.wait_ready(agent_http).await;

    let traceparent = "00-22222222222222222222222222222222-2222222222222222-01";
    let (status, _, _) = http_push(
        agent_http,
        "/v1/batches",
        &[
            ("x-rouse-table", "db.events"),
            ("x-rouse-dedup-key", "collector-down-1"),
            ("x-rouse-format", "arrow_ipc"),
            ("traceparent", traceparent),
        ],
        &sample_arrow_ipc(2),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let reqs = ch.wait_for_requests(1).await;
    assert!(!reqs[0].body.is_empty());
    assert!(
        reqs[0]
            .param("query")
            .as_deref()
            .unwrap_or_default()
            .contains("FORMAT Native")
    );
    assert!(
        reqs[0]
            .param("log_comment")
            .as_deref()
            .unwrap_or_default()
            .contains("rouse_trace=22222222222222222222222222222222")
    );

    let exit = agent.sigterm_and_wait().await;
    assert!(
        exit.success(),
        "Agent должен штатно завершиться при мёртвом OTLP"
    );
    let edge_exit = edge.sigterm_and_wait().await;
    assert!(
        edge_exit.success(),
        "Edge должен штатно завершиться при мёртвом OTLP"
    );
    ch.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_disabled_otel_section_omits_log_comment_and_spans() {
    let dir = tempfile::tempdir().unwrap();
    let collector = OtlpCollector::start().await;
    let ch = MockClickHouse::start().await;

    let edge_addr = common::reserve_addr();
    let edge_cfg = dir.path().join("edge.toml");
    write_edge_config(&edge_cfg, edge_addr, &ch.url(), "");
    let mut edge = ProcessGuard::spawn(edge_bin(), &edge_cfg, &dir.path().join("edge.log"));
    edge.wait_ready(edge_addr).await;

    let agent_http = common::reserve_addr();
    let agent_cfg = dir.path().join("agent.toml");
    write_agent_config(
        &agent_cfg,
        agent_http,
        &dir.path().join("wal"),
        &format!("http://{edge_addr}"),
        "\n[otel]\nenabled = false\n",
    );
    let mut agent = ProcessGuard::spawn(
        env!("CARGO_BIN_EXE_rouse-agent"),
        &agent_cfg,
        &dir.path().join("agent.log"),
    );
    agent.wait_ready(agent_http).await;

    let traceparent = "00-33333333333333333333333333333333-3333333333333333-01";
    let (status, _, _) = http_push(
        agent_http,
        "/v1/batches",
        &[
            ("x-rouse-table", "db.events"),
            ("x-rouse-dedup-key", "otel-off-1"),
            ("x-rouse-format", "arrow_ipc"),
            ("traceparent", traceparent),
        ],
        &sample_arrow_ipc(3),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let reqs = ch.wait_for_requests(1).await;
    assert!(!reqs[0].body.is_empty());
    assert!(
        reqs[0].log_comment.is_none(),
        "при выключенном OTel log_comment не добавляется"
    );
    assert!(
        reqs[0].traceparent.is_none(),
        "при выключенном OTel traceparent не инжектируется"
    );

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        collector.spans().is_empty(),
        "при выключенном OTel спаны не экспортируются"
    );

    let exit = agent.sigterm_and_wait().await;
    assert!(exit.success());
    let edge_exit = edge.sigterm_and_wait().await;
    assert!(edge_exit.success());
    ch.shutdown().await;
    collector.shutdown().await;
}
