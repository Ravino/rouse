#!/usr/bin/env bash
# Единый гейт качества Rouse: fmt, clippy (all-features + минимальный agent), тесты,
# cargo-deny и cargo-audit.
# Использование:
#   ./scripts/verify.sh           полный прогон (включая живые Docker-тесты)
#   ./scripts/verify.sh --quick   без живых Docker/P2P-тестов (Redpanda, ClickHouse, NATS, P2P live)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
QUICK=0

for arg in "$@"; do
    case "$arg" in
        --quick)
            QUICK=1
            ;;
        -h|--help)
            echo "Использование: $0 [--quick]"
            exit 0
            ;;
        *)
            echo "Неизвестный аргумент: $arg (допустим только --quick)" >&2
            exit 2
            ;;
    esac
done

if [[ -f /www/rouse/.cache/env.sh ]]; then
    # shellcheck disable=SC1091
    . /www/rouse/.cache/env.sh
elif [[ -f "$REPO_ROOT/.cache/env.sh" ]]; then
    # shellcheck disable=SC1091
    . "$REPO_ROOT/.cache/env.sh"
fi
export CARGO_INCREMENTAL=0
export TMPDIR=/www/rouse/.cache/tmp
mkdir -p "$TMPDIR"
cd "$REPO_ROOT"

# Предупреждение о нехватке места (< 3 ГБ) до начала компиляции.
avail_kb="$(df -Pk /www/rouse 2>/dev/null | awk 'NR == 2 {print $4}' || true)"
if [[ "$avail_kb" =~ ^[0-9]+$ ]] && (( avail_kb < 3 * 1024 * 1024 )); then
    echo "ВНИМАНИЕ: на /www/rouse свободно $((avail_kb / 1024 / 1024)) ГБ (< 3 ГБ); сборка может упасть из-за нехватки диска." >&2
fi

step() {
    echo
    echo "==> $1"
}

# Живые тесты, поднимающие Docker (Redpanda, ClickHouse) или P2P/NATS E2E.
QUICK_SKIPS=(
    clickhouse_25_8_live_golden_matrix
    clickhouse_live_native_rowbinary_dedup_and_permanent_dlq
    live_clickhouse_roundtrip_from_reopened_wal_without_registry
    empty_native_batch_repro
    partial_timeout_after_real_clickhouse_insert_deduplicates_on_retry
    binary_delivers_arrow_ipc_to_real_clickhouse_25_8
    live_clickhouse_dedup_after_stream_reconnect
    delivery_loop_auto_egress_edge_kill_restart_and_direct_fallback_live_ch
    e2e_produce_wal_dlq_commit_restart_and_rebalance
    e2e_sasl_scram256_authentication
    e2e_hot_schema_reload_without_consumer_restart
    e2e_valid_poison_dlq_and_restart_without_gaps
    fault_sigkill_restart_replay_deduplicates_against_wal
    repro_kafka_replay_shifted_batches_duplicate_wal_rows
    fault_wal_full_backpressure_pauses_commits_and_recovers
    e2e_snapshot_multi_schema_json_and_avro_live_stream
    e2e_schema_registry_avro_json_protobuf_evolution_outage_and_auth
    e2e_schema_registry_required_poison_auth_metrics_and_restart
    smoke_5000_messages_throughput_and_no_thread_leak
    nats_personal_desired_for_heterogeneous_cohort_matches_rollback
    nats_jetstream_roundtrip_personal_desired_and_v2_reports
    live_nats_jetstream_agent_and_control_roundtrip
    live_control_and_three_agents_offload_8mib_via_p2p_and_sigterm
    live_malicious_seeder_and_dead_p2p_fallback_to_https_preserve_known_good
    live_dead_p2p_and_origin_outage_keep_known_good_until_https_recovers
)

run_deny() {
    local output
    if output="$(cargo deny --all-features check 2>&1)"; then
        printf '%s\n' "$output"
    elif [[ "$output" == *"failed to fetch advisory database"* || "$output" == *"Could not resolve host"* ]]; then
        echo "Сеть недоступна для обновления advisory-db — использую локальный кэш (cargo deny --offline)."
        cargo deny --offline --all-features check
    else
        printf '%s\n' "$output" >&2
        return 1
    fi
}

run_audit() {
    local output
    if output="$(cargo audit --color never 2>&1)"; then
        printf '%s\n' "$output"
    elif [[ "$output" == *"couldn't fetch advisory database"* ]]; then
        echo "Сеть недоступна для обновления advisory-db — использую локальный кэш (cargo audit --no-fetch)."
        cargo audit --color never --no-fetch
    else
        printf '%s\n' "$output" >&2
        return 1
    fi
}

start_ts=$SECONDS

step "1/6 cargo fmt --all -- --check"
cargo fmt --all -- --check

step "2/6 cargo clippy --workspace --all-targets --all-features"
cargo clippy --workspace --all-targets --all-features -- -D warnings

step "3/6 cargo clippy -p rouse-agent --no-default-features --features clickhouse"
cargo clippy -p rouse-agent --all-targets --no-default-features --features clickhouse -- -D warnings

if (( QUICK == 1 )); then
    # Без --benches: Criterion-бенчмарки (harness = false) не принимают libtest-флаг --skip.
    test_args=(--workspace --lib --bins --tests --all-features -j 2 --)
    for name in "${QUICK_SKIPS[@]}"; do
        test_args+=(--skip "$name")
    done
    step "4/6 cargo test --workspace --lib --bins --tests --all-features -j 2 (--quick: ${#QUICK_SKIPS[@]} live-фильтров)"
    cargo test "${test_args[@]}"
else
    step "4/6 cargo test --workspace --all-targets --all-features -j 2"
    cargo test --workspace --all-targets --all-features -j 2
fi

step "5/6 cargo deny --all-features check"
run_deny

step "6/6 cargo audit --color never"
run_audit

echo
echo "Гейт пройден за $((SECONDS - start_ts)) с."
