#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" != 4 || ! "${3:-}" =~ ^[1-9][0-9]*$ ]]; then
    echo 'usage: check_watch_lag.sh CHUNKDB_SERVER_BENCH relaxed|fsync-wal MIN_REQUESTS_PER_SECOND OUTPUT_PREFIX' >&2
    exit 2
fi

bench=$1
profile=$2
min_rate=$3
out=$4
case "$profile" in
    relaxed) requests=200000; watch=default:1 ;;
    fsync-wal) requests=5000; watch=default:1:slots ;;
    *) echo "unknown watch lag profile: $profile" >&2; exit 2 ;;
esac

args=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16
      --server-workers 16 --pipeline 1 --durability-mode "$profile" --requests "$requests"
      --track-write-delivery --system-stats --report-cpu --output json)
"$bench" "${args[@]}" > "$out.control.json"
"$bench" "${args[@]}" --watch "$watch" --watch-delivery measure > "$out.watch.json"

jq -e --argjson min_rate "$min_rate" --slurpfile control "$out.control.json" '
    .active_clients == 16 and .enabled_config.track_write_delivery == true and
    $control[0].enabled_config.track_write_delivery == true and
    (.requests as $requests | .durability_mode as $mode | .results[0] |
        .completed_requests == $requests and
        .throughput_req_s >= $min_rate and
        .throughput_req_s >= 0.85 * $control[0].results[0].throughput_req_s and
        (.watchers | length == 1) and
        (.watchers[0] | .slot == ($mode == "fsync-wal") and
            .resyncs == 0 and .changes > 0 and .catch_up_s >= 0 and .catch_up_s < 1 and
            (.changes as $changes | .write_delivery |
                .expected_changes == $changes and .matched_changes == $changes and .send_lag_samples == $changes and
                .send_lag_p50_ms >= 0 and .send_lag_p99_ms >= 0 and
                (if $mode == "relaxed" then .send_lag_p50_ms <= 5 and .send_lag_p99_ms <= 20
                 else .send_lag_p50_ms < 10 end))))
' "$out.watch.json"
