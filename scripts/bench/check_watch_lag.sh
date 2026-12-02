#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" != 3 ]]; then
    echo 'usage: check_watch_lag.sh CHUNKDB_SERVER_BENCH relaxed|fsync-wal OUTPUT_PREFIX' >&2
    exit 2
fi

bench=$1
profile=$2
out=$3
case "$profile" in
    relaxed) requests=200000 ;;
    fsync-wal) requests=5000 ;;
    *) echo "unknown watch lag profile: $profile" >&2; exit 2 ;;
esac

args=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16
      --server-workers 16 --pipeline 1 --durability-mode "$profile" --requests "$requests"
      --system-stats --report-cpu --output json)
"$bench" "${args[@]}" > "$out.control.json"
"$bench" "${args[@]}" --watch default:1 --watch-delivery measure > "$out.watch.json"

jq -e --slurpfile control "$out.control.json" '
    .commit_time_mode == "wall-clock" and .active_clients == 16 and
    (.requests as $requests | .durability_mode as $mode | .results[0] |
        .completed_requests == $requests and
        .throughput_req_s >= 0.85 * $control[0].results[0].throughput_req_s and
        (.watchers | length == 1) and
        (.watchers[0] | .resyncs == 0 and .changes > 0 and .commit_lag_samples == .changes and
            .catch_up_s < 1 and
            (if $mode == "relaxed" then .commit_lag_p50_ms <= 5 and .commit_lag_p99_ms <= 20
             else .commit_lag_p50_ms < 10 end)))
' "$out.watch.json"
