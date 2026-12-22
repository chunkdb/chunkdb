#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" -lt 4 || "$#" -gt 5 || ! "${3:-}" =~ ^[1-9][0-9]*$ || ! "${5:-1}" =~ ^[1-9][0-9]*$ ]]; then
    echo 'usage: check_watch_lag.sh CHUNKDB_SERVER_BENCH relaxed|fsync-wal MIN_REQUESTS_PER_SECOND OUTPUT_PREFIX [REQUEST_RATE]' >&2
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
      --track-write-delivery --system-stats --report-cpu --log-level error --output json)
# The slot budget covers the 5 ms frontier interval of native WAL tables and
# the syncs of the slot record that end each pass.
if [[ "$profile" == fsync-wal ]]; then args+=(--no-shared-durability-log); fi
# Without a rate the clients send as fast as they can and share the processor with the server.
if [[ -n "${5:-}" ]]; then args+=(--request-rate "$5"); fi
"$bench" "${args[@]}" > "$out.control.json"
"$bench" "${args[@]}" --watch "$watch" --watch-delivery measure > "$out.watch.json"

summary=$(jq -ce --arg profile "$profile" --argjson requests "$requests" --argjson min_rate "$min_rate" \
    --slurpfile control "$out.control.json" '
    def complete:
        .active_clients == 16 and .pipeline == 1 and .durability_mode == $profile and
        .enabled_config.track_write_delivery == true and .requests == $requests and
        (.results | length == 1) and (.results[0] | .test == "world" and .completed_requests == $requests and
            (.throughput_req_s | type == "number" and . > 0));
    $control[0].results[0].throughput_req_s as $baseline |
    .results[0] as $run | $run.watchers[0] as $watch | $watch.write_delivery as $delivery |
    {profile: $profile, request_rate: (.request_rate // 0), control_req_s: $baseline, throughput_req_s: $run.throughput_req_s,
     changes_per_second_during_writes: $delivery.changes_per_second_during_writes,
     changes_after_writes: $delivery.changes_after_writes, matched_changes: $delivery.matched_changes,
     resyncs: $watch.resyncs, send_lag_p50_ms: $delivery.send_lag_p50_ms,
     send_lag_p99_ms: $delivery.send_lag_p99_ms, catch_up_s: $watch.catch_up_s,
     passed: (complete and ($control[0] | complete and .enabled_config.watch == "") and
        $run.throughput_req_s >= $min_rate and $run.throughput_req_s >= 0.85 * $baseline and
        .enabled_config.watch_mode == "ordinary" and .enabled_config.watch_delivery == "measure" and
        .enabled_config.watch == (if $profile == "relaxed" then "default" else "default:1:slots" end) and
        ($run.watchers | length == 1) and $watch.slot == ($profile == "fsync-wal") and
        $watch.resyncs == 0 and $watch.changes > 0 and $watch.catch_up_s >= 0 and $watch.catch_up_s < 1 and
        ($delivery | .expected_changes == $watch.changes and .matched_changes == $watch.changes and
            .send_lag_samples == $watch.changes and .changes_during_writes >= 0 and .changes_after_writes >= 0 and
            .changes_during_writes + .changes_after_writes == $watch.changes and
            (.changes_per_second_during_writes | type == "number" and . >= 0) and
            .send_lag_p50_ms >= 0 and .send_lag_p99_ms >= .send_lag_p50_ms and
            (if $profile == "relaxed" then .send_lag_p50_ms <= 5 and .send_lag_p99_ms <= 20
             else .send_lag_p50_ms < 25 end)))}
' "$out.watch.json")
printf '%s\n' "$summary"
jq -e '.passed' <<< "$summary" >/dev/null
