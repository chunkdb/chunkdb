#!/usr/bin/env bash
set -euo pipefail

check=$1
export PATH="$(dirname "$2"):$PATH"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
printf '#!%s\n' "$BASH" > "$tmp/bench"
cat >> "$tmp/bench" <<'BENCH'
set -euo pipefail
watch=false
tagged=false
for arg; do
    case "$arg" in
        --watch) watch=true ;;
        --track-write-delivery) tagged=true ;;
    esac
done
"$tagged"
if ! "$watch"; then
    rate=120000
    case "$WATCH_LAG_CASE" in
        low) rate=40000 ;;
        relative) rate=130000 ;;
    esac
    printf '{"enabled_config":{"track_write_delivery":true},"results":[{"throughput_req_s":%s}]}\n' "$rate"
    exit 0
fi
rate=106000
expected=66
p50=2
p99=4
case "$WATCH_LAG_CASE" in
    low) rate=35000 ;;
    missing) expected=130 ;;
    slow) p50=31; p99=31 ;;
esac
cat <<JSON
{"active_clients":16,"enabled_config":{"track_write_delivery":true},"requests":200000,"durability_mode":"relaxed",
 "results":[{"completed_requests":200000,"throughput_req_s":$rate,"watchers":[{"resyncs":0,"changes":66,
 "catch_up_s":0,"commit_lag_samples":66,"commit_lag_p50_ms":1,"commit_lag_p99_ms":1,
 "write_delivery":{"expected_changes":$expected,"matched_changes":66,"send_lag_samples":66,
 "send_lag_p50_ms":$p50,"send_lag_p99_ms":$p99}}]}]}
JSON
BENCH
chmod +x "$tmp/bench"

WATCH_LAG_CASE=matched "$BASH" "$check" "$tmp/bench" relaxed 105000 "$tmp/matched"
for case_name in low relative missing slow; do
    if WATCH_LAG_CASE="$case_name" "$BASH" "$check" "$tmp/bench" relaxed 105000 "$tmp/$case_name"; then
        echo "watch lag gate accepted $case_name" >&2
        exit 1
    else
        [[ "$?" == 1 ]]
    fi
done
