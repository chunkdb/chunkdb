#!/usr/bin/env bash
set -euo pipefail

check=$1
export PATH="$(dirname "$2"):$PATH"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
printf '#!%s\n' "$BASH" > "$tmp/bench"
cat >> "$tmp/bench" <<'BENCH'
set -euo pipefail
watch=
tagged=false
mode=
requests=
while (($#)); do
    case "$1" in
        --watch) watch=$2; shift ;;
        --durability-mode) mode=$2; shift ;;
        --requests) requests=$2; shift ;;
        --track-write-delivery) tagged=true ;;
    esac
    shift
done
"$tagged"
[[ "$mode" == "$WATCH_LAG_PROFILE" ]]
case "$mode" in
    relaxed) [[ "$requests" == 200000 ]]; expected_watch=default:1; slot=false; control_rate=120000; rate=106000 ;;
    fsync-wal) [[ "$requests" == 5000 ]]; expected_watch=default:1:slots; slot=true; control_rate=8000; rate=7500 ;;
esac
if [[ -z "$watch" ]]; then
    case "$WATCH_LAG_CASE" in
        low) control_rate=40000 ;;
        relative) control_rate=130000 ;;
    esac
    printf '{"enabled_config":{"track_write_delivery":true},"results":[{"throughput_req_s":%s}]}\n' "$control_rate"
    exit 0
fi
[[ "$watch" == "$expected_watch" ]]
expected=66
p50=2
p99=4
case "$WATCH_LAG_CASE" in
    low) rate=35000 ;;
    missing) expected=130 ;;
    slow) p50=31; p99=31 ;;
    slow-slot) p50=10 ;;
    wrong-slot) slot=false ;;
esac
cat <<JSON
{"active_clients":16,"enabled_config":{"track_write_delivery":true},"requests":$requests,"durability_mode":"$mode",
 "results":[{"completed_requests":$requests,"throughput_req_s":$rate,"watchers":[{"slot":$slot,"resyncs":0,"changes":66,
 "catch_up_s":0,"commit_lag_samples":66,"commit_lag_p50_ms":1,"commit_lag_p99_ms":1,
 "write_delivery":{"expected_changes":$expected,"matched_changes":66,"send_lag_samples":66,
 "send_lag_p50_ms":$p50,"send_lag_p99_ms":$p99}}]}]}
JSON
BENCH
chmod +x "$tmp/bench"

export WATCH_LAG_PROFILE=relaxed
WATCH_LAG_CASE=matched "$BASH" "$check" "$tmp/bench" relaxed 105000 "$tmp/matched"
for case_name in low relative missing slow; do
    if WATCH_LAG_CASE="$case_name" "$BASH" "$check" "$tmp/bench" relaxed 105000 "$tmp/$case_name"; then
        echo "watch lag gate accepted $case_name" >&2
        exit 1
    else
        [[ "$?" == 1 ]]
    fi
done
export WATCH_LAG_PROFILE=fsync-wal
WATCH_LAG_CASE=matched "$BASH" "$check" "$tmp/bench" fsync-wal 7400 "$tmp/fsync"
for case_name in wrong-slot slow-slot; do
    if WATCH_LAG_CASE="$case_name" "$BASH" "$check" "$tmp/bench" fsync-wal 7400 "$tmp/$case_name"; then
        echo "watch lag gate accepted $case_name" >&2
        exit 1
    else
        [[ "$?" == 1 ]]
    fi
done
