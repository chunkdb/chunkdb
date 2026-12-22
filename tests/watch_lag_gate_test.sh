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
native=false
while (($#)); do
    case "$1" in
        --watch) watch=$2; shift ;;
        --durability-mode) mode=$2; shift ;;
        --requests) requests=$2; shift ;;
        --track-write-delivery) tagged=true ;;
        --no-shared-durability-log) native=true ;;
    esac
    shift
done
"$tagged"
[[ "$mode" == "$WATCH_LAG_PROFILE" ]]
case "$mode" in
    relaxed) [[ "$requests" == 200000 ]]; expected_watch=default:1; slot=false; expected_native=false; control_rate=120000; rate=106000 ;;
    fsync-wal) [[ "$requests" == 5000 ]]; expected_watch=default:1:slots; slot=true; expected_native=true; control_rate=8000; rate=7500 ;;
esac
[[ "$native" == "$expected_native" ]]
if [[ -z "$watch" ]]; then
    case "$WATCH_LAG_CASE" in
        low) control_rate=40000 ;;
        relative) control_rate=130000 ;;
    esac
    cat <<JSON
{"active_clients":16,"pipeline":1,"enabled_config":{"track_write_delivery":true,"watch":""},
 "requests":$requests,"durability_mode":"$mode",
 "results":[{"test":"world","completed_requests":$requests,"throughput_req_s":$control_rate}]}
JSON
    exit 0
fi
[[ "$watch" == "$expected_watch" ]]
if [[ "$watch" == default:1 ]]; then watch=default; fi
expected=66
p50=2
p99=4
resyncs=0
drain=0
after=0
case "$WATCH_LAG_CASE" in
    low) rate=35000 ;;
    missing) expected=130 ;;
    slow) p50=31; p99=31 ;;
    boundary) p50=5; p99=20 ;;
    tail) p99=20.01 ;;
    drain) drain=1 ;;
    resync) resyncs=1 ;;
    counts) after=1 ;;
    wrong-watch) watch=other ;;
    slow-slot) p50=10; p99=10 ;;
    wrong-slot) slot=false ;;
esac
cat <<JSON
{"active_clients":16,"pipeline":1,"enabled_config":{"track_write_delivery":true,"watch":"$watch","watch_mode":"ordinary",
 "watch_delivery":"measure"},"requests":$requests,"durability_mode":"$mode",
 "results":[{"test":"world","completed_requests":$requests,"throughput_req_s":$rate,"watchers":[{"slot":$slot,"resyncs":$resyncs,"changes":66,
 "catch_up_s":$drain,"commit_lag_samples":66,"commit_lag_p50_ms":1,"commit_lag_p99_ms":1,
 "write_delivery":{"expected_changes":$expected,"matched_changes":66,"send_lag_samples":66,
 "changes_during_writes":66,"changes_after_writes":$after,"changes_per_second_during_writes":76000,
 "send_lag_p50_ms":$p50,"send_lag_p99_ms":$p99}}]}]}
JSON
BENCH
chmod +x "$tmp/bench"

export WATCH_LAG_PROFILE=relaxed
WATCH_LAG_CASE=boundary "$BASH" "$check" "$tmp/bench" relaxed 105000 "$tmp/matched" > "$tmp/report"
jq -e '.passed and .send_lag_p50_ms == 5 and .send_lag_p99_ms == 20 and .catch_up_s == 0 and
    .changes_per_second_during_writes == 76000 and .throughput_req_s == 106000' "$tmp/report"
for case_name in low relative missing slow tail drain resync counts wrong-watch; do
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
