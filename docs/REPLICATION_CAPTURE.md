# Capture and apply one replication push

Run this block in Bash 5 with `/dev/tcp` support and `chunkdb_server` and `chunk-cli` on your PATH. It starts two disposable, unauthenticated servers on loopback and removes their temporary directories on exit. For authenticated connections, see [Operate a follower table](REPLICATION.md).

The example reads both HELLO and WATCH replies before writing on a separate connection. It copies one complete push, including binary payloads and CRLF line endings, to a temporary `push.resp`, applies it to the matching follower and deletes the file on exit.

```sh docs-check-shell
(
set -euo pipefail
export LC_ALL=C
unset CHUNKDB_PASSWORD
root=$(mktemp -d)
pids=()
cleanup() {
    kill "${pids[@]}" 2>/dev/null || :
    wait "${pids[@]}" 2>/dev/null || :
    rm -rf -- "$root"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
fail() { printf '%s\n' "$*" >&2; exit 1; }
start_servers() {
    local name log i names=(primary follower) ports=() deadline=$((SECONDS + 12))
    for name in "${names[@]}"; do
        "${EXAMPLE_SERVER:-chunkdb_server}" --host 127.0.0.1 --port 0 --auth none \
            --data-dir "$root/$name" --workers 2 --feed-progress-ms 60000 >"$root/$name.log" 2>&1 &
        pids+=("$!")
    done
    while (( SECONDS < deadline )); do
        for i in "${!names[@]}"; do
            name=${names[i]}; log=$root/$name.log
            kill -0 "${pids[i]}" 2>/dev/null || fail "$name exited during startup."$'\n'"$(<"$log")"
            if [[ -f $log && $(<"$log") =~ ' ready to accept connections protocol=tcp host=127.0.0.1 port='([0-9]+)' ' ]]; then
                ports[i]=${BASH_REMATCH[1]}
            fi
        done
        if [[ -n ${ports[0]-} && -n ${ports[1]-} ]]; then primary=${ports[0]}; follower=${ports[1]}; return; fi
        sleep 0.05 # Poll the startup log for readiness.
    done
    fail "Servers did not report listening ports."$'\n'"$(<"$root/primary.log")"$'\n'"$(<"$root/follower.log")"
}
cql() { local port=$1; shift; chunk-cli --uri "chunk://127.0.0.1:$port/" "$@"; }
read_resp_line() {
    IFS= read -r -t 5 -u 3 && [[ $REPLY == *$'\r' ]] || fail 'Incomplete RESP3 line'
    REPLY=${REPLY%$'\r'}
    [[ $# == 0 || $REPLY == "$1" ]] || fail "Unexpected RESP3 reply: $REPLY"
    printf '%s\r\n' "$REPLY"
}
copy_value() {
    local count part i
    read_resp_line
    [[ $REPLY == "${1-}"* ]] || fail "Unexpected RESP3 reply: $REPLY"
    case ${REPLY:0:1} in
        :|'('|_|'#') return 0 ;;
        '$'|%|'*') count=${REPLY:1} ;;
        *) fail "Unexpected RESP3 header: $REPLY" ;;
    esac
    [[ $count =~ ^(0|[1-9][0-9]{0,7})$ ]] || fail "Invalid RESP3 length: $REPLY"
    case $REPLY in
        '$'*)
            # Read up to the byte count or a NUL. Write any consumed NUL directly.
            while (( count > 0 )); do
                IFS= read -r -d '' -n "$count" -t 5 -u 3 part || fail 'Incomplete RESP3 bulk string'
                printf '%s' "$part"
                count=$((count - ${#part}))
                if (( count == 0 )); then break; fi
                printf '\000'
                count=$((count - 1))
            done
            read_resp_line '' ;;
        '%'*) for ((i = 0; i < count; ++i)); do copy_value; copy_value; done ;;
        '*'*) for ((i = 0; i < count; ++i)); do copy_value; done ;;
    esac
}

start_servers
cql "$primary" "CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'" >/dev/null
description=$(cql "$primary" 'DESCRIBE world')
[[ $description =~ $'\nepoch = '([0-9a-f]{32})$'\n' ]] || fail 'Missing primary epoch'
cql "$follower" "CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH follower = '${BASH_REMATCH[1]}'" >/dev/null

exec 3<>"/dev/tcp/127.0.0.1/$primary"
printf 'HELLO 3\r\n' >&3; copy_value '%' >/dev/null
printf 'WATCH world REPLICATION\r\n' >&3; copy_value '%' >/dev/null
cql "$primary" 'SET BLOCK 0 0 IN world kind = 1' >/dev/null
{
    for expected in '>10' '$11' replication; do read_resp_line "$expected"; done
    for ((i = 1; i < 10; ++i)); do copy_value; done
} >"$root/push.resp"
exec 3>&-
cql "$follower" --in "$root/push.resp" 'APPLY $1'
cql "$follower" 'GET BLOCK 0 0 FROM world'
)
```

```output
applied
kind = 1
```
