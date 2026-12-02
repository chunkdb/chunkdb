# Capture and apply one replication push

Run this block in Bash 5 with `/dev/tcp` support and `chunkdb_server` and `chunk-cli` on your PATH. It starts two disposable, unauthenticated servers on loopback and removes their temporary directories on exit. For a running service, use authenticated connections as described in [Operate a follower table](REPLICATION.md).

The example reads the complete HELLO and WATCH replies before writing on a separate connection. It saves the first replication push to a temporary `push.resp`, preserving its RESP3 headers, binary payloads and CRLF line endings.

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
start_server() {
    local name=$1 log line startup=
    exec {log}< <(exec "${EXAMPLE_SERVER:-chunkdb_server}" --host 127.0.0.1 --port 0 \
        --auth none --data-dir "$root/$name" --workers 2 --feed-progress-ms 60000 2>&1)
    pids+=("$!")
    while IFS= read -r -t 5 -u "$log" line; do
        if [[ $line =~ ' ready to accept connections '.*' port='([0-9]+)' ' ]]; then
            port=${BASH_REMATCH[1]}
            return
        fi
        startup+="$line"$'\n'
    done
    fail "$name did not report a listening port."$'\n'"$startup"
}
cql() { local port=$1; shift; chunk-cli --uri "chunk://127.0.0.1:$port/" "$@"; }
read_resp_line() {
    IFS= read -r -t 5 -u 3 && [[ $REPLY == *$'\r' ]] || fail 'Incomplete RESP3 line'
    REPLY=${REPLY%$'\r'}
}
copy_value() {
    local count part i
    read_resp_line
    [[ $REPLY == "${1-}"* ]] || fail "Unexpected RESP3 reply: $REPLY"
    printf '%s\r\n' "$REPLY"
    case ${REPLY:0:1} in
        :|'('|_|'#') return 0 ;;
        '$'|%|'*') count=${REPLY:1} ;;
        *) fail "Unexpected RESP3 header: $REPLY" ;;
    esac
    [[ $count =~ ^(0|[1-9][0-9]*)$ ]] || fail "Invalid RESP3 length: $REPLY"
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
            read_resp_line
            [[ -z $REPLY ]] || fail 'Missing RESP3 bulk string terminator'
            printf '\r\n' ;;
        '%'*) for ((i = 0; i < count; ++i)); do copy_value; copy_value; done ;;
        '*'*) for ((i = 0; i < count; ++i)); do copy_value; done ;;
    esac
}

start_server primary; primary=$port
start_server follower; follower=$port
cql "$primary" "CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'" >/dev/null
description=$(cql "$primary" 'DESCRIBE world')
[[ $description =~ $'\nepoch = '([0-9a-f]{32})$'\n' ]] || fail 'Missing primary epoch'
cql "$follower" "CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH follower = '${BASH_REMATCH[1]}'" >/dev/null

exec 3<>"/dev/tcp/127.0.0.1/$primary"
printf 'HELLO 3\r\n' >&3; copy_value '%' >/dev/null
printf 'WATCH world REPLICATION\r\n' >&3; copy_value '%' >/dev/null
cql "$primary" 'SET BLOCK 0 0 IN world kind = 1' >/dev/null
{
    for expected in '>10' '$11' replication; do
        read_resp_line
        [[ $REPLY == "$expected" ]] || fail "Expected a replication push, got: $REPLY"
        printf '%s\r\n' "$REPLY"
    done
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
