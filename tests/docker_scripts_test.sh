#!/usr/bin/env bash
# The image's user, and its entrypoint and health check against stand-ins for the
# server, nc and openssl; no container runs.
set -euo pipefail

scripts=$(cd "$1" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/bin"
export RECORD="$tmp/record" REPLY="$tmp/reply" INPUT="$tmp/input" STATUS=0
fail() { printf 'docker scripts: %s\n' "$*" >&2; exit 1; }
stub() { { printf '#!/bin/sh\n'; cat; } > "$tmp/bin/$1"; chmod +x "$tmp/bin/$1"; }

stub chunkdb_server <<'STUB'
printf '%s\n' "$*" > "$RECORD"
STUB
stub nc <<'STUB'
printf 'nc %s\n' "$*" > "$RECORD"
cat > "$INPUT"
cat "$REPLY"
exit "$STATUS"
STUB
stub openssl <<'STUB'
printf 'openssl %s\n' "$*" > "$RECORD"
cat > "$INPUT"
cat "$REPLY"
STUB
stub chunkdb_exporter <<'STUB'
printf 'chunkdb_exporter %s\n' "$*" > "$RECORD"
exit "$STATUS"
STUB
# Absent on macOS.
stub timeout <<'STUB'
shift
exec "$@"
STUB
export PATH="$tmp/bin:$PATH"

entry() { # expected arguments, then the given ones
    local expected=$1
    shift
    sh "$scripts/entrypoint.sh" "$@"
    [[ "$(cat "$RECORD")" == "$expected" ]] || fail "expected '$expected', got '$(cat "$RECORD")'"
}
# The image creates the user with the numbers that it runs as.
dockerfile="$scripts/../../Dockerfile"
[[ "$(sed -n 's/^USER //p' "$dockerfile")" == 999:999 ]] || fail "the image does not run as 999:999"
grep -qF -- 'groupadd --system --gid 999 chunkdb' "$dockerfile" || fail "the image has no group 999"
grep -qF -- 'useradd --system --uid 999 --gid 999 ' "$dockerfile" || fail "the image has no user 999"

unset CHUNKDB_DURABILITY CHUNKDB_ADMIN_USER CHUNKDB_ADMIN_PASSWORD CHUNKDB_ADMIN_PASSWORD_FILE
entry "--auth none --workers 4" --auth none --workers 4
CHUNKDB_DURABILITY="" entry "--auth none" --auth none
CHUNKDB_DURABILITY=fsync-wal entry "--auth none --durability fsync-wal" --auth none
CHUNKDB_DURABILITY=fsync-wal entry "--auth none --durability relaxed" --auth none --durability relaxed

check=() # arguments of the health check before its file
health() { # expected exit status, expected command, then the server's arguments
    local expected=$1 command=$2 status=0
    shift 2
    printf '%s\0' chunkdb_server "$@" > "$tmp/cmdline"
    sh "$scripts/healthcheck.sh" ${check[@]+"${check[@]}"} "$tmp/cmdline" || status=$?
    [[ "$status" == "$expected" ]] || fail "exit $status instead of $expected for: $*"
    [[ "$(cat "$RECORD")" == "$command" ]] || fail "expected '$command', got '$(cat "$RECORD")'"
}
input() { [[ "$(od -An -v -tx1 "$INPUT" | tr -d ' \n')" == "$1" ]] || fail "sent $(od -An -v -tx1 "$INPUT")"; }
hello=48454c4c4f20330d0a
header=0d0a0d0a000d0a515549540a20000000

printf '%%18\r\n' > "$REPLY"
health 0 "nc -w 2 127.0.0.1 4242" --listen-uri chunk://0.0.0.0:4242/ --workers 4
input "$hello"
health 0 "nc -w 2 127.0.0.1 4242"
health 0 "nc -w 2 ::1 5000" --listen-uri "chunk://[::]:5000/"
health 0 "nc -w 2 10.1.2.3 4242" --listen-uri chunk://10.1.2.3/
health 0 "nc -w 2 127.0.0.1 5001" --host 0.0.0.0 --port 5001 --proxy-protocol off
input "$hello"
health 0 "nc -w 2 127.0.0.1 4242" --listen-uri chunk://0.0.0.0:4242/ --proxy-protocol v2
input "$header$hello"
health 0 "openssl s_client -quiet -connect 127.0.0.1:4242" --listen-uri chunks://0.0.0.0:4242/ --tls-cert c --tls-key k
input "$hello"
health 0 "openssl s_client -quiet -connect [::1]:4242" --listen-uri "chunks://[::]:4242/"
health 0 "nc -w 1 127.0.0.1 4242" --listen-uri chunks://0.0.0.0:4242/ --proxy-protocol v2
input "$header"

printf -- '-ERR AUTH_REQUIRED reason=auth_required log in\r\n' > "$REPLY"
health 0 "nc -w 2 127.0.0.1 4242" --listen-uri chunk://0.0.0.0:4242/
printf -- '-ERR BUSY reason=handshake_limit\r\n' > "$REPLY"
health 1 "nc -w 2 127.0.0.1 4242" --listen-uri chunk://0.0.0.0:4242/
: > "$REPLY"
health 1 "openssl s_client -quiet -connect 127.0.0.1:4242" --listen-uri chunks://0.0.0.0:4242/
STATUS=1
health 1 "nc -w 1 127.0.0.1 4242" --listen-uri chunks://0.0.0.0:4242/ --proxy-protocol v2

# The checks that log in. The password never is an argument.
unset CHUNKDB_HEALTH_URI CHUNKDB_HEALTH_USER CHUNKDB_HEALTH_PASSWORD_FILE CHUNKDB_HEALTH_CA_FILE
STATUS=0
check=(live)
printf '%%18\r\n' > "$REPLY"
health 0 "nc -w 2 127.0.0.1 4242"
check=(read)
health 0 "chunkdb_exporter --check read --uri chunk://127.0.0.1:4242/ --timeout-ms 2000" --auth none
export CHUNKDB_HEALTH_USER=probe CHUNKDB_HEALTH_PASSWORD_FILE=/run/probe
health 0 "chunkdb_exporter --check read --uri chunk://probe@[::1]:5000/ --timeout-ms 2000 --password-file /run/probe" \
    --listen-uri "chunk://[::]:5000/"
check=(write)
export CHUNKDB_HEALTH_CA_FILE=/run/ca.pem
health 0 "chunkdb_exporter --check write --uri chunks://probe@127.0.0.1:4242/ --timeout-ms 2000 --password-file /run/probe --tls-ca-file /run/ca.pem" \
    --listen-uri chunks://0.0.0.0:4242/
: > "$RECORD"
health 1 "" --listen-uri chunk://0.0.0.0:4242/ --proxy-protocol v2
export CHUNKDB_HEALTH_URI=chunks://probe@a.example:4242/
health 0 "chunkdb_exporter --check write --uri chunks://probe@a.example:4242/ --timeout-ms 2000 --password-file /run/probe --tls-ca-file /run/ca.pem" \
    --listen-uri chunks://0.0.0.0:4242/ --proxy-protocol v2
# Docker reserves every status above 1.
STATUS=2
health 1 "chunkdb_exporter --check write --uri chunks://probe@a.example:4242/ --timeout-ms 2000 --password-file /run/probe --tls-ca-file /run/ca.pem"
STATUS=0
# A name that is no check must not pass as the live one.
unset CHUNKDB_HEALTH_URI
printf '%%18\r\n' > "$REPLY"
refuse() { # expected message, then the arguments of the health check
    local message=$1 status=0
    shift
    : > "$RECORD"
    sh "$scripts/healthcheck.sh" "$@" 2> "$tmp/error" || status=$?
    [[ "$status" == 1 && ! -s "$RECORD" ]] || fail "exit $status instead of 1 for: $*"
    grep -q "$message" "$tmp/error" || fail "expected '$message', got '$(cat "$tmp/error")'"
}
refuse "unknown check readiness" readiness
refuse "unknown check readiness" readiness "$tmp/cmdline"
refuse "cannot read the arguments" "$tmp/missing"
refuse "cannot read the arguments" live "$tmp/missing"
refuse "cannot read the arguments" live "$tmp/bin"
refuse "cannot read the arguments" started "$tmp/missing"

# started reads a file of the server alone. It counts only for the process that wrote
# it: the same number, the same start time and the same boot.
proc="$tmp/proc"
data="$tmp/data dir"
mkdir -p "$proc/1" "$proc/7" "$proc/sys/kernel/random" "$data/.chunkdb.lock"
arguments() { printf '%s\0' chunkdb_server "$@" > "$proc/1/cmdline"; }
process() { # number, name, start time
    printf '%s (%s) S 0 1 1 0 -1 4194560 9 0 0 0 1 2 0 0 20 0 24 0 %s 99 12 18446744073709551615 1 1 0\n' "$1" "$2" "$3" \
        > "$proc/$1/stat"
}
phase() { # phase, started, process, start time, boot
    printf 'version=1\nphase=%s\nstarted=%s\npid=%s\nstart_ticks=%s\nboot_id=%s\n' "$@" > "$data/.chunkdb.lock/server.phase"
}
started() {
    : > "$RECORD"
    sh "$scripts/healthcheck.sh" started "$proc/1/cmdline" || fail "the server counts as not started"
    [[ ! -s "$RECORD" ]] || fail "started asked with '$(cat "$RECORD")'"
}
pending() { refuse "the server has not started: $1" started "$proc/1/cmdline"; }
arguments --data-dir "$data" --listen-uri chunks://0.0.0.0:4242/ --proxy-protocol v2
echo boot-a > "$proc/sys/kernel/random/boot_id"
process 1 chunkdb_server 5000
pending "phase starting, without"
phase serving 1 1 5000 boot-a
started
phase caught_up 1 1 5000 boot-a
started
# A name with spaces, parentheses and numbers moves no field.
process 1 "x) S 5 (5000 y" 5000
started
for step in waiting converting joining copying serving; do
    phase "$step" 0 1 5000 boot-a
    pending "phase $step"
done
# The first process of the next container, of another host, and a number in use again.
phase serving 1 1 5000 boot-a
process 1 chunkdb_server 5001
pending "phase starting, .* is of an earlier process"
process 1 chunkdb_server 5000
echo boot-b > "$proc/sys/kernel/random/boot_id"
pending "phase starting, .* is of another boot or host"
rm "$proc/sys/kernel/random/boot_id"
pending "phase starting, .* is of another boot or host"
echo boot-a > "$proc/sys/kernel/random/boot_id"
rm "$proc/1/stat"
pending "phase starting, .* is of an earlier process"
# With an init process the server has another number than the arguments.
process 1 init 10
process 7 chunkdb_server 6000
phase serving 1 7 6000 boot-a
started
# What names no process, or only a part of one, counts for none.
phase serving 1 ../1 10 boot-a
pending "the phase names no process"
printf 'version=1\nphase=serving\nstarted=1\n' > "$data/.chunkdb.lock/server.phase"
pending "the phase names no process"
phase serving 1 7 "" boot-a
pending "phase starting, .* is of an earlier process"
phase serving 1 7 6000 ""
pending "phase starting, .* is of another boot or host"
rm "$data/.chunkdb.lock/server.phase"
mkdir "$data/.chunkdb.lock/server.phase"
pending "phase starting, without"
rmdir "$data/.chunkdb.lock/server.phase"
# Without the flag it is the server's own default.
phase serving 1 7 6000 boot-a
arguments --workers 4
pending "phase starting, without data/"
ln -s "$data" "$tmp/data"
(cd "$tmp" && started)
# A read-only server has no phase, and serves once it answers.
arguments --data-dir "$tmp/none" --read-only
sh "$scripts/healthcheck.sh" started "$proc/1/cmdline" || fail "a read-only server counts as not started"
[[ "$(cat "$RECORD")" == "nc -w 2 127.0.0.1 4242" ]] || fail "a read-only server was asked with '$(cat "$RECORD")'"
: > "$REPLY"
status=0
sh "$scripts/healthcheck.sh" started "$proc/1/cmdline" || status=$?
[[ "$status" == 1 ]] || fail "a read-only server without an answer counts as started"
echo "docker scripts tests passed"
