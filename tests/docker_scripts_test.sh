#!/usr/bin/env bash
# The image's user, and its entrypoint and health check against stand-ins for the
# server, nc and openssl; no container runs.
set -euo pipefail

scripts=$1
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
echo "docker scripts tests passed"
