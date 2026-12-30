#!/bin/sh
# Usage: healthcheck.sh [live|started|read|write] [arguments-file]
#
# live (the default): the server answers HELLO 3 with its map (`%...`), or with
# AUTH_REQUIRED when logins need a user. Neither needs a credential.
# started: the server has served since its start, and a member of a replication group
# has caught up with its leader once. It reads only the file that the server writes
# into its data directory, so it needs neither a login nor an open port.
# read, write: chunkdb_exporter logs in and says whether the server serves reads
# or takes writes. These variables tell it how:
#   CHUNKDB_HEALTH_URI            the server, instead of the address below
#   CHUNKDB_HEALTH_USER           the user, if the URI above is not set
#   CHUNKDB_HEALTH_PASSWORD_FILE  the file with the password of the user
#   CHUNKDB_HEALTH_CA_FILE        certificates that verify a chunks:// server
set -eu

check=live
case "${1:-}" in
    live|started|read|write) check=$1; shift ;;
    ""|*/*) ;;
    *) echo "unknown check $1: use live, started, read or write" >&2; exit 1 ;;
esac

# How to connect comes from the running server's own arguments. The optional
# argument names another file to read them from.
cmdline=${1:-/proc/1/cmdline}
if [ ! -f "$cmdline" ] || [ ! -r "$cmdline" ]; then
    echo "cannot read the arguments of the server from $cmdline" >&2
    exit 1
fi
host=127.0.0.1
port=4242
tls=
proxy=
# The defaults of the server.
data_dir=data
read_only=
previous=
while IFS= read -r argument; do
    case "$previous" in
        --host) host=$argument ;;
        --port) port=$argument ;;
        --data-dir) data_dir=$argument ;;
        --proxy-protocol) if [ "$argument" = v2 ]; then proxy=1; else proxy=; fi ;;
        --listen-uri)
            case "$argument" in chunks://*) tls=1 ;; *) tls= ;; esac
            authority=${argument#*://}
            authority=${authority%%/*}
            authority=${authority##*@}
            case "$authority" in
                *"]") host=$authority; port=4242 ;;
                *:*) host=${authority%:*}; port=${authority##*:} ;;
                *) host=$authority; port=4242 ;;
            esac
            ;;
    esac
    if [ "$argument" = --read-only ]; then read_only=1; fi
    previous=$argument
done <<ARGUMENTS
$(tr '\000' '\n' < "$cmdline")
ARGUMENTS
# A server with --read-only has no phases and cannot write into its directory. It opens
# its port when it serves.
if [ "$check" = started ] && [ -n "$read_only" ]; then check=live; fi

if [ "$check" = started ]; then
    not_started() {
        echo "the server has not started: $1" >&2
        exit 1
    }
    # The server writes a phase once it has accepted its directory, which can take long
    # after a crash. Until then there is no file, or one of an earlier process.
    phase_file=$data_dir/.chunkdb.lock/server.phase
    if [ ! -f "$phase_file" ] || [ ! -r "$phase_file" ]; then not_started "phase starting, without $phase_file"; fi
    phase=
    started=
    pid=
    start_ticks=
    boot_id=
    while IFS='=' read -r name value; do
        case "$name" in
            phase) phase=$value ;;
            started) started=$value ;;
            pid) pid=$value ;;
            start_ticks) start_ticks=$value ;;
            boot_id) boot_id=$value ;;
        esac
    done < "$phase_file"

    # The file stays after a crash and in a copy of the volume. So the process that
    # wrote it must be the one with its number now: started at the same time, and since
    # the same boot. /proc is the one that the arguments came from.
    proc=${cmdline%/*}
    proc=${proc%/*}
    case "$pid" in ""|*[!0-9]*) not_started "the phase names no process" ;; esac
    now=
    if [ -r "$proc/sys/kernel/random/boot_id" ]; then read -r now < "$proc/sys/kernel/random/boot_id" || now=; fi
    if [ -z "$boot_id" ] || [ "$now" != "$boot_id" ]; then not_started "phase starting, $phase_file is of another boot or host"; fi
    now=
    if [ -r "$proc/$pid/stat" ]; then { read -r now < "$proc/$pid/stat"; } 2> /dev/null || now=; fi
    # Field 22, counted after the program name, which is the second one in parentheses.
    # shellcheck disable=SC2086
    set -- ${now##*)}
    if [ -z "$start_ticks" ] || [ "${20:-}" != "$start_ticks" ]; then not_started "phase starting, $phase_file is of an earlier process"; fi
    if [ "$started" != 1 ]; then not_started "phase ${phase:-unknown}"; fi
    exit 0
fi

host=${host#"["}
host=${host%"]"}
case "$host" in
    0.0.0.0) host=127.0.0.1 ;;
    ::) host=::1 ;;
esac

if [ "$check" != live ]; then
    uri=${CHUNKDB_HEALTH_URI:-}
    if [ -z "$uri" ]; then
        if [ -n "$proxy" ]; then
            echo "set CHUNKDB_HEALTH_URI to the proxy: the server takes no direct connection" >&2
            exit 1
        fi
        case "$host" in *:*) host="[$host]" ;; esac
        uri="chunk${tls:+s}://${CHUNKDB_HEALTH_USER:+$CHUNKDB_HEALTH_USER@}$host:$port/"
    fi
    set -- --check "$check" --uri "$uri" --timeout-ms 2000
    if [ -n "${CHUNKDB_HEALTH_PASSWORD_FILE:-}" ]; then
        set -- "$@" --password-file "$CHUNKDB_HEALTH_PASSWORD_FILE"
    fi
    if [ -n "${CHUNKDB_HEALTH_CA_FILE:-}" ]; then
        set -- "$@" --tls-ca-file "$CHUNKDB_HEALTH_CA_FILE"
    fi
    chunkdb_exporter "$@" || exit 1
    exit 0
fi

# A PROXY protocol v2 header with the LOCAL command, which keeps this address.
proxy_header() {
    if [ -n "$proxy" ]; then printf '\r\n\r\n\000\r\nQUIT\n\040\000\000\000'; fi
}

if [ -n "$tls" ] && [ -n "$proxy" ]; then
    # No tool in the image sends the header before a TLS handshake, so this
    # checks only that the port accepts connections.
    proxy_header | nc -w 1 "$host" "$port" > /dev/null || exit 1
    exit 0
fi
{
    if [ -n "$tls" ]; then
        case "$host" in *:*) host="[$host]" ;; esac
        printf 'HELLO 3\r\n' | timeout 2 openssl s_client -quiet -connect "$host:$port" 2> /dev/null
    else
        { proxy_header; printf 'HELLO 3\r\n'; } | nc -w 2 "$host" "$port"
    fi
} | grep -q -e '^%' -e '^-ERR AUTH_REQUIRED' || exit 1
