#!/bin/sh
# Usage: healthcheck.sh [live|read|write] [arguments-file]
#
# live (the default): the server answers HELLO 3 with its map (`%...`), or with
# AUTH_REQUIRED when logins need a user. Neither needs a credential.
# read, write: chunkdb_exporter logs in and says whether the server serves reads
# or takes writes. These variables tell it how:
#   CHUNKDB_HEALTH_URI            the server, instead of the address below
#   CHUNKDB_HEALTH_USER           the user, if the URI above is not set
#   CHUNKDB_HEALTH_PASSWORD_FILE  the file with the password of the user
#   CHUNKDB_HEALTH_CA_FILE        certificates that verify a chunks:// server
set -eu

check=live
case "${1:-}" in
    live|read|write) check=$1; shift ;;
    ""|*/*) ;;
    *) echo "unknown check $1: use live, read or write" >&2; exit 1 ;;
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
previous=
while IFS= read -r argument; do
    case "$previous" in
        --host) host=$argument ;;
        --port) port=$argument ;;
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
    previous=$argument
done <<ARGUMENTS
$(tr '\000' '\n' < "$cmdline")
ARGUMENTS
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
