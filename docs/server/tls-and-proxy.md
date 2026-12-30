# TLS and PROXY protocol

## TLS

A `chunks://` listener accepts TLS from `--tls-min-version` up and refuses renegotiation.
TLS 1.2 connections use ECDHE key exchange with AES-GCM or ChaCha20-Poly1305 only; a client offering no such cipher fails the handshake.
TLS 1.3 uses the OpenSSL default cipher suites.
The `--tls-cert` file holds the server certificate followed by any intermediate certificates, which are sent to clients; the `--tls-key` file holds an unencrypted private key.
A server with neither a `chunks://` listener nor `--audit-log` keeps the default SIGHUP action and stops.

### Renew the certificate

Replace the files that `--tls-cert` and `--tls-key` name. The server looks at them every 5 seconds and loads the new pair about 10 seconds after the last change. It follows symbolic links, so it also sees a swapped link, as Kubernetes makes it for a mounted secret.
To load the files at once, run [RELOAD TLS](../reference/server/tls.md) or, on Linux and macOS, send the server SIGHUP.

- The server loads the certificate and the key together and checks that they match. Connections that start afterwards use the new certificate; open connections keep their session.
- If the files are unreadable or do not match, the previous certificate stays in use. The server log gives the reason once, and the server tries again until the files are right. RELOAD TLS returns INVALID_ARGUMENT with the reason.
- The server watches regular files only. For a pipe or another special file, and on Windows for a path that is not UTF-8, it logs one warning, and only RELOAD TLS or a restart takes a renewed pair.
- A file system that hangs, such as a network mount without its server, holds up only the watching. The server goes on with its certificate and stops as usual, at most one second later. RELOAD TLS and SIGHUP read the files themselves, so one of them that is waiting for such a mount delays the stop until the mount answers.
- `--tls-min-version` and the paths themselves change only with a restart.
- A member of a replication group reads its `--replication-peer-secret-file` at each login of a member and its `--replication-peer-ca-file` for each new connection to one. The same holds for `--cluster-secret-file`, `--cluster-ca-file` and the other groups of a cluster. None of them needs a reload.

## PROXY protocol

With `--proxy-protocol v2`, every connection must start with a PROXY protocol version 2 header, as a load balancer such as HAProxy sends it.
The header comes before the TLS handshake on a `chunks://` listener.
Its source address replaces the socket's peer for login bans, the handshake limit, the audit log and connection logs.
A LOCAL header, or one with an unspecified address family, keeps the socket's peer.
A connection without a valid header within `--client-io-timeout-ms` is closed without a reply; headers longer than 1040 bytes are refused.
While the header is read, the connection counts toward `--max-handshakes-per-ip` for the socket's peer.
After a valid header, the source it carries holds the handshake slot until HELLO succeeds or the connection closes.
Each refused header counts as a rejected connection; only the first is logged.
Only TCP over IPv4 and IPv6 is accepted.
With `off`, the server never reads a header, so a client cannot claim another address; listen only where the proxy can reach the server when you use `v2`.
