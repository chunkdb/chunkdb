# RELOAD TLS

- RELOAD TLS: `OK` once connections that start from then on use the certificate and key read again from the `--tls-cert` and `--tls-key` files.

RELOAD TLS replaces the certificate for new connections only; open connections keep their session.
If CANCEL or a statement timeout stops the reload while the server loads and validates the files, new connections still use the previous certificate. Once the server commits to installing the new pair, CANCEL for that statement returns `{cancelled: false}`.
Replace the certificate and key files first, then run it; SIGHUP does the same on Linux and macOS.

[Server reference index](../SERVER.md)
