# RELOAD TLS

`RELOAD TLS` reads the certificate and key again from the `--tls-cert` and `--tls-key` files and returns `OK`. Replace both files first. It requires ADMIN on `*`. SIGHUP does the same on Linux and macOS.

The server also takes changed files [by itself](../../server/tls-and-proxy.md#renew-the-certificate) after about 10 seconds. Use the statement to load them at once, or to learn whether they are right.

Connections that start afterwards use the new certificate. Open connections keep their session.

If the files cannot be loaded or do not match, it returns `INVALID_ARGUMENT` with a message that starts `TLS reload failed; the current certificate stays in use`.

If CANCEL or a statement timeout stops the reload while the server loads and validates the files, new connections still use the previous certificate. Once the server commits to installing the new pair, CANCEL for that statement returns `{cancelled: false}`.

[Server reference index](../SERVER.md)
