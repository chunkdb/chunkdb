# User statements

## Syntax

```text
CREATE USER [IF NOT EXISTS] user VERIFIER verifier [MANAGES USERS] [REQUIRE CHANNEL BINDING]
ALTER USER user VERIFIER verifier
ALTER USER user ADD VERIFIER verifier
ALTER USER user DROP OLD VERIFIER
ALTER USER user [NO] MANAGES USERS
ALTER USER user LIMIT setting [, setting]
ALTER USER user [NO] REQUIRE CHANNEL BINDING
DROP USER [IF EXISTS] user
SHOW USERS
GRANT right [, right ...] ON table | prefix* | * TO user
REVOKE right [, right ...] ON table | prefix* | * FROM user

setting := max_connections = n | statements_per_sec = n
```

The CLI accepts PASSWORD in place of `VERIFIER verifier` and prompts twice unless you provide `--new-password-file`.
It accepts ADD PASSWORD only for the user it logs in as, because the added verifier must reuse that user's salt.

VERIFIER accepts a quoted value or a binary client parameter. CREATE USER accepts MANAGES USERS and REQUIRE CHANNEL BINDING once each, in either order after the verifier.

VERIFIER makes the verifier the user's only one.
ADD VERIFIER gives the user a second verifier, and the user logs in with either password; see [Rotate a password](password-rotation.md).
The added verifier must use the salt and iteration count of the user's verifier, and a user has at most two.
ADD VERIFIER with a verifier the user already has changes nothing.
DROP OLD VERIFIER removes the older verifier, so only the added one logs in; on a user with one verifier it changes nothing.
LIMIT requires MANAGES USERS and accepts either setting once, in either order.
Both limits default to zero, which disables them. `max_connections` is an unsigned 64-bit integer and `statements_per_sec` is at most 65536.
Lowering `max_connections` leaves existing connections open and refuses new logins until their count falls below the limit.
A rolling one-second statement window retains unexpired admissions when a rate limit is lowered.
The server allocates statement history as a user spends credits. If it cannot grow that history, the statement receives `BUSY reason=user_admission_memory` before execution and uses no credit.

CANCEL, KILL CONNECTION and ROLLBACK remain available when the statement limit is reached.

Limit refusals return `RATE_LIMITED` with `reason=max_connections` for login or `reason=statements_per_sec` for statements, and `retry_after_ms`. A statement refused at admission leaves its transaction unchanged.
Dropping and recreating a user does not transfer the old user's authenticated sessions to the new identity.
A login between HELLO and AUTH fails with AUTH_FAILED when its password's verifier is replaced or removed, when an unbound login gets REQUIRE CHANNEL BINDING, or when the user is dropped. ADD VERIFIER does not stop a login.
With the right password it fails with `reason=stale_login`, without counting a bad password, when the user's other verifier or the requirement of a bound login changed, or when the user was dropped after the proof was checked. Start again from HELLO.
An unconfirmed users-record replacement returns OUTCOME_UNKNOWN with `stage=users_record` and publishes the whole visible record.
After an unknown outcome, an unchanged retry succeeds only after the visible record is durable.
See [Protocol](../../protocol/transport-and-greeting.md) for authentication encoding.

## Arguments

- `user`: `[a-z_][a-z0-9_]*`, from 1 through 63 bytes.
- `verifier`: `SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>` with base64 parts, 4096 through 1000000 iterations, a salt of 16 through 256 bytes, and at most 512 bytes in all.
- `right`: READ, WRITE, or ADMIN on tables; ADMIN includes WRITE, and WRITE includes READ.
- `right` can also be MONITOR, BACKUP, or REPLICATION, server rights granted ON * only; see [Rights](../../USERS.md#rights).
- `table`: a valid table name, including one not yet created.
- `prefix*`: every table whose name starts with `prefix`, written without a space before `*`, including tables created later; `prefix` is `[a-z][a-z0-9_]*`, from 1 through 64 bytes.
- `*`: all tables, including tables created later.
- `MANAGES USERS`: permission to manage users, rights, and backups, and to list GRANT and REVOKE migrations.
- `REQUIRE CHANNEL BINDING`: the user logs in only with a login bound to its TLS connection; see [Channel binding](../../USERS.md#channel-binding).
- Conditional clauses: skip an existing or absent user without changing it; normal rights still apply.

## Returns

- CREATE, ALTER, DROP, GRANT, and REVOKE: `OK`.
- SHOW USERS returns records in user-name order. Each has `name`, `manages_users`, `requires_channel_binding`, `verifiers`, `grants`, and `server_rights`, in that order. `verifiers` is 1 or 2, `grants` maps exact names, `prefix*` and `*` to rights in name order, and `server_rights` lists held rights in MONITOR, BACKUP, REPLICATION order. The reply omits both LIMIT settings.

## Notes

You may change your own password without MANAGES USERS, including ADD VERIFIER and DROP OLD VERIFIER.
The last user who manages users cannot be dropped or lose that right.
Changes affect connections already logged in.
Passwords use their exact UTF-8 bytes, without normalization.
In a [replication group](../server/replication-group.md#take-writes-with-a-quorum) with synchronous writes these statements, except SHOW USERS, run on the leader and reach every member through the log.

GRANT and REVOKE apply comma-separated lists atomically.
REVOKE removes the named right and every higher right; revoking WRITE from ADMIN leaves READ.
Dropping a table removes its table-specific grants, while prefix and wildcard grants remain.

## Limits

The [verifier limits](#arguments) apply to both passwords. For login failure limits and address bans, see [Server flags](../../SERVER_FLAGS.md#connection-and-authentication).

[User and grant reference index](../USER_STATEMENTS.md)
