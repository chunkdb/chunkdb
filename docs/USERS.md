# Users and rights

A user is a login identity with a password and rights on tables.
You can give a game client READ access while reserving WRITE for its server.

## First administrator

For a downloaded server, choose the first administrator and password before startup:

```sh
export CHUNKDB_ADMIN_USER=admin
export CHUNKDB_ADMIN_PASSWORD='choose-a-long-private-password'
./chunkdb_server --data-dir ./data --backup-dir ./backups
```

With the default `--auth scram`, a fresh native server needs both credentials. The first administrator receives MANAGES USERS and ADMIN on `*`. Later starts load saved users and ignore bootstrap settings. The [Docker](DOCKER.md) entrypoint generates a password on first start if you omit it.

Clients authenticate using SCRAM-SHA-256, which proves knowledge of a password without sending the password itself.
Use TLS when you need transport encryption; SCRAM does not encrypt queries or results.
On TLS, clients bind the login to the connection; see [Channel binding](#channel-binding).
You can change your own password through the CLI:

```sh
chunk-cli --uri "$CHUNKDB_URI" "ALTER USER admin PASSWORD"
```

The CLI prompts twice and computes the password verifier locally.
See [User statements](reference/users/user-statements.md) for creation, password files, and conditional forms.

## Rotate a password

A user can hold two verifiers, so clients move to a new password while the old one still logs in:

```cql
ALTER USER bot ADD VERIFIER $1
ALTER USER bot DROP OLD VERIFIER
```

Compute the new verifier with the salt and iteration count of the current one.
They are the `<iterations>:<salt>` part of the current verifier text, and a login as the user receives them as `i=` and `s=` in the SCRAM server-first message.
In chunkdb-js, `scramVerifier(password, { salt, iterations })` with the decoded salt bytes computes such a verifier.
chunk-cli PASSWORD forms and chunkdb-go `ComputeVerifier` pick a new salt, so their verifiers fit VERIFIER but not ADD VERIFIER.
After ADD VERIFIER both passwords log in.
Move every client to the new password, then run DROP OLD VERIFIER; from then on only the new password logs in.
Connections logged in with the old password stay open.
SHOW USERS reports `verifiers = 2` while a user has two, and the audit log records `change` on each `alter_user` line, so an added verifier stays visible.

## Rights

ADMIN includes WRITE, and WRITE includes READ.
Rights apply to whole tables, including grants naming tables not yet created.
A wildcard grant on `*` applies to every table, including future tables.
A prefix grant such as `GRANT ADMIN ON tenant1_* TO t1` applies to every table whose name starts with `tenant1_`, including `tenant1_` itself and future tables.
A user gets the highest right of its grants on the name, on matching prefixes and on `*`.
Dropping a table removes its specific grants; prefix and wildcard grants remain.
Renaming a table with ALTER TABLE ... RENAME TO moves its specific grants to the new name; a user with grants on both names keeps the higher right; prefix and wildcard grants stay as they are.
GRANT and REVOKE wait for a running DROP TABLE or RENAME TO, so each applies before or after it.

MONITOR, BACKUP and REPLICATION are server rights, granted with `ON *`, for example `GRANT MONITOR ON * TO metrics`.
They give no table rights and no user management.

MONITOR permits server status queries, WATCH CATALOG, listing every connection and inspecting every table with SHOW TABLE STATS, SHOW SLOTS and CHECK TABLE.

BACKUP permits BACKUP TO and BACKUP STREAM. It also permits RESTORE TABLE under a name the user has ADMIN on. A backup may hold any table, and the restored table falls under the grants that match its new name.

REPLICATION permits [WATCH table REPLICATION](reference/feed/watch-replication.md#watch-replication), [APPLY](reference/feed/apply.md#apply), [APPLY GROUP](reference/feed/apply.md#apply-group), [APPLY CATALOG](reference/feed/apply.md#apply-catalog), and SHOW APPLIED CATALOG. Creating a follower also requires the regular CREATE TABLE right.

| Statement | Required right |
| --- | --- |
| GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, SCAN CHUNKS, AGGREGATE, DESCRIBE, ordinary WATCH | READ on the table |
| SHOW TABLE STATS | READ on the table, or MONITOR |
| WATCH SLOT on a slot another user owns | READ on the table and ADMIN on `*` |
| SET BLOCK, DELETE BLOCK, SET CHUNK, SET CHUNKS, SET or DELETE over AREA or BLOCKS | WRITE on the table |
| ALTER TABLE, DROP TABLE, RECOVER TABLE, PROMOTE TABLE, COMPACT TOMBSTONES, CREATE SLOT, DROP SLOT, CREATE INDEX, DROP INDEX | ADMIN on the table |
| CREATE TABLE | ADMIN on the name, on a matching prefix or on `*`. WITH follower also needs REPLICATION |
| APPLY, APPLY GROUP | REPLICATION |
| REPLICATION HELLO, FETCH, VOTE and APPEND | [Roster credentials and a channel-bound login](protocol/replication-group.md) for admission, then an admitted peer session |
| WATCH table REPLICATION | REPLICATION on `*` for the life of the watch |
| SWAP TABLES | ADMIN on both tables |
| ALTER TABLE ... RENAME TO | ADMIN on the table, and on the new name, a matching prefix or `*` |
| SHOW METRICS, SHOW STATUS, SHOW REPLICATION GROUP | MONITOR, or ADMIN on `*` |
| WATCH CATALOG | MONITOR or ADMIN on `*`. User records and slot owners also need MANAGES USERS. |
| RELOAD TLS, ENABLE FEATURE, ALTER REPLICATION GROUP | ADMIN on `*` |
| FLUSH WAL | WRITE or ADMIN on a table, a prefix or `*` |
| SHOW TABLES | None; results include accessible tables only |
| SHOW SLOTS | None for an unscoped listing, which includes accessible tables only. SHOW SLOTS ON needs READ on that table. MONITOR can list slots on any table. |
| SHOW CONNECTIONS | None for your own connections. MONITOR or ADMIN on `*` lists every connection. |
| CANCEL, KILL CONNECTION | None for your own connections. ADMIN on `*` can control any connection. Missing or unauthorized targets return false. |
| APPLY CATALOG, SHOW APPLIED CATALOG | REPLICATION |
| SHOW MIGRATIONS | None. Every step of a returned record must be within your rights. MANAGES USERS also reveals who applied it. |
| ACK, UNWATCH, WATCH AREA | ACK requires a slot watch, UNWATCH an open watch, and WATCH AREA an ordinary table watch without a slot. |
| PING | None |
| User management, SHOW USERS, GRANT, REVOKE | MANAGES USERS |
| BACKUP TO, BACKUP STREAM | BACKUP, or MANAGES USERS |
| RESTORE TABLE | MANAGES USERS, ADMIN on `*`, or BACKUP and ADMIN on the new name |
| MIGRATE | The inner statement's rights |
| CHECK TABLE | ADMIN on the table, or MONITOR |

Changing your own password is the exception to the user-management requirement.
A table with no rights for your user appears absent with NO_TABLE in statements that require an existing table. CREATE TABLE, the destination of RENAME TO, and RESTORE TABLE check the right to use the name and can return PERMISSION_DENIED even when that name is absent.
Missing rights otherwise produce PERMISSION_DENIED.

Rights changes affect existing connections immediately. A right belongs to the table a statement uses: when another table takes the name while a statement starts, the right is checked again for that table.

Losing READ on a table or the wildcard ADMIN required for another user's slot ends that watch with best-effort `NO_TABLE reason=watch_access_lost`. A replication watch requires only REPLICATION on `*`. Losing it ends the watch with best-effort `PERMISSION_DENIED reason=watch_access_lost`. The connection closes in both cases.

Pushes not yet written to the socket are dropped; a push already partly written, or a socket that cannot take more, closes the connection without the error.
An ACK the server processes after the change is applied is refused; one processed at the same moment may still be accepted.
Dropping a user ends its connections: an open watch ends at once with a best-effort `AUTH_REQUIRED reason=user_dropped`, any other connection receives it on its next statement, and the connection closes.
Connections of a dropped user never get the rights of a user created again under the same name, nor change its password.
A slot belongs to the user named as its owner, matched by name; DROP USER leaves slots unchanged, so a dropped owner's slot can be attached only with ADMIN on `*` until a user of that name exists again.
Changing a user's password, by the user or an administrator, does not end that user's open connections or watches.

Migration replay checks current rights before returning `skipped` or `MIGRATION_MISMATCH`. A record outside those rights returns PERMISSION_DENIED. To replay migrations that drop tables, use ADMIN on `*` because dropping a table removes its exact grants.

## Channel binding

A login made over TLS can be bound to that connection.
A bound login fails when something between the client and the server ends TLS, even if the client accepted a wrong certificate.

The CLI binds SCRAM logins over `chunks://` by default.

To refuse logins that are not bound, start the server with `--auth-channel-binding require`, or require it for single users:

```cql
ALTER USER bot REQUIRE CHANNEL BINDING
```

Binding needs TLS that ends at the server: behind a load balancer that ends TLS, turn channel binding off in the client and do not require it.
An unbound login of a user that requires binding fails with the same AUTH_FAILED as a wrong password.
A user that requires binding cannot log in to a server without a `chunks://` listener, and a password reset keeps the requirement; start the server with TLS to log in and run `ALTER USER bot NO REQUIRE CHANNEL BINDING`.

## Password protection

Stored verifiers permit offline password guessing, so protect your data directory and backups.
The users file permits owner-only access: mode 0600 on Linux/macOS and a protected owner-only ACL on Windows.

A writer tightens existing users-file permissions at startup. A read-only server leaves them unchanged and logs a warning if others have access.

Failure to obtain operating-system randomness is an error.
Passwords use exact UTF-8 bytes without normalization.
The last user with MANAGES USERS cannot lose that permission or be dropped.

`--auth none` disables user authentication and bypasses rights checks. User management, GRANT, REVOKE and SHOW USERS require `--auth scram` and return INVALID_ARGUMENT without a user registry.
Use `--auth none` only for local development.
For a forgotten password, follow [Reset a forgotten password](PASSWORD_RESET.md).
