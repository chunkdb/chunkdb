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

A user can have two passwords for a while, so clients move to the new one while the old one still logs in. See [Rotate a password](reference/users/password-rotation.md).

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

MANAGES USERS permits user management, SHOW USERS, GRANT and REVOKE. It also permits backups and restores.
You can change your own password without it.

[Rights by statement](reference/users/rights.md) lists the right each statement needs, what a refusal looks like, and what happens to open connections and watches when rights change.
A change of rights applies to open connections at once. Dropping a user ends its connections. A changed password leaves open connections and watches as they are.

Replaying a migration needs the rights of the change it recorded. To replay migrations that drop tables, use ADMIN on `*`, because dropping a table removes its table-specific grants.

## Limit a user

A user can have a limit on open connections and on statements per second:

```cql
ALTER USER bot LIMIT max_connections = 4, statements_per_sec = 200
```

Zero, the default, turns a limit off. A login or statement over a limit returns `RATE_LIMITED` with `retry_after_ms`. See [User statements](reference/users/user-statements.md).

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

Passwords use exact UTF-8 bytes without normalization.
The last user with MANAGES USERS cannot lose that permission or be dropped.

`--auth none` disables user authentication and bypasses rights checks. User management, GRANT, REVOKE and SHOW USERS require `--auth scram` and return INVALID_ARGUMENT without a user registry.
Use `--auth none` only for local development.
For a forgotten password, follow [Reset a forgotten password](PASSWORD_RESET.md). If no administrator can log in, [set one](PASSWORD_RESET.md#set-an-administrator).
