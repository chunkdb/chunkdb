# Rights by statement

Read [Users and rights](../../USERS.md#rights) first for how grants combine.

| Statement | Required right |
| --- | --- |
| GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, SCAN CHUNKS, AGGREGATE, EXPLAIN, DESCRIBE, WATCH table | READ on the table |
| SHOW TABLE STATS | READ on the table, or MONITOR |
| WATCH SLOT on a slot another user owns | READ on the table and ADMIN on `*` |
| SET BLOCK, DELETE BLOCK, SET CHUNK, SET CHUNKS, SET or DELETE over AREA or BLOCKS, MOVE | WRITE on the table |
| COPY | READ on the source table and WRITE on the target table |
| FLUSH WAL | WRITE or ADMIN on a table, a prefix or `*` |
| ALTER TABLE, DROP TABLE, RECOVER TABLE, PROMOTE TABLE, COMPACT TOMBSTONES, CREATE SLOT, DROP SLOT, CREATE INDEX, DROP INDEX | ADMIN on the table |
| CHECK TABLE | ADMIN on the table, or MONITOR |
| CREATE TABLE | ADMIN on the name, on a matching prefix or on `*`. WITH follower also needs REPLICATION. |
| ALTER TABLE ... RENAME TO | ADMIN on the table, and on the new name, a matching prefix or `*` |
| SWAP TABLES | ADMIN on both tables |
| MIGRATE | The rights of each step's statement |
| SHOW MIGRATIONS | None. A record is listed only when every step is within your rights. MANAGES USERS also shows who applied it. |
| SHOW TABLES | None. The reply lists the tables you have a right on. |
| SHOW SLOTS | None without ON. The reply lists the slots of tables you have a right on. SHOW SLOTS ON needs READ on that table. MONITOR lists the slots of every table. |
| SHOW CONNECTIONS | None for your own connections. MONITOR or ADMIN on `*` lists every connection. |
| CANCEL, KILL CONNECTION | None for your own connections. ADMIN on `*` controls any connection. A missing or unauthorized target returns false. |
| WATCH CATALOG | MONITOR or ADMIN on `*`. User records and slot owners also need MANAGES USERS. |
| SHOW METRICS, SHOW STATUS, SHOW REPLICATION GROUP, SHOW CLUSTER | MONITOR, or ADMIN on `*`. Only ADMIN on `*` gets `peer_secret_digests`. |
| RELOAD TLS, ENABLE FEATURE, ALTER REPLICATION GROUP, CREATE CLUSTER, CREATE RANGE MAP | ADMIN on `*` |
| SHOW RANGE MAP | READ on a table of the map, MONITOR, or ADMIN on `*` |
| WATCH table REPLICATION, APPLY, APPLY GROUP, APPLY CATALOG, SHOW APPLIED CATALOG | REPLICATION |
| BACKUP TO, BACKUP STREAM | BACKUP, or MANAGES USERS |
| RESTORE TABLE | MANAGES USERS, ADMIN on `*`, or BACKUP and ADMIN on the new name |
| CREATE USER, ALTER USER, DROP USER, SHOW USERS, GRANT, REVOKE | MANAGES USERS. You can change your own password without it. |
| PING, BEGIN, COMMIT, ROLLBACK, SHOW COMMIT, ACK, UNWATCH, WATCH AREA | None. COMMIT checks WRITE on the tables it writes again, and SHOW COMMIT finds only your own commits. |

Peers of a replication group use the [control statements](../../protocol/replication-group.md), which need the group's own admission.

## Refusals

A table you have no right on looks absent: a statement on it returns NO_TABLE.
CREATE TABLE, the new name of RENAME TO and RESTORE TABLE check the right on the name first, and can return PERMISSION_DENIED for a name that is absent.
Every other missing right returns PERMISSION_DENIED with `right` and `table`.

## Changes during a connection

A change of rights applies to open connections at once.
A right belongs to the table a statement uses. When another table takes the name while a statement starts, the right is checked again for that table.

A watch ends when its user loses the right it needs. The connection receives the error if its socket can take it, and closes.

| Watch | Ends with |
| --- | --- |
| A table or slot watch without READ on the table, or a watch of another user's slot without ADMIN on `*` | NO_TABLE reason=watch_access_lost |
| WATCH table REPLICATION without REPLICATION | PERMISSION_DENIED reason=watch_access_lost |
| WATCH CATALOG without MONITOR and ADMIN on `*`, or without MANAGES USERS when it shows users | PERMISSION_DENIED reason=watch_access_lost |
| Any watch of a dropped user | AUTH_REQUIRED reason=user_dropped |

Pushes not yet written to the socket are dropped.
An ACK that the server processes after the change is refused. One processed at the same moment can still be accepted.

A dropped user's other connections receive `AUTH_REQUIRED reason=user_dropped` on their next statement and close.
They never get the rights of a user created again under the same name, and cannot change its password.
A slot belongs to its owner's name. DROP USER leaves slots in place, so only ADMIN on `*` can attach to the slot of a dropped owner until a user of that name exists again.

[User and grant reference index](../USER_STATEMENTS.md)
