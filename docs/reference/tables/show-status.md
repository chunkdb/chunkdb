# SHOW STATUS

SHOW STATUS returns the server's state, the features its data directory and tables record, and the tables that are out of service.
It requires MONITOR or ADMIN on `*` and lists every table.

## Returns

A map with these keys in this order:

| Key | Value |
| --- | --- |
| `version` | The server version, equal to `server_version` in the HELLO reply. |
| `uptime_ms` | Milliseconds since the server started. |
| `read_only` | Whether the server was started with `--read-only`. |
| `directory` | The directory's features: `enabled`, `compat`, `ro_compat` and `incompat`. |
| `tables` | The tables whose features can be read. |
| `fenced` | The fenced tables whose features cannot be read, each with `name` and `reason`. |
| `activation_pending` | Whether a [feature activation](feature-activation.md) waits for a restart. |
| `archive` | WAL archiving, present only with `--archive-dir` or `--archive-command`. |
| `txn` | The ID of the last commit that wrote several tables or carried an [ID](../../protocol/request-ids.md). The key is absent before the first such commit. |
| `applied_catalog` | The saved [APPLY CATALOG](../feed/apply.md#apply-catalog) position `{epoch, revision}`, or null. |

`enabled` lists feature names. `compat`, `ro_compat` and `incompat` are the recorded [feature masks](../../storage-format/feature-flags.md) as integers.

## Tables

Each entry of `tables` has `name`, `state`, `reason`, `enabled`, `compat`, `ro_compat`, `incompat`, `role` (`primary` or `follower`) and `epoch`.

| State | Meaning |
| --- | --- |
| `ok` | The table serves. `reason` is null. |
| `fenced` | The table is out of service or refuses writes. `reason` says why. |
| `frozen` | The table is fenced after a durability failure and has a slot that is not lost. The durable `revision` of its slots stays where it was. |

[RECOVER TABLE](recovery.md) or a restart returns a fenced or frozen table to service.

SHOW STATUS returns INTERNAL while a migration or a feature activation needs a writer restart.

## Archive

| Key | Value |
| --- | --- |
| `mode` | `dir` or `command`. |
| `last_seal_ms` | The capture time of the last seal in Unix milliseconds, 0 before the first. |
| `last_txn` | The last transaction ID at that time, 0 before the first. Every table in `tables` has all commits through it. |
| `error` | The error of the last pass, or null after a successful one. |
| `staged_bytes` | Bytes that wait to ship, including results of request IDs. |
| `tables` | Maps with `name`, the seal's `revision` and `time_bound_ms`. |

A positive `time_bound_ms` certifies WAL commit times strictly below it. Zero means that the seal certifies only the revision.

[Table reference index](../TABLES.md)
