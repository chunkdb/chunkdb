# Catalog decision failures

A failed sync of private staging can be retried with fresh files. A visible users-file replacement with uncertain durability reports `OUTCOME_UNKNOWN stage=users_record`. The next users change first persists the visible state in a fresh file. An unconfirmed migration or feature activation fences the catalog and requires writer restart. A named migration has one durable decision for all its steps and its completion record. A crash before the decision leaves the steps unapplied and the ledger unchanged. SHOW MIGRATIONS snapshots the caller's rights with the completed ledger and fails during pending recovery. After restart, retry the same name and text. It returns `skipped` if already recorded and keeps the original `applied` record.

Named migration decisions cover schema, slots, and grants on one table, or rights changes for one grant target. The server rejects data writes and steps naming different tables or grant targets before any migration decision.

With `catalog_revision`, the writer records an in-progress revision before a catalog change and persists the completed revision before publishing it to WATCH CATALOG. A crash with a surviving in-progress record advances the revision at startup. A failed revision record write must be repaired with a new write before the record can cover another change or publish a revision. Filesystem rollback and cold copies preserve the epoch, so reconnect without AFTER after either.

WATCH CATALOG waits for overlapping decisions to settle before publishing their combined delta. A namespace operation whose durability or final names are unresolved stays fenced, and snapshot pushes are marked `incomplete`. Recovery syncs the visible namespace and the feed publishes the settled inventory after the affected names have recovered.

APPLY CATALOG commits each table creation, rename, swap or drop at its ordinary DDL boundary. It excludes concurrent local name changes from reconciliation through position publication. The server syncs changed names before storing the upstream position in `chunkdb.follow` by atomic replace with file and directory sync. It returns that position after both syncs. Catalog progress pushes also store their position durably. After a process restart or an error following replacement, the exclusive writer syncs the directory before treating the recovered position as saved.

A crash or I/O failure can leave a prefix of the table changes visible at the previous applied position. Resume from that position and replay the event. The receiver matches by epoch, so it preserves tables already created or moved by that event. The receiver refuses further replay if it cannot read a valid position record.

Cross-table data commits through APPLY GROUP depend on an active commit-group owner and grouped WAL recovery. This build refuses APPLY GROUP before modifying any table.
