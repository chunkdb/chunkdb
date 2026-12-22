# Make earlier writes durable

```cql docs-check
CREATE TABLE world (kind u8) CHUNK 2 x 2
SET BLOCK 0 0 IN world kind = 1
FLUSH WAL
```

```output
OK
1
OK
```

A successful barrier protects its state through later checkpoints. Changing a table's durability mode flushes pending WAL batches before reopening it. Clean shutdown attempts barrier work on writable tables and logs failures. A barrier after restart cannot recover writes already lost in a crash. A successful slot TAKEOVER durably saves the previous watch's accepted ACK and closes its connection before replying.

For a standalone writer with a shared durability log, a native WAL barrier supplies the durability proof that maintenance records before retiring a segment. Explicit `FLUSH WAL` completes independently of physical segment deletion.

On a fenced table, orderly close, including RECOVER TABLE, attempts to append pending relaxed batches whose WALs can still accept them. It leaves unresolved WALs to recovery. If a batch is still pending after the final drain, the table leaves the snapshot generation open and reports the failure to a replacement writer during a reopen. A successful FLUSH WAL reply confirms that the barrier completed.

Barrier time grows with the files and directories written without sync since the preceding barrier. The server uses up to 16 sync threads per table and schedules table barriers on the shared maintenance pool. Above 65,536 tracked entries a table syncs the affected large-chunk directories and their files. Above 65,536 such directories it syncs the entire table. The first barrier after a server start or RECOVER TABLE also syncs the entire table, unless a slot pass already did, because an earlier process can have left readable writes unsynced. On Windows, checkpoint publication and WAL rollback that need the publication lock wait for the barrier's syncs.

FLUSH WAL waits for submitted table barriers even if one fails. An unknown outcome takes precedence over a definite error. A failed sync gives `OUTCOME_UNKNOWN stage=barrier_sync` with the affected table. WAL repair failure can report `stage=wal_append_repair`. A pre-sync error can be retried while the table is healthy. SWAP stops before exchanging the names if either participant's barrier fails and identifies the table if the barrier outcome is unknown.
