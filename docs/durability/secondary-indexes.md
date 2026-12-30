# Secondary indexes

An index is derived from committed chunk state, so a lost or damaged index never loses data. Its definition is part of the table manifest.

CREATE INDEX builds in private files while writes are captured for the index. It syncs the finished index first and then the definition. A crash before the definition is in the table manifest discards the build at the next writer start, and you can submit CREATE INDEX again. If the definition survived, writer startup reconciles the index with the recovered chunks. A cancelled build has no durable definition.

In a replication group with synchronous writes every member builds the index before the log takes its definition. A crash before that leaves no index anywhere. A committed definition survives with the log, and a member that crashed finishes the change at its next start.

DROP INDEX syncs removal of the definition before it removes the index files. An interrupted cleanup finishes at the next writer start.

If the server cannot confirm that the definition change is durable, it fences the table and returns `OUTCOME_UNKNOWN stage=index_manifest`. RECOVER TABLE or a restart settles the definition. If the change is durable and the table cannot resume serving, the server fences the table and returns INTERNAL with `reason=index_ddl_committed`.

## Writes and checkpoints

Index entries follow the chunk write's decision. A write that recovery discards also loses its index entries, and a synced write supplies them even if the process exits before publishing them.

A multi-chunk COMMIT, area write or APPLY publishes all its index changes together before the chunk locks are released. A COMMIT that writes several tables does the same for all of them. Recovery settles the [transaction](transaction-inputs.md) before it opens any index.

A checkpoint syncs the ready indexes before it replaces the chunk's WAL with an image. FLUSH WAL syncs chunk WAL, from which recovery rebuilds index entries. A large write can sync part of an index before the chunk write is decided. That part becomes visible only after the decision.

An index publication can fail after the chunk write was acknowledged. The index then refuses later writes with INTERNAL and `reason=index_recovery_required` until RECOVER TABLE or a writer restart. The same failure in an index that is still being built stops only the build.

## Recovery and verification

The writer recovers the chunks first. It then compares the index with the recovered revisions, recomputes stale entries and rebuilds a missing or damaged index. If interrupted, the next start repeats the rebuild. If index recovery fails, the server fences that table and opens the others.

An indexed read on the writer that races with an indexed write returns BUSY with `reason=index_changed`. Retry the page. `reason=index_resource` means that file or cache resources are temporarily exhausted.

A read-only server uses an index only when its files cover every chunk revision it can read from disk, and it checks again when the files change. Otherwise the query scans if it allows that. It never writes index files.

Backups carry the definitions and omit index files. The writer rebuilds the indexes of a restored table. An [offline clock rebuild](../REBUILD_VERSION_CLOCK.md) also makes the next start rebuild them.

`chunkdb_verify --data-dir <path>` checks the index files against the recovered chunks. A missing index manifest gives the warning `secondary_index_missing`. A damaged manifest, a missing or damaged index file, or missing checkpoint coverage gives the error `secondary_index_invalid`. The verifier leaves the files unchanged.
