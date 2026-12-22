# Revision and mutation framing

The server follows these rules for every image and WAL frame. The [storage reference](../STORAGE_FORMAT.md) specifies the bytes; this page explains the invariants behind revision tokens and WAL frames.

## Persisted revisions

Images record the revision of the state they contain, and every WAL frame records its resulting revision.
Reload and restart adopt those revisions rather than allocating replacement versions.
The checked version clock durably reserves ranges before exposing tokens; DROP raises the directory version floor so recreating a table cannot reuse its tokens.
A valid initialized marker with missing or invalid clock bookkeeping refuses opening.
Simultaneous loss of marker and clock cannot establish whether earlier tokens were exposed.

## One mutation per frame

FRM2 carries the revision, commit time, typed metadata, record count and body size.
The header CRC includes offsets/length metadata and the frame CRC includes all record bytes.
Replay validates the whole frame before applying records; a multi-record SET CHUNK cannot recover only a prefix.
An image starts with `CHKIMAGE` and holds checked ordered sections. A WAL starts with `CHKWALOG`.

## Decisions spanning files

A conditional chunk write commits with its one WAL frame.
A transaction that writes one table persists all changed chunks' boundaries in a CKTI version 2 record. Its state byte is 0 for rollback and 1 for committed.
A transaction that writes several tables decides in the [directory slot](../storage-format/transaction-intents.md#cross-table-decisions), which starts with the CKTC transaction counter.
Recovery rolls back only uncommitted boundaries and retains committed WAL frames.
The snapshot-generation bracket prevents a read-only process from combining observations across a transition.
See [durability](../durability/failures.md) for errors whose outcome is unknown.
