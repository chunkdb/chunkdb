# Platform requirements

Linux uses fdatasync for files where supported and fsync as needed, including for directories. Backup output files and pinned WAL generations use fsync. macOS requests F_FULLFSYNC and falls back to fsync for unsupported operations. Windows requires FlushFileBuffers, native file IDs for scoped syncs and directory-sync support. Required publication and sync failures are reported even in relaxed mode where the operation requires them.

On Windows a crash before guard publication leaves both names as they were. Startup finishes a surviving guard by table identity. An unresolved swap can fence both names. RECOVER TABLE on either name can finish a pending swap and reopen that name. Recover the second name separately or restart the writer.

A read-only or multi-process start refuses a pending swap or promotion. Read-only startup also refuses admission if a guarded table move changed the publication generation while it opened the catalog. `chunkdb_verify` inspects the files without repairing them and reports a retained guard as recovery pending or damaged.

Asynchronous replication supports durable single-table APPLY and manual promotion. Primary acknowledgements carry the primary's local durability guarantee. Synchronous quorum durability and automatic election are planned. See [Operations](../OPERATIONS.md), [Storage format](../STORAGE_FORMAT.md) and [Compatibility](../COMPATIBILITY.md).
