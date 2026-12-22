# Restore and resume

Restore keeps committed revisions and creates new table epochs with the backed-up epoch and cut as their immediate lineage. A parent position can continue only when the server can prove the required replay prefix, including an exact fork with no missing changes. A backup holds state at its cut. It excludes archived catch-up history. After a later crash or restart, the absence of chunk files cannot prove the prefix is complete. A watch without sufficient history receives resync with the lineage.

Restore marks a table's fork as ineligible for resume if an area selection discards chunk state or `SKIP DAMAGED` omitted chunks from that table. Consumers from the backed-up epoch must rebuild, even if they reached the backup cut before the restore. Opening the resulting manifest requires support for the partial-restore marker.


See [WAL archive compatibility](wal-archive.md) for archive restore and writer versions.
