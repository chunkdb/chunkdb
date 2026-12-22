# Write tag durability

A [write tag](../protocol/write-tags.md#write-tags) is covered by the WAL frame's header checksum and has the durability of the write or COMMIT it accompanies.
For a transaction, the first frame carries the tag and the transaction intent governs recovery of every frame. Recovery keeps the tag with the commit or removes it with the rolled-back frames.
Durable slots replay tags from their retained live and archived WALs across restart. Chunk images omit tags, and a backup preserves tags only in the WAL frames included in its state cut.
