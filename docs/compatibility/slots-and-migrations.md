# Slot and migration compatibility

The [slot file header](../storage-format/feed-slots.md#feed-slots-and-archives) requires support for each recorded flag. Flag `0x2` marks multi-area slots, `0x4` marks partition records, and `0x8` marks channel filters. The partition flag stays set after it is first written. Clients check HELLO for `slot_partitions` before using PARTITIONS or PARTITION, and for `watch_channel` before using CHANNEL. Use a backup predating any feature or flag the target binary lacks. With `commit_groups`, a named table entry that is a symlink or junction refuses opening. Without that feature, the server skips such an entry with a warning.

Finish migration recovery before changing binaries. A pending multi-table migration requires a writer that understands [version 3 of the migration journal](../storage-format/named-migrations.md).
