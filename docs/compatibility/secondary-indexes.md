# Secondary index compatibility

`ENABLE FEATURE 'secondary_indexes'` records incompatibility bit `0x1000` in the directory manifest. Older binaries refuse the directory from that point, including after its last index is dropped. CREATE INDEX also records the bit and option 17 in the affected table manifest so detached tables keep the same admission check. DROP INDEX clears the table bit and option when its last index is dropped.
