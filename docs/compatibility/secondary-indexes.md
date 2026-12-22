# Secondary index compatibility

`ENABLE FEATURE 'secondary_indexes'` records incompatibility bit `0x1000` in the directory manifest. Binaries without the feature refuse the directory from that point, including after its last index is dropped. CREATE INDEX also records the bit in the affected table manifest. Tables with only fixed-width indexes use option 17. Tables with any prefix indexes use option 18. DROP INDEX switches back to option 17 when only fixed-width indexes remain and clears the table bit and index option when its last index is dropped.
