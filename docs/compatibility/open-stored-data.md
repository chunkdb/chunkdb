# Open stored data

The server checks a data directory's manifests, feature masks, geometry and owned metadata before serving it. Keep the manifests, version clocks, initialized markers and other required artifacts together. Table geometry is fixed. Use [backup and restore](../BACKUP.md) to move a complete data set. See [Storage format](../STORAGE_FORMAT.md) for the supported layouts.

New directories enable the registered baseline features. To inspect the recorded features of a directory before opening it, run `chunkdb_verify --data-dir PATH --features` with a verifier that understands the directory's format. See [Enable a feature](enable-a-feature.md) before opting in to a feature.
