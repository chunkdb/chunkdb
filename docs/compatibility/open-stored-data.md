# Open stored data

The server checks a data directory's manifests, feature masks, geometry and owned metadata before serving it. Keep the manifests, version clocks, initialized markers and other required artifacts together. Table geometry is fixed. Use [backup and restore](../BACKUP.md) to move a complete data set. See [Storage format](../STORAGE_FORMAT.md) for the supported layouts.

| Unknown feature bit | What the server allows |
| --- | --- |
| `incompat` | Opening is refused, even if the feature's records are absent. |
| `ro_compat` | Only read-only opening. |
| `compat` | Opening is allowed. A writer that does not understand the extension can discard it. |

New directories enable the registered baseline features. Older layouts outside the supported format are rejected. To move their data, read it with a server that supports the source format and write it to 2.0 through a client. Users files of version 2 are supported and the next users change saves version 3. Earlier users files are refused.
