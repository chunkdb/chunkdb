# Versions and positions

Feed and scan positions are revisions ordered within a table epoch. A reported chunk version can be raised to the table's name floor after a swap, rename, or restore. Use it as an equality token with IF VERSION, which also detects changes to other blocks of the chunk. DESCRIBE reports the schema `version` and the completed commit `revision` as separate fields. A server started with `--read-only` reports a null revision frontier.
