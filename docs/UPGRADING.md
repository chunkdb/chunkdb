# Upgrade to chunkdb 2.0

Chunkdb 2.0 rejects 1.x data directories and has no in-place conversion or restore for their files. Some development builds also wrote incompatible formats. Keep a copy of the source data and read it with a server that supports its format.

1. Stop writes to the source and keep it available for a consistent logical export. Read the tables and occupied coordinates through a client that supports the source server.
2. Start 2.0 with a separate, empty data directory. Recreate table schemas, users and grants. Choose a column type for the source block width as described below. Import each present block at its original coordinates, including blocks whose value is zero. Check the resulting tables before switching applications.
3. Switch applications and scripts to [CQL and protocol 3](PROTOCOL.md). Use clients that speak `HELLO 3` and authenticate with a user and password over SCRAM. Replace token flags and environment variables with the [2.0 authentication settings](SERVER_FLAGS.md#connection-and-authentication). Table statements name a table explicitly.
4. Read fresh chunk versions before issuing conditional writes and rebuild feed consumers from the new tables. The import creates new epochs and revisions.

## Map fixed-width blocks

For source widths of 1 through 65,535 bits, use a `bits(N)` column with the source width. For wider blocks, use `bytes(B) REQUIRED`, where `B = ceil(N / 8)` up to the [column limit](reference/tables/table-statements.md#limits) of 16,777,216 bytes. Split larger payloads across columns within the chunk budget. Keep the original bit width in the application. Pack each block into exactly `B` bytes, lowest bit first, with any unused high bits of the last byte set to zero. Send the bytes as a [binary parameter](protocol/parameters.md). Add a fixed-width block column such as `marker u1 DEFAULT 0` to satisfy the table's fixed-width requirement.

For one packed column, set `var_max_chunk_bytes` to at least `(B + 12) × blocks_per_chunk` for a full destination chunk. If the payload spans several columns, budget 12 bytes per stored variable-length value plus its payload. If the total exceeds 64 MiB (67,108,864 bytes), reduce the chunk dimensions while keeping block coordinates unchanged.

For example, a 65,536-bit block needs 8,192 bytes, and a full 2 × 1 chunk needs 16,408 bytes. Create the destination table:

```cql docs-check
CREATE TABLE wide_grid (marker u1 DEFAULT 0, packed bytes(8192) REQUIRED) CHUNK 2 x 1 WITH var_max_chunk_bytes = 16408
```

```output
OK
```

With `CHUNKDB_URI` set to the destination and `EXAMPLE_DIR` set to a writable directory, import two sample blocks and verify their bytes:

```sh docs-check-shell
dd if=/dev/zero of="$EXAMPLE_DIR/block.bin" bs=8192 count=1 2>/dev/null
printf '\001' | dd of="$EXAMPLE_DIR/block.bin" conv=notrunc 2>/dev/null
expected=$(od -An -v -tx1 "$EXAMPLE_DIR/block.bin" | tr -d '[:space:]')
for x in 0 1; do
  chunk-cli --uri "$CHUNKDB_URI" --in "$EXAMPLE_DIR/block.bin" "SET BLOCK $x 0 IN wide_grid packed = \$1" >/dev/null
  actual=$(chunk-cli --uri "$CHUNKDB_URI" "GET BLOCK $x 0 FROM wide_grid COLUMNS packed")
  test "$actual" = "packed = x'$expected'" || exit 1
done
printf 'Both blocks match.\n'
```

```output
Both blocks match.
```

See [Install](INSTALL.md), [Quick start](QUICK_START.md) and [Compatibility within 2.x](COMPATIBILITY.md).
