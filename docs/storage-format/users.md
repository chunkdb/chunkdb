# Users

`data_dir/chunkdb.users` is atomically replaced with file and directory sync:

1. `CKDU`, version `3:u32`, server secret (32 bytes), user count `u32`.
2. Each user stores these fields in order:

- Name length `u16` and name.
- Flags `u8`, with bit 0 representing MANAGES USERS, bit 1 REQUIRE CHANNEL BINDING, bit 2 MONITOR, bit 3 BACKUP and bit 4 REPLICATION.
- SCRAM iterations `u32` (4096 to 1000000), salt length `u16` (16 to 256), and salt.
- Stored key (32 bytes) and server key (32 bytes).
- Added verifier count `u8` (0 or 1), then the stored key and server key of each added verifier; it shares the salt and iterations above.
- Grant count `u32`.
3. Per grant: table-name length `u16` and name, right `u8` (1 READ, 2 WRITE, 3 ADMIN); `*` names all tables, and a name ending in `*` after a prefix names every table starting with that prefix.
4. After each user's grants: `max_connections:u64`, `statements_per_sec:u64`, little-endian. Zero disables a limit; the rate is at most 65536.
5. CRC32 over all preceding bytes, including the limits.

The file is at most 64 MiB: the writer refuses a larger one, and readers check the file size before they read it.

Before serialization or file replacement, the writer checks u16 name widths, salt lengths, u32 user/grant counts, SCRAM iterations (4096–1000000), known rights, the rate limit, and an added verifier with another salt or iteration count than the user's verifier, or with its keys. Invalid input leaves the existing file and directory metadata unchanged and does not create a new store.
Writer serialization orders users by name, then table grants by name, then prefix grants by prefix; decoding refuses duplicate users/grants/verifiers, more than one added verifier, unknown flags/rights/version, bad checksum, truncation, or trailing bytes.
Readers also accept version 2, which has the same limit fields but no added verifier count, no flag bits 2 through 4 and no prefix grants. The next users change writes version 3. Any other version is refused before permissions or bookkeeping change.
The log of a [replication group](replication-log.md#definition-entries) holds SHA-256 digests of the file. Every 2.x version therefore writes the same bytes for the same users, as far as version 3 can hold them.
The writer refuses a salt outside that range or a name over 65535 bytes instead of shortening it; decoding also refuses user and table names that CREATE USER and GRANT refuse.
Password verifiers contain no plaintext password; the secret derives unknown-user salts used by authentication and is the key of the [peer secret digests](../protocol/replication-group.md#digests-of-the-peer-secret). It never changes in a replication group.
The file is admitted independently of the catalog manifest, including standalone users stores.
