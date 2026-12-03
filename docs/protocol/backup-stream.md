# Backup stream

BACKUP TO and BACKUP STREAM capture a common cut of the table data in a multi-table catalog. The directory reply and stream file still enumerate one epoch and revision per table.
For each table with `shared_durability_log`, the file inventory includes a materialized native WAL cut and its checked certificate. [Shared durability log](../storage-format/shared-durability-log.md)
Clients that validate the inventory's path names need to admit the shared durability artifacts. Use BACKUP TO when a stream client rejects these paths. [Backup stream file inventory](../storage-format/backup-stream-file.md)

Send `BACKUP STREAM\r\n` on an authenticated session (or after HELLO 3 with auth none) and wait for the complete reply before sending another request.
Admission and preparation failures use an ordinary error reply.
A success starts with `+BACKUP STREAM\r\n`. One or more nonempty bulk frames follow, each encoded as `$<decimal length>\r\n<payload>\r\n` with at most 65408 payload bytes.
The sequence ends with an empty bulk frame, `$0\r\n\r\n`. The nonempty payloads concatenate in order to form one [backup stream file](../storage-format/backup-stream-file.md#backup-stream-file).
The client must receive the terminator and validate the container before treating it as complete. Once it receives the terminator it may send the next request.

The statement timeout includes preparation and transfer up to admission of the terminal frame. CANCEL and statement timeout after the start line close the connection without a terminator if they win before terminal admission. KILL, peer close and server stop can also interrupt the transfer. Unexpected input before terminal admission closes the connection. The same rule applies while the server is cleaning up a failed stream before sending an error reply.
Each encoded buffer starts its output progress deadline when it is ready to send, after preparation or production of the next fragment. Successful writes renew that deadline while bytes remain. A stalled buffer closes the connection even after the terminal frame is admitted.
Use a separate connection for SHOW CONNECTIONS, CANCEL and KILL.
