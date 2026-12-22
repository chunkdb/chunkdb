# SET BLOCK write path (#138)

This is a source inventory for a small successful `SET BLOCK 1 1 IN world id=7`
that changes an existing fixed-width value on an already-loaded, populated
chunk. The framed example uses `id=$1` and an eight-byte little-endian u64
frame for the same column. The connection has completed HELLO, a worker
still owns it, the line fits in the existing input buffers, and
the chunk's coordinate node, WAL stream, and per-thread scratch are warm.
There is no open transaction, checkpoint due, statement timeout, watcher,
slot, standalone WAL archive, or configured logging in the base case.
The variations below cover the other transport, admission, and storage branches. Counts identify
operations in project code. Allocator growth, short-string storage,
reference-count implementation, libc buffering, clock implementations, and
kernel wakeups depend on the platform and runtime state. Shared and weak
pointer copies, locks, and drops can entail reference-count atomics even
where the source uses no explicit atomic.

## Socket, framing, and statement admission

| Step | Copies and heap | Lookups, synchronization, clocks, and native I/O |
| --- | --- | --- |
| Kept worker receives the next request | `recv` into a 4096-byte stack buffer followed by one append into `pending.bytes`. The string grows if required and compaction can move its unconsumed suffix. A buffered pipeline goes directly to parsing. | The bounded non-TLS POSIX receive checks `running_`, worker shortage, KILL, and the delivery hook. Socket timeouts and blocking mode use socket configuration calls on first use or handoff. The successful read has one `recv`, two read-hook loads and one monotonic receipt timestamp when starting the input deadline. Sources `src/server_connection.cpp:126–151,175–215`, `src/server_idle.cpp:268–329`, `src/request_framing.hpp:27–33,97–106`. |
| A worker has to poll | The worker reuses the poll descriptor vector. | Drain the wake channel with `recv` if readable and exchange its signal flag. Take the queue mutex to publish the wait and again to withdraw it. Sample running, KILL, and the hook around the poll and check the monotonic idle deadline before and after. One `poll` or `WSAPoll` per wait. Before the change, withdrawal took the queue mutex a second time when its scope ended, including after the explicit failure cleanup. Sources `src/server_connection.cpp:222–288`, `src/server_poller.cpp:98–142`. |
| Extract and plan the line | Copy the complete line once from the pending buffer into the connection's request string, which retains capacity while the worker keeps the connection. The verb and command scans and CR/LF trim use views. A bare literal has no frame-plan heap storage. | Validate the line bound and find LF. Reuse the receipt timestamp, or read the monotonic clock on first use for already-buffered input. Classify control commands and count lexical parameter occurrences, including on invalid input, so the stream can be drained correctly. Sources `src/request_framing.hpp:35–87`, `src/server_idle.cpp:332–372`, `src/engine.cpp:53,774–843`, `src/engine_cql.cpp:427,1664–1670`, `src/cql.cpp:1777–1795`, `src/protocol.cpp:24–35`. |
| Plan a framed SET BLOCK | Parse the CQL, allocate the frame limits vector, and copy the `Geometry` snapshot by value. The snapshot shares the block layout and copies any owned chunk-schema state. When cached syntax fits, one shared allocation owns the parse and its credit, and the existing names and assignment vector move into it. | Check user presence and visibility. Take one shared catalog lock for one table lookup and one table mutex acquisition for the geometry snapshot. Look up each parameter's column in the layout hash. Cached syntax uses a separate 16 MiB aggregate input reserve, charged by the retained assignment and value capacities, including owned names and PUBLISH data. Admission uses a relaxed load and CAS, and releases with a relaxed subtract. A full reserve leaves the line and frame plan intact and execution reparses the line. Execution resolves the schema under its own lease in either case. Sources `src/server_idle.hpp:104–108`, `src/engine_cql.cpp:1611–1705,1779–1844`, `include/chunkdb/byte_budget.hpp:18–25`, `src/table_catalog.cpp:1038–1040,1766–1770`, `include/chunkdb/geometry.hpp:91–105`, `src/chunk_layout.cpp:190–193`. |
| Decode frames | Allocate one decoder and, if needed, one parameter-vector buffer. The decoder reuses the previous vector on the connection and moves it back on completion. The connection releases capacities above eight after the reply. Each header and non-NULL terminator is inspected in the pending buffer. Copy each body once from pending bytes into its string, growing capacity only with bytes received. Move each body string into its optional entry. NULL skips the body and terminator. Before the change, every header and terminator was separately copied into a temporary string and the parameter vector reserved new storage. | The worker loads the data waiter count and takes payload credit. Credit allocation uses a separate credit object and shared control block, plus the budget mutex, then takes that mutex on release. A previously refused reservation can cause a wake-channel send. Parsing lengths uses `from_chars`. Before decoding available bytes for an authenticated frame, check its current deadline with the parse timestamp. A completed frame piece restarts its deadline from that timestamp. Sources `src/server_idle.cpp:377–483`, `src/request_framing.cpp:5–90`, `src/request_framing.hpp:60–77`, `src/server_credit.hpp:16–26,40–48`, `src/protocol.cpp:198–214`, `src/server_connection.cpp:97–98`. |
| Admit and publish the statement | `make_shared<StatementControl>` allocates once. The published record copies the short verb, and creates a temporary substring for it. | Admission without auth returns immediately. With auth, the live and rate atomics are loaded, and a configured rate limit takes the user mutex, rechecks those atomics and reads the monotonic clock. `Start` takes the statement mutex. Publication takes the record mutex and loads the delivery hook and KILL state. An enabled deadline can read the clock inside `Start` and registers under the I/O mutex with a vector growth opportunity and a poller wake. Sources `src/server_idle.cpp:458–517`, `src/engine.cpp:1107–1119`, `src/user_admission.cpp:195–217`, `src/statement_control.cpp:27–63`, `src/server_poller.cpp:81–95`. |

If the connection is owned by `IdleIo`, the readiness wait is
`epoll_wait`, `kevent`, `WSAPoll`, or `poll`. Ready and serve vectors can
grow. There is a token hash lookup when processing readiness and another
when serving it. The loop reads running and drains the wake flag, takes
monotonic samples for due work and the poll timeout, and takes the I/O
mutex for incoming work. It also takes the statement mutex for tracked
phase/queued-stop checks. Each serve samples KILL and the monotonic deadline
and a retained owner updates the poll registration and deadline heap.
The settle step used to sample the clock even for input and ready phases.
Only its reply-phase check needs that sample.
Sources `src/server_poller.cpp:98–111,187–263,265–323`,
`src/server_idle.cpp:522–550,940–962,1047–1130,1150–1218`,
`src/server_deadlines.hpp`.

On an I/O-owned request, line credit may be allocated under the general line
budget, then replaced with data line credit after classification. Framed
input queues a weak connection pointer, increments the data waiter count,
and releases the input deadline while waiting. Grant looks up the connection
through the weak pointer, allocates credit under the budget mutex, reads a
new monotonic timestamp, and decrements the waiter count. Ready work leaves
the poll registration, then the queue mutex covers dispatch and dequeue.
Dispatch copies shared pointers into the deque, samples running and delivery
hooks, stamps queue time, publishes shortage and pending-connection
metrics, and notifies the worker. The worker starts the control, takes the
lifecycle mutex to get the I/O owner, and takes the record mutex to publish
running. Deque blocks and the tracked-statement vector can allocate. Native
poll registration removal can call `epoll_ctl` or `kevent`.
Sources `src/server_idle.cpp:268–284,358–369,404–415,501–515,573–610,1023–1026`,
`src/server_connection.cpp:23–24,45–52,307–345`, `src/server.cpp:173–176,605–687`,
`src/metrics.cpp:153–155`. TLS replaces raw receive/send with
`SSL_read`/`SSL_write` and the library's own buffering and native I/O.
Partial TLS records and partial replies have separate progress deadline
timestamps. Sources `src/server_idle.cpp:287–327,612–657,771–787`.

## Engine and warm chunk

| Step | Copies and heap | Lookups, synchronization, clocks, and native I/O |
| --- | --- | --- |
| Start execution | Existing reply credit is reused. A worker without it allocates the credit object and shared control block. A short reply usually uses string inline storage. Backup and reply callbacks set up for execution have small captures. The backup callback is never invoked here. | The worker samples running, checks output credit, and sets a thread-local statement control and writer user view. The engine takes one monotonic start sample and checks user presence. With unchanged authenticated users this is one generation load. Changed users require the rights view and user map lookup. With no transaction the start/end transaction helpers return immediately. Sources `src/server_connection.cpp:45–83`, `src/server_idle.cpp:117–134`, `src/engine.cpp:331–441,484–497`, `src/engine_cql.cpp:3688–3711`. |
| Syntax and value conversion | Each parse has a token deque (map/block allocation and growth depend on the STL), owning lexer token strings, and a growing assignment vector. Quoted text and bits decode into a string and move out of the token. Hex uses the decoded hex token, a two-character temporary per pair and a growing bytes vector. Floating literals make a string for decimal conversion. A parameter occurrence inserts one allocating set node. A framed simple SET BLOCK used to repeat the full parse and all its allocations in execution. | The lexer scans words and numbers, the parser looks up parameter insertion positions and checks the last index for gaps. Keyword comparison and lowercase name validation use ASCII character comparisons. Expression syntax can rewind and run the expression parser and is outside the simple write fast path. Sources `src/cql.cpp:69–220,229–302,392–408,441–491,554–598,688–709,891–901,1234–1247,1762–1766`, `src/engine_cql.cpp:1846–1884`. |
| Authorize and lease | One decoded-assignment vector reserved to the number of assignments. Fixed numeric values are inline. Text, bytes and bits are copied into typed values when owned storage is needed. Numeric frames decode directly. When statement logging is configured, describing the write copies the table name. | Check cancellation and migration health. Auth adds a generation sample and one table-grant and one wildcard-grant map lookup plus prefix-grant iteration. The stable cached table name avoids the catalog lookup. On a miss the catalog supplies the table under its shared mutex. Lease checks cancellation again, loads migration health again, then increments the lease count and loads table state. Disk admission samples an atomic. Resolve each assignment name once in the leased layout's hash and use the resulting index to encode it. Sources `src/engine_cql.cpp:162–211,234–313,334–346,1181–1206,1235,1423–1431,1591–1609,1857–1884,2399–2439,3798–3802`, `src/users.cpp:225–241`, `src/table_catalog.cpp:1083–1108`, `include/chunkdb/migration_health.hpp:38–49`, `include/chunkdb/table_catalog.hpp:756–761`. |
| Encode and lock | Thread-local block-write vectors for given columns, encoded fixed edits and ranges can grow on wider writes. Numeric fixed values encode directly into that scratch. Text and bytes are validated and copied into their encoded byte vectors. | Load the durability fence, verify duplicate slots and validate values before accessing the chunk. Before the change the store looked each name up a second time after the engine copied it into an assignment. Take the large-chunk map mutex for one hash lookup and the selected container mutex for the regular-chunk hash lookup. Access tracking advances the shared tick and stores the chunk's tick. Take the chunk's exclusive lock and check cancellation. Its internal mutex protects the acquire and release of exclusive ownership. Chunk backlog checks return without a wait on this path. Sources `src/block_ops.cpp:413–453,544–638`, `src/chunk_cache.cpp:73–77,189–222,307–317,770–772`, `include/chunkdb/chunk_store.hpp:65–87,2489–2491`, `src/conditional_intent.cpp:534–537`, `src/statement_control.cpp:101–114,218–223`, `src/checkpoint.cpp:94–115,122–132`. |
| Prepare and stage the mutation | Save affected fixed and nullable bytes into the chunk's rollback scratch and copy to the thread-local staged after-image. Apply the typed edits to the staged bytes, then copy the staged ranges into the chunk once it has a version. Grow scratch only as needed. No-op writes return the current version before reservation or WAL. | Under the chunk lock, check the rollback range for changes, perform any CHECK constraints, set the feed producer bound, then reserve a revision. In an uncontended reserve the version clock has one SC load, one acquire load of its durable ceiling and one SC CAS. Prepare the coordinate by cached pointer and read its populated flag, then load the open-transaction count. The ordinary change reads wall time once and takes one relaxed commit-time load and CAS loop. A `DEFAULT COMMIT_TIME` write that reads it earlier reuses that timestamp. Sources `src/block_ops.cpp:130–159,1032–1222`, `src/chunk_coordinate_index.cpp:147–151,465–485`, `src/txn_history.hpp:90`, `src/version_clock.cpp:566–637`, `src/chunk_store.cpp:243–249`. |
| Stage WAL and commit | Reserve/resize the existing batch for the header, TLVs, records and CRCs. Copy changed spans and any emitted variable values from the chunk to the batch. The old fixed header had a separate vector allocation and a full 32-byte copy. The header now lands in its reserved batch bytes. | Frame construction calls `SlotWriteUser()`, which takes one acquire load of the slot-active flag per frame, including for relaxed writes that stay below the flush threshold. A subsequent flush does its own archive checks. Check cancellation at the irreversible decision under the statement mutex, then increment the chunk's ordinary counters. No additional clock or native file operation in staging. In no-timeout mode each earlier cancellation check is one acquire load of the stop flag. With a deadline those checks take the statement mutex and sample monotonic time. Sources `src/block_ops.cpp:182–195,1223–1260`, `src/wal_writer.cpp:86–148,231–249,282–328,338–375`, `src/statement_control.cpp:42–48,101–133,185–192`, `src/feed_slots.cpp:179–187`. |

The inactive feed still registers write ordering. The warmed producer lookup
is a thread-local vector scan. First use allocates a producer, can grow
that vector, and loads the hook and registry head before a CAS publishes it.
The guard checks the producer bound and loads the feed pointer, samples the
version clock and stores a lower bound before version reservation. It clears
the bound at scope exit and loads the completion-waiter count. If waiters
exist, it briefly takes their mutex and notifies them.
When a reservation reaches the durable ceiling, the producer advances an
older bound before waiting and signals the sender and completion waiters.
Sources `src/change_feed.cpp:186–196,221–225,1281–1310`.

With an ordinary or replication feed attached, the guard uses the same
producer from the store's registry. The old path searched that thread-local
list a second time and loaded the same producer bound again. Taking a capture node exchanges the
reclaim flag, loads and CAS-pops the recycled list, and releases that flag.
Growth allocates a node or grows its frame and byte vectors. Budget loads
and CAS charge the allocation, and pressure can take the feed mutex and
evict retained entries across the ordinary and replication histories.
Capture copies the user, block row and presence, applicable variable entries
and chunk columns, then the encoded WAL frame.
A chunk watcher selects a full preimage instead. The watcher count and
capture hook are atomic loads. Publication loads and CAS-pushes the incoming
list, clears the producer bound, checks completion waiters, and may exchange
the wake flag and notify the sender. Decoding and projection for both feeds
run asynchronously. Checkpoint maintenance uses its own publication bound.
Sources `src/change_feed.cpp:80–107,145–147,256–314,365–433,1313–1463`,
`src/change_feed.cpp:538–555`, `src/change_feed.hpp:327–343`.

## Durability and acknowledgement

| Branch | Work before the success reply |
| --- | --- |
| Relaxed below the group threshold | The frame stays staged in memory. With the checkpoint below its trigger, there is no WAL native I/O, WAL-stream lock or snapshot-generation publication on this request. |
| Relaxed at the group threshold | Execute the common flush below before replying. Mark the boundary not known durable and take the unsynced-set mutex. Convert/copy the filename to a string and hash/insert it. A newly tracked key can allocate a node or rehash; tracked swept directories can add a parent-path temporary and hash lookup under that mutex. First create also records the directory under the mutex. No required per-flush file or directory sync in this branch. Sources `src/block_ops.cpp:187–195`, `src/wal_writer.cpp:595–618`, `src/barrier.cpp:360–383`. |
| Fsync-WAL | Execute the common flush on each changed write. After append, open an additional descriptor for the sync. POSIX loads identity using `fstat`. Windows uses the name's handle and queries native file identity. The stack-owned sync registration takes the durability-state mutex on entry and exit, scans the active list and checks the fence atomic. The native sync is `fdatasync` on Linux, `F_FULLFSYNC` via `fcntl` on macOS, or `FlushFileBuffers` on Windows, followed by close. The existing POSIX platform fallbacks use `fsync` when the stronger platform call is unsupported as specified in the code. POSIX close formats the action string on error and loads its observer flag on every close. File sync observation also loads its flag. Each observer mutex is taken only if its flag is set. First create additionally syncs the parent directory. Sources `src/wal_writer.cpp:588–594,731–745`, `src/durability_io.cpp:72–98,183–238,253–268,453–471,542–557,564–596,785–829,890–897`. |

The common flush loads the durability fence and uses the warm stream's cached
file size as its rollback boundary. With standalone archiving off and
neither slots nor archive readers, `ArchiveRequired` loads both the
slot-active flag and the reader count.
The append delay test atomic is also loaded, including in builds with
failpoints compiled out. An open stream whose size cache has not
been filled invokes native file size inspection, and without a usable
stream the fallback is a path probe and a probe counter increment. For an
existing stream, the initialized atomic is loaded and the pool mutex covers
one stream hash lookup and LRU splice. The snapshot-generation guard scans
and pushes a thread-local stack that can grow. Begin and end each use a
fence, mapped counter load and CAS, with a counter increment on the first
odd/last even transition. Recording a coordinate takes the change-log mutex
and loads the cursor, stores four words, and publishes the cursor. These
mapped publications issue no explicit filesystem call. The append supplies
the batch buffer directly to `fwrite`/`fflush` on POSIX or `WriteFile` on
Windows. POSIX stdio can buffer and copy the bytes internally and issues the
underlying write when needed. Finally the batch flush counter increments and
the batch is cleared without freeing its capacity. For one uncontended
flush with no other generation writer, the common path has 18 explicit
atomic operations and two fences before and after this change. This totals
one fence-state load, two archive checks, one stream-initialization load,
two generation loads and two CAS operations, two generation-stat increments,
six coordinate-log operations, one append-delay load, and one flush-stat
increment. Fsync-WAL adds three atomic loads on POSIX for the sync fence,
descriptor close observer, and file sync observer. Windows adds the sync
fence and file sync observer loads.
Sources `src/wal_writer.cpp:377–414,517–618,658–675`, `src/feed_slots.cpp:305–311`,
`src/wal_stream_pool.cpp:130–171,237–274,351–366,705–716`,
`src/snapshot_generation.cpp:325–353,766–805,923–975`.

Standalone WAL archiving makes the archive predicate true without its
slot-active and reader-count loads. With standalone archiving off, an
active slot skips the reader-count load. When the predicate is true, the
prefix index parses only the new frame headers, allocates one revision map
node per frame and a candidate entry, takes the index mutex for the coordinate
lookup or insertion, then takes it again to merge the prepared nodes after
append. A slot's WAL user TLV copies the authenticated user bytes.
A first WAL open constructs or copies path strings, checks or prepares
the parent with the parent-cache mutex and hash, reserves and publishes
the pool slot under the pool mutex, allocates the stream and its platform
buffer, opens the file, allocates and writes the file header if needed,
and updates stream accounting atomics. These are additional to a warm
stream's append. Sources `src/feed_slots.cpp:179–181,305–311`,
`src/feed_prefix.cpp:147–195`, `src/wal_writer.cpp:132–136,535–537,658`,
`src/wal_stream_pool.cpp:38–47,84–106,197–223,295–342,368–485`.

After admission to the relaxed batch or success of the required WAL sync,
the writer publishes the chunk state while holding the chunk lock. The
warm coordinate path loads revision and population, stores the new
revision, loads its run pointer and loads/CAS-raises the run maximum.
Only population transitions take the index mutex and update its ordered
population set. A missing coordinate node also needs its mutex, index
insertion and node reservations. An open snapshot can allocate and copy
the old payload, presence and variable bytes into history. Checkpoint
eligibility checks counters, and a due checkpoint may enqueue background
work or run inline. These branches and version-clock range extension are
separate from the warmed base case. The version clock can acquire its
extension mutex and start a thread at the lead threshold, or wait at the
ceiling for durable reservation metadata. Sources
`src/block_ops.cpp:130–159,197–231,1250–1252`,
`src/chunk_coordinate_index.cpp:113–117,465–523`,
`src/checkpoint.cpp:62–88,134–163`, `src/version_clock.cpp:430–502,582–616`.

The function releases the chunk lock, then formats the revision as a RESP
integer or bignum directly from a stack character array into the reply
string. The previous encoder created a decimal `std::string` and appended
the prefix, decimal and terminator separately. The store lease decrements
the SC lease count and loads table state if it released the last lease.
The engine takes one monotonic end sample and makes four relaxed metric
increments. The worker completes the statement under its state and progress
mutexes, releases payload credit, samples KILL and takes the record mutex
to publish writing. One monotonic reply timestamp starts the output and
next idle deadlines. The response string is moved to the connection
and sent without an intermediate output buffer, with a single `send` for
this small plain reply and a delivery-hook load on either side. Reply
cleanup takes the record mutex, copies the session user into the record,
clears the verb and statement, checks KILL and loads the idle-delivery hook.
The worker destroys cached syntax immediately after execution. On a transport
rejection the reply scheduler destroys it before output, and close also
clears it. The cache's shared owner destroys the parse before returning credit.
Sources `src/block_ops.cpp:567–576`, `src/engine_cql.cpp:881–889`,
`src/protocol.cpp:99–106`, `src/table_catalog.cpp:259–262,1132–1139`,
`src/engine.cpp:608–619`, `src/metrics.cpp:102–130`,
`src/statement_control.cpp:135–149`, `src/server_connection.cpp:78–124`,
`src/server_idle.cpp:85–115,612–657,771–839`, `src/server_feed.cpp:876–885`.

## Before and after

Counts are for the changed operations and apply to both durability modes.
The framed example has one assignment and one non-NULL numeric parameter.
Deque allocation counts depend on the standard library. On a failpoint
build, attempting the cache allocation and executing from the cache each
add a hook-pointer load. If cache allocation fails, the reservation is
returned and execution reparses using the admitted frame plan.
Sources `src/engine_cql.cpp:1826–1843,1857–1873`.

| Operation | Before | After |
| --- | --- | --- |
| Parse a simple framed write | 2 parses, 2 assignment-vector allocations, 2 parameter-set node allocations, 2 token deques, and 0 cache-owner allocations | On a cache hit, 1 parse, 1 assignment-vector allocation, 1 parameter-set node allocation, 1 token deque, and 1 cache-owner allocation. The new budget adds 1 capacity walk, 1 load, 1 successful CAS and 1 release subtract without contention. On reserve refusal, 2 parses and 0 cache-owner allocations, with admission checking capacity and available bytes. `src/engine_cql.cpp:1641–1659,1826–1873` |
| Resolve assignment names | 2 execution lookups and 1 engine-to-store name copy per assignment | 1 execution lookup and 0 engine-to-store name copies. Framed admission still adds 1 lookup per parameter assignment. `src/engine_cql.cpp:1808–1819,2407–2424`, `src/block_ops.cpp:580–608` |
| Keyword and name handling in each example parse | 7 keyword lowercase temporaries, 2 name lowercase temporaries, 2 lexer-to-syntax name copies | 0 temporary lowercase strings and 0 owning name copies. Text and bits literals also go from 1 token-to-syntax owning copy to 0 per occurrence. `src/cql.cpp:441–491,554–572,1086–1088,1233–1246` |
| Frame header and terminator | 2 pending-buffer-to-string copies per non-NULL frame, 1 per NULL frame | 0 in both cases. The body copy stays at 1 for a non-NULL frame. `src/request_framing.cpp:27–89` |
| Parameter-vector storage | 1 allocation per kept framed request | 0 when reusing sufficient capacity of at most eight entries, 1 if new storage is needed. `src/request_framing.cpp:5–14`, `src/server_idle.cpp:420–426,802–806` |
| Fixed WAL header | 1 allocation and 1 full 32-byte copy per mutation frame | 0 temporary allocations and 0 full-header copies. `src/wal_writer.cpp:338–375` |
| Unsigned version reply | 1 temporary decimal string and 3 appends | 0 temporary strings and 1 append from the stack. `src/protocol.cpp:99–106` |
| Live feed producer | 2 thread-local producer lookups and 2 bound loads | 1 lookup and 1 bound load. Inactive-feed counts stay at 1 and 1. `src/change_feed.cpp:1281–1332` |
| Kept worker poll registration | 3 queue mutex acquisitions per registered wait iteration | 2 per iteration, including one withdrawal. `src/server_connection.cpp:237–287` |
| I/O owner settles an input or ready connection | 1 additional clock read per retained pass | 0 per retained pass. Reply-phase settle still reads the clock. `src/server_idle.cpp:1098–1104,1174–1179` |

## Boundaries and measurement

Variable-width input adds sorted edit comparison, indexed searches over the
encoded variable entries, growth of edit/undo/entry buffers and movement of
payload bytes while applying the update. These paths are in
`src/block_ops.cpp:599–630,1042–1060,1217–1219,1720–1738`,
`src/chunk_vars.cpp:140–164,233–280` and `src/schema.cpp:1096–1128`. CHECKs
can add a lazy plan and scratch and temporarily apply/restore the edited
bytes before the version is reserved. Request, commit and output clocks
have different time bases or boundaries. Cancellation checks remain at
admission, the lease, chunk-lock acquisition and the commit decision.
The syntax cache carries neither a grant nor a layout into execution.
The existing lease and stable layout are what make the resolved column
indices valid in the store.

In the kept plaintext case the shared request path reads the monotonic
clock four times for a complete receive, execution begin/end and reply
deadline. The mutation separately samples wall time once. Poll waits,
credit waits, partial I/O, logging and configured statement deadlines add
their own samples where shown above. Failpoint builds also run environment
lookups at the existing failure-injection sites and load the optional commit
clock hook. Sources `src/engine.cpp:526–578`, `src/chunk_store.cpp:243–249,298–337`,
`src/version_clock.cpp:572–576`, `src/wal_writer.cpp:385–402,551–608`.

The #138 performance gate still needs the paired Linux benchmark window.
Record before-and-after blocks/s, p50 and p99 for world, canvas and
simulation in relaxed and fsync-wal modes. Include the host, both builds,
run method, paired 95% confidence intervals, and a same-window baseline
noise floor. Include a contended pipelined `SET BLOCK ... id=$1` run to
exercise the shared syntax budget. The standard point-write fixture uses
inline literals when they fit the line limit (`bench/server_bench_lib.cpp:1266–1289`).
See [request I/O](REQUEST_IO.md) for the network work and
[performance history](../releases/PERFORMANCE_HISTORY.md) for prior runs.
