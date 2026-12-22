# Commit owner artifact I/O

This foundation supports [#136](https://github.com/chunkdb/chunkdb/issues/136), the [recovery owner](COMMIT_GROUP_RECOVERY.md) and the [checked owner formats](COMMIT_GROUP_OWNER_FORMAT.md).
It reads and stages exact immutable root, page, journal-inventory and ID-inventory objects, creates and appends journal generations, reads the fixed canonical owner root and can install the fixed generation-one INACTIVE canonical root.
It does not publish an ACTIVE or PENDING canonical owner root, activate grouping, install a pending plan or authorize a group from an object checksum.
The joined recovery pass admits typed coverage, retained groups, observations, completed replacement plans, restore provenance and history epochs through this layer. Canonical owner mutation requires its own publication and restart protocol.

## Scope and native directory ownership

The caller supplies the admitted manifest scope; persisted object references never supply paths.
The canonical root name is `chunkdb.groups.owner` and the object directory name is `chunkdb.groups.objects`.
Each immutable object has exactly the lowercase 64-character hexadecimal encoding of its complete raw SHA-256 as its name.
Temporary names use a reserved private prefix and one generated nonce, with exclusive creation and no overwrite or retry loop on collision.
Only the checked root, page, journal-inventory and ID-inventory kinds are supported by this foundation; other reference kinds refuse rather than becoming opaque admitted payloads.

Read-only opening follows a link at the root path itself once and pins the directory it reaches; every later component is opened relative to that pin without following links.
A writer additionally borrows an existing exclusive ProcessLock for its entire lifetime and verifies its admitted canonical directory, the pinned native root generation and the native identity of `root/.chunkdb.lock/writer.lock` against that lock.
The fixed `.chunkdb.lock` directory is itself opened relative to the pinned root with no-follow directory admission; matching a lock-file hard link under a different root is insufficient.
A lock for another directory, a missing lock, read-only access or an incompatible shared-writer context cannot create an artifact writer.
Every ProcessLock retains an actual root-directory native owner, opened through the path as given, following a link at the root itself once, before the lock directory is created; inode numbers without a retained owner cannot protect against directory deletion and reuse.
A root that cannot be opened as a directory leaves no lock directory.
Post-acquisition artifact admission binds the fixed lock child under that pinned root to the acquired native lock before an initialized artifact lease is reported.
The root owner is close-on-exec or noninheritable, receives failure cleanup and outlives artifact borrowers; request paths do not use it, and it makes no claim about existing heartbeat pathname races.
The caller retains the real lock until all artifact writers are destroyed; the foundation neither takes over nor releases that lock.

POSIX operations use pinned directory descriptors, `openat` with no-follow and close-on-exec flags, `fstat` regular-file checks and relative native publication names.
Root and object-directory opens require actual directories and refuse redirected child components.
Windows root opening uses BACKUP_SEMANTICS without OPEN_REPARSE_POINT, so a symlink, junction or mount point at the root is followed once, and refuses a result that is not a directory or still has reparse attributes.
Child directory and file opens use NtCreateFile with the pinned directory as RootDirectory, one fixed or digest-derived relative leaf and native no-reparse/type admission.
Object-directory handles deny delete sharing while a view uses them, and all publication remains relative to those exact native directory objects.
Child file handles allow read, write and delete sharing and validate the opened native regular-file object before reading.
Windows native identity comparisons use FileIdInfo's complete 128-bit file ID and 64-bit volume serial; unavailable identity capability refuses before writer namespace creation without a 64-bit fallback.
NtSetInformationFile performs no-replace publication from the exact temporary handle with a relative destination in its pinned directory.
These documented native OS entrypoints are resolved from the already loaded ntdll module and require no additional package or link dependency; unavailable capability refuses before mutation without a pathname fallback.
No final-path reconstruction or check after an outside write substitutes for handle-relative admission.
No operation follows a record-supplied path.
Objects, markers and the canonical root are never modified in place; the only file changed in place is a journal generation, appended through its pinned writer handle at an admitted end.

Hard links to plain regular files are allowed.
Reusing an immutable object only reads its existing native generation and proves exact bytes and typed context; it never truncates, changes permissions on or repairs that inode.
A canonical-root read pins the selected file generation across replacement and returns its measured digest and parsed syntax, not publication permission.
A root or object symlink, reparse point, directory, FIFO or other nonregular leaf refuses before body reads or writes.

## Object namespace initialization

The object directory has a fixed `.scope` marker containing the exact 512-byte INACTIVE generation-one root for its manifest scope.
This marker establishes only namespace ownership and is never a selected owner state or an ACTIVE authorization.
The marker's bytes, checksums, identities, role, inactive state and generation must all agree exactly before any digest-named object is opened for staging.
An existing incompatible marker refuses without changing its bytes, any object or any foreign file.

A writer can create the private object directory and sync its name, then exclusively publish and sync the marker and its directory before creating any digest-named object.
An existing exact marker is likewise synced through its opened native file generation and directory before this writer first treats the namespace as durably admitted.
An interrupted empty namespace can be completed only when its native admission finds no object or foreign entry; reserved unpublished marker temporaries can remain untouched.
A missing marker alongside any digest-named object or foreign entry is damage rather than permission to adopt that directory.
An INACTIVE selected root may coexist with an initialized namespace and unreferenced staged objects; those objects do not prove that grouped frames were authorized.
Readers never create or complete a namespace, and reading an INACTIVE canonical root does not require an object directory to exist.
The foundation does not collect unrelated objects or stale temporaries.

## Bounded exact-reference reads

A digest reference is validated for its kind and format extent before opening its derived leaf.
The opened native file is measured through that same handle, which remains owned until the read completes.
The reader first admits the exact fixed header, scope, kind, creating generation and byte bound, then allocates only its bounded complete root or page buffer.
The measured extent must equal both the reference and the complete checked declaration; short reads, appended bytes and a valid different same-length record all refuse.
Raw SHA-256 covers every byte including embedded checksums, and complete typed parsing follows before a result is returned.
A page additionally has its required tree kind and selecting-generation bound checked by the pure codec.
Parent-child, value payload, complete tree, journal, ID and group admission are not inferred from a successful page read.

A canonical-root reader uses the same fixed 512-byte admission and returns the actual raw reference with the parsed root.
INACTIVE, ACTIVE and PENDING syntax can be reported as facts, but this API cannot select one side of a pending plan, replay a group or serve a table through unadmitted references.
The admitted owner supplies the directory and table generation observation bracket before using these facts.

## Immutable staging and durability

Staging accepts typed root or page values, serializes them through the reviewed codec and computes their exact raw reference before changing the namespace.
An INACTIVE staging convenience constructs the fixed generation-one empty root itself, instead of accepting a caller's supposedly empty record.
Staging a syntactically valid ACTIVE root snapshot is still private object preparation and cannot replace the canonical root.

A new object is written through an exclusive owner-private temporary native handle in the admitted object directory.
The writer completes every byte, performs actual file durability on that handle and publishes the digest name without replacement while retaining exact native generation ownership.
It closes that file owner and then syncs the object directory before exposing a durable result.
Newly created directory names and the `.scope` marker receive their own parent-directory durability before objects can be staged.
macOS file sync preserves F_FULLFSYNC and only the existing unsupported-capability fallback; POSIX directory sync and Windows native file and directory sync preserve the established strict error contract.
The implementation reuses native durability helpers on the pinned handles rather than reopening a canonical path to sync another generation.
A small internal declaration can expose those existing native helpers without changing their bodies or ordinary call paths.

If the digest name already exists, the writer admits that exact object and returns the existing reference only after matching its length, digest, complete typed value and context.
Matching bytes and a visible name do not prove prior durability: this foundation always syncs that exact opened file generation and its directory before reporting durable reuse.
Windows writer-only marker, reuse and final-object opens request native read and write rights initially, admit that exact generation and fail closed if sync rights are unavailable.
Readers retain read-only rights, reuse never changes contents or permissions, and no canonical pathname is reopened to acquire sync rights.
A conflicting or redirected existing entry refuses without replacement.
Publication uncertainty records whether this invocation installed the immutable name; a directory-sync failure does not report a durable stage even if the new object is readable.
An exact later retry must re-admit and sync that name before returning success, so a prior failed directory sync cannot disappear as unrecorded debt.
A write, close, sync or publication failure can clean only its own unpublished native generation through a deletion operation that cannot remove a substituted file; otherwise it retains the uncertain name.
An already published immutable object remains available for checked reuse and is not deleted as cleanup after uncertainty.

POSIX publication retains the original temporary descriptor through final-name admission.
It checks the source name's current native binding before an exclusive relative rename or no-replace link, but that precheck alone grants no authority.
After publication it opens the digest leaf without following links and requires its native device and inode, complete extent, raw SHA-256 and typed value to agree with the still-open owned temporary generation before file and directory sync can report a durable result.
A substituted generation returns an error even when the substitute is a valid same-length record, and cannot supply a selected-root reference.
Any leftover entry is unselected namespace work requiring admitted recovery or collection, not an admitted object.
The foundation never unlinks a POSIX replacement based on a racy pathname identity check.
An exclusive rename consumes its original source name itself; a no-replace hard-link fallback retains its private source link for admitted collection rather than performing an unsafe name-based unlink.
On failure, uncertain private or digest names are retained without unlink or replacement, including a substituted sentinel; this API claims no atomic unlink-if-inode operation or protection against arbitrary same-user in-place mutation.

## Inventory objects

Journal inventories (kind 9) and ID inventories (kind 10) are digest-named objects in `chunkdb.groups.objects` and keep their native [CKGC and CKID encodings](COMMIT_GROUP_FORMAT.md#journal-header-and-certified-inventory) without an owner envelope.

The point verifier reads selected immutable seals from the same scoped namespace under their raw SHA-256 names. It checks the measured extent and native CKGR header before allocating the bounded record, checks the raw digest, and decodes the exact nested decision. The seal and object directory stay pinned until the verifier rechecks their native bindings. The selected group binds the nested decision digest independently of the seal digest.
A kind 9 reference must name exactly 128 bytes; a kind 10 reference must name between 164 bytes and the ID-inventory ceiling.
Both readers require the measured extent to equal the reference before any body read.
A kind 10 reader admits its 160-byte header against the expected journal context and requires the declared extent to equal the measured extent before allocating the complete buffer.
Both readers re-measure after the read, compare the raw SHA-256 and then parse the complete value; staging reuse and post-publication checks use the same reader.
The directory checkpoint preflight uses one format-bounded raw CKID buffer. It checks the complete CRC and canonical entry ordering, then visits one decoded entry and its original byte span at a time. Entry checks use the offset from the start of the object and the digest of that original span. The native handle stays open through the proof, and the checker reopens the selected name and compares the complete bytes again.

## Journal generations

Each journal generation is one file `chunkdb.groups.journal/<32 hex journal id>-<16 hex generation>` named from the admitted context, never from persisted text.
The directory needs no scope marker: each 64-byte CKGJ header binds the directory, journal and generation, and only an admitted inventory selects a generation.
Creation requires a writer and a context for the scope directory; it checks owner-only ACL capability, creates or opens the journal directory with write rights and syncs the root directory.
It writes the header through an exclusive `.journal-stage-<nonce>` temporary, syncs it and publishes it without replacement; an existing generation is refused and never adopted.
It then opens the final leaf with write rights, requires the same native object, a 64-byte extent and the exact header, syncs the leaf and then the journal directory.
The leaf name becomes durable only after that directory sync; a crash before it can leave no leaf.
A no-replace hard-link fallback leaves the stage link as a second name of the live generation, so later appends change both names; collection may unlink only that stage name, and a future repair must use a replacement inode when the link count is above one.
A returned file pins the journal directory and the leaf; on Windows the directory handle denies delete sharing while it lives.
A writable file appends only at an end it admitted itself: its own creation or appends, or a scan from disk with no tail.
A refused scan withdraws any end that the file admitted before it.
The scan that admits an append end takes no callback. Only the read-only recovery scan delivers provisional records to a visitor.
An append requires the measured extent to equal that end, admits the complete record against the directory and the group rules of the generation, and writes it without syncing; a separate sync makes it durable.
A failed write or sync fences that file object; only a fresh object whose scan from disk admits a new end can append again.
Read-only views open both handles without write rights and refuse append and sync.
The recovery journal scan and live membership join each open private scratch on their first indexed entry in the system temporary directory. POSIX unlinks the name before use, and Windows opens the file with delete-on-close. Scratch files are never selected by an owner root. Scratch I/O or validation failure refuses the observation.
The native rollback proof reader opens the canonical image and WAL relative to a pinned table and large-chunk directory without following redirects. It measures and validates a borrowed stream on the same handle, then rechecks the names, extents and proof digests before returning. The WAL stream exposes only the certified prefix to its parser.
For an empty anchor the reader rechecks image absence and reads the checked coordinate inventory and the one committed log prefix it selects for the member. It rechecks the inventory's full digest and the log's committed prefix digest on their pinned handles. It retains only the requested coordinate's history and leaves uncommitted bytes untouched.
Tail truncation is not implemented, so a generation with a tail above the cut cannot be appended to in this build.

## Canonical INACTIVE root

The installer writes only the fixed 512-byte generation-one INACTIVE root for the writer's scope and never accepts a caller's root.
If `chunkdb.groups.owner` exists, it must be exactly those bytes, else the call refuses without a change.
Otherwise it writes `.owner-root-<nonce>` exclusively in the root directory, syncs it and publishes it without replacement; an arrival during publication is admitted only when it is byte-identical.
In both cases it opens the final name with write rights, checks the exact bytes, syncs that file and then the root directory, because a visible matching name does not prove that an earlier installer finished its syncs.
A settle call performs the same admission and syncs for an existing root and refuses when the root is absent.
The root name becomes durable only after the root-directory sync.

## Publication boundary

This initial API exposes native I/O facts and durable private artifacts only.
It has no generic canonical-root write or compare-and-swap method accepting an arbitrary parsed CommitOwnerRoot.
Canonical INACTIVE installation must join the checked creation or ENABLE FEATURE decision, including its real manifest claim and exclusive writer ownership.
The fixed-bytes, no-replace INACTIVE installer is the primitive that creation and ENABLE FEATURE call through the [bootstrap](COMMIT_OWNER_BOOTSTRAP.md), after their decision is durable and before their manifest claims the feature; calling it outside that decision is forbidden by the [recovery owner rules](COMMIT_GROUP_RECOVERY.md).
ACTIVE or PENDING publication additionally requires fully admitted typed values, exact selected reference closure and complete replacement-plan authorization.
Canonical publication APIs cannot use an optional callback that declares an unchecked root safe.
Canonical publication requires the existing owner-transition and lifecycle ordering rules.
Grouping stays unused while complete directory recovery and those authorizations are absent.

## Failure checks

Tests preserve the exact canonical-root bytes and unrelated sentinels through every rejected stage and malformed read.
They exercise wrong scopes and roles, absent or conflicting namespace markers, object-directory aliases, reparse leaves, hard links, regular-file substitution and mismatching writer leases.
Replacing a renamed root at its old spelling with a hard link to its original writer lock must still refuse because the retained root generation differs; failed acquisition and borrower destruction must release their native resources.
A valid same-length different root or page under a claimed digest must fail the raw SHA binding independently of native format checksums.
Sparse oversized files refuse from measured extent or fixed-header admission before a complete buffer is allocated.
Native rename and replacement gates prove that reads stay on their opened generation and staging never follows a replaced directory name into foreign files.
An independent native-inode substitution gate replaces a synced POSIX temporary leaf before publication, then requires refusal, no durable reference, unchanged selected-root bytes and an untouched unrelated sentinel.
Crashes cover directory creation, marker file and name sync, object temporary write, file sync, no-replace publication and directory sync, with exact old or complete new immutable bytes afterward.
A first directory-sync failure followed by exact-object reuse must perform the required sync before reporting durability.
Inventory tests cover wrong kinds and lengths, a same-length different inventory under a claimed digest, a foreign expected context and sparse oversized ID inventories under an allocation guard.
Journal tests cover exact creation syncs, refused re-creation, arrivals and substitutions during publication, symlinked and redirected names, read-only refusal, stale ends, invalid records, appends after a tail and fencing after an injected sync failure.
Canonical-root tests cover installation, idempotent re-admission with fresh syncs, refusal of ACTIVE, foreign-scope and generation-two roots, identical and foreign arrivals and substitution.
Crash children stop after the stage, leaf and directory syncs of journal creation and the temporary, root and directory syncs of installation, then require an absent name or the exact bytes; they model a process crash, while sync order is checked by observer counts.
Journal append crash children stop after each decision and receipt append and sync, and after the inventory temporary, published file and directory syncs.
The journal file's post-sync observer drives both sync stops. Append stops and inventory staging check the number of journal syncs already completed.
Reopening against the original inventory finds only uncertified records beyond its original cut. A visible new inventory checks against the exact complete journal prefix and remains unselected under the canonical INACTIVE root.
The coordinator recovery-input case checks a journal append during the native scan and verifies refusal before WAL discovery. The same case checks a later change in extent and a byte-identical replacement of the journal generation. Failed journal writes have review coverage only.
Live-WAL discovery tests cover an append to an open WAL and, on POSIX, replacement of its canonical name during the scan. They also replace an already visited WAL while a later table is being scanned and require the final binding check to refuse it.
Isolated omission controls target no-follow and native type admission, digest and measured-length checks, namespace scope, correct writer ownership and publication ordering.
Pure identity checks distinguish equal low 64-bit IDs with different upper halves, and native Windows hard links and distinct files validate the full identity query.
Native and GCC focused tests precede platform CI, including actual Windows sharing and reparse behavior; no local speed measurements are involved.
