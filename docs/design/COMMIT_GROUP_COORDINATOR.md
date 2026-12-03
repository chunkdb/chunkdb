# Commit group coordinator

This note covers the first slice of [#136](https://github.com/chunkdb/chunkdb/issues/136) on top of [artifact I/O](COMMIT_OWNER_ARTIFACT_IO.md) and the [recovery owner](COMMIT_GROUP_RECOVERY.md).
Commit groups stay inactive: creation and `ENABLE FEATURE` install only the generation-one INACTIVE root through the [bootstrap](COMMIT_OWNER_BOOTSTRAP.md), no server or tool path constructs the coordinator, and no path writes a canonical ACTIVE or PENDING root.
Write, replay and checkpoint paths do not call it.

## Ownership

The coordinator owns one owner root: a data directory, or the root of a standalone store.
A read-only coordinator only reads; a writer borrows the exclusive ProcessLock of that root, which must outlive it, and refuses a shared-writer context.
It has no internal mutex: its caller serializes it, and the owner-transition permit arrives with the first ACTIVE mutation.
A failed journal write or sync fences only that journal file object; a later object must re-admit the generation by a scan from disk before it appends, and a coordinator-level fence is still to come.

## Canonical owner

`ReadOwner` returns the canonical root as facts and refuses an INACTIVE root whose generation is not one, because only bootstrap creates INACTIVE and no successor transition yields it.
`InstallInactiveOwner` installs or re-syncs the fixed generation-one INACTIVE root without replacement.
Creation and `ENABLE FEATURE` reach the same fixed-bytes installer of artifact I/O through the [bootstrap](COMMIT_OWNER_BOOTSTRAP.md), before their manifest claims the feature; calling it on an existing directory outside that decision is forbidden, and the coordinator's own installer has no production caller.

## Activation candidate

`StageActivation` requires the exact generation-one INACTIVE canonical root and first re-syncs it and the root directory, because a visible root may come from an installer that failed before its syncs.
It then creates a journal generation with a fresh random nonzero journal identity and generation one, holding only its 64-byte header.
It stages an empty coverage page and an empty groups page of generation two, a generation-one journal inventory and a generation-one empty ID inventory that both certify the 64-byte header cut.
Last it stages a generation-two ACTIVE root object that names them, with that cut as its reference replay and a zero counter owner. The handover requires a zero counter owner. Counter creation and reservation come with publication.
Every selected object and its parent names are durable before the root object names them.
The canonical root never changes; the candidate is only a durable private object.
After a crash nothing is resumed: leftovers stay unselected and uncollected, and a new attempt uses a fresh journal identity.

## Handover check

`ValidateActivation` requires the canonical root to be exactly the generation-one INACTIVE root and the candidate's root object to read back as the candidate at generation two.
It checks the INACTIVE-to-ACTIVE successor rule, admits the selection and requires an empty journal and an empty ID inventory at the header cut.
It proves admission, not durability; durability comes from the syncs of staging.

## Selection admission

`AdmitSelection` checks an empty ACTIVE staging context. Canonical PENDING installation belongs to startup repair.
It reads both tree roots and requires empty trees. The joined recovery path checks nonempty selected trees and completed transition sources.
It reads the journal inventory, pins the journal generation it names, and requires an empty ID inventory for this selection path. Retained-ID ownership is admitted by the directory checkpoint preflight.
Before scanning, it reads the selected `chunkdb.groups.counter` from the pinned owner directory when the root names a counter owner. The checked CKTC record must match the root's scope and counter identity and meet its minimum ceiling. It scans the pinned journal against the ID and reference cursors. Every complete decision on either side of the cut must have zero transaction ID or a positive ID below the native counter's exclusive ceiling. It reopens and checks the native counter binding before returning.
Selection admission checks journal records and prefixes. Member reconciliation runs against the paired WAL observation.

## Recovery inputs

`DiscoverRecoveryInputs` requires a quiescent exclusive writer and the canonical ACTIVE root. It admits that root's selection while streaming the selected journal's decoded decisions and receipts with their offsets, extents, raw digests and whether each falls within the selected certified cut. It then streams managed live WAL frames and boundary facts under the same owner. The certified flag describes journal bytes only, including for a relaxed decision whose member durability still needs a separate proof.

The journal is measured and scanned through the same pinned handle. The coordinator checks its native journal directory and file identities, file timestamps, extent and full raw SHA-256 before and after that scan, then reopens the selected generation to recheck the binding after WAL enumeration. The binding also checks the complete prefix hashed by the scanner. `ValidateRecoveryInputs` repeats the root, selected cut, counter, journal and WAL binding checks before plan admission under the same quiescence. Callers discard all visitor results on any refusal, including a refusal after delivery.

The scan delivers one decoded record at a time. A private temporary radix index holds one leaf and at most one branch per decision, with lookups bounded by the 128-bit key width. The scan returns cut and boundary facts without storing the uncertified suffix or append state in memory.

`DiscoverRecoveryMembership` uses the same selected observation and temporary index machinery. It stores each decoded decision's exact members in a fixed-width ordinal run and records the decision and receipt offsets and certification separately. It verifies each discovered frame against the indexed changed member. An undecided group keeps only the ordinals and coordinates actually found, regardless of the count claimed by its frames. Disagreeing counts, repeated ordinals and more than one frame for the same undecided coordinate refuse discovery.

After the paired scan rechecks the native bindings, the membership pass streams the group facts and each decision member's live-frame status. It also exposes each undecided frame and its WAL boundary facts through the scan's private visitors. Membership facts carry no authority to apply or trim data. The planner must revalidate the inputs and admit rollback bases, certified prefixes, observations and coverage before selecting an outcome.

`VerifyRecoveryNativeProofs` checks a changed decision member's canonical rollback anchor and any declared certified pre-group WAL prefix. It uses the managed label from the caller's native inventory, or the standalone root, and matches the manifest scope, epoch and dimensions before deriving the chunk paths. Image anchors bind exact image bytes. Empty anchors require an absent image and use the committed coordinate-index selection. The coordinator rechecks the canonical owner around the read. The planner still needs to join these facts to the other sources and resolve any earlier GROUP frames before it can authorize replay or repair.

`FindRecoveryObservation` resolves one ordinal under the canonical ACTIVE root and exclusive quiescence. It follows the selected group path, validates both sets of pages and their ordered key and reference digests, and parses the requested member and capsule by exact native object length and SHA-256. It binds the selected membership to a certified journal decision within the selected reference replay cut or to the exact decision in a selected immutable seal. The seal is pinned and rechecked by native name and bytes. A different live journal decision with the same group identity causes refusal. It reopens the named journal and rechecks its binding and the canonical owner before returning. This point lookup scans the journal and the two sets for the requested group.

`VerifyRecoveryObservation` also checks the capsule's native source in the exact managed table epoch, or in the standalone root. It checks a canonical image's exact bytes, decoded state and producing identity. A retained-empty capsule owns its historical copy, whose native log header and record must match the admitted table geometry, schema history and producing identity. A replacement live index does not invalidate that copy.
For a WAL prefix, it replays over the selected base in private scratch and hashes the bytes read by replay. It checks the producing identity before schema projection, then rechecks the WAL name, extent and prefix digest. Empty bases require an absent canonical image, and a never-written base also checks the coordinate inventory. The routine refuses a selected conditional intent on the coordinate or a selected transaction intent on the table until ordinary intent recovery resolves it.
For a journal-backed observation, when replay first sees a GROUP frame, the verifier indexes the bound journal and managed live WALs in private scratch. A structural scan of the exact observation prefix supplies the first required groups. It follows each member's preceding group across managed table epochs and requires earlier certified decisions with admitted transaction IDs and only changed members with exact live frames. It checks any selected entry for each required group against the exact journal source, selected membership and any selected receipt. A selected seal or coverage-based durability proof refuses admission. In ascending decision order it joins the required members and their certified cuts by coordinate. The dependency proof replays each coordinate once through its last required member and compares certified digests at exact boundaries. The capsule's own replay resumes after every required coordinate passes and the live inventory is revalidated. A complete relaxed group without a certified receipt supplies recovered state only. The verifier requires dependency durability before each dependent certified synced decision or receipt and rechecks the selected counter, named journal and canonical owner. A sealed observation can use an ordinary WAL prefix. Sealed dependency ordering and retained owner edges require further admission.

`VerifyRecoveryCoverage` resolves one coordinate under the canonical ACTIVE root and exclusive quiescence. It returns no value for an absent leaf. It checks exact images, committed retained deletions, floor-bound forgotten states and never-written states, including image and tombstone overlap. It streams the covered set and checks each member and the optional producer against the selected group member, exact original decision and matching owner edge. When a leaf has group references, one checked journal scan puts decision locations in bounded scratch and subsequent lookups read only the requested decision records. Seals are rechecked on their pinned handles. The coordinator rechecks the selected journal and canonical owner before returning.

Point proofs still require an empty CKID inventory when they resolve a group. This applies to `VerifyRecoveryCoverage` for leaves with group references and to `FindRecoveryObservation` and `VerifyRecoveryObservation` for selected groups.

`VerifyRecoveryCoverageOwnership` checks links in both directions across the directory under one canonical ACTIVE root and exclusive quiescence. It walks the coverage and group trees, verifies selected member and edge set commitments, and checks every covered or producer edge against the selected coverage object and original member fields. The scratch join keeps memory bounded by the checked tree depth and fixed-size records. Whole-group durability, other owner edge sources and WAL replay still need planner admission.

`VerifyRecoveryCheckpointCoverage` combines that join with a native artifact check for every selected checkpoint. It resolves managed table names by the checked table epochs, then rechecks the table inventory and canonical owner before returning. One streamed journal index supplies the exact certified decisions and any selected receipts. A selected seal must contain the exact original decision and agree with any live decision of the same identity. Each group's selected member and capsule metadata must match that original decision. Each complete-coverage claim and each group retained by an ID without a certified journal decision needs a matched covered-member or producer edge for every nonzero member. A capsule alone cannot supply that proof.

The preflight admits the pinned CKID inventory's cursor with the journal scan even when the group tree is empty. It matches each canonical inventory entry to a distinct selected ID owner edge and validates the entry against the exact decision or seal. A matching certified journal decision must end within the ID cut, and a journal-sourced selection must also end within the reference cut. The scan tracks the latest certified group for each key through the ID cut in bounded scratch. If the index has a group for the entry's key, it must match the entry's group regardless of source. The complete group walk checks the full set commitments and counts ID edges, so it refuses any edge that was not matched by an inventory entry. It checks selected rollback edges against the dependent's native anchor and selected checkpoint producer. It checks selected feed edges against the native slot file, retained archive and exact member frame. It joins selected transition edges to their checked participants in both directions and uses the selected history inventory to resolve retired epochs by their original manifest.

`DiscoverRecoveryEvidence` combines that preflight with live membership. It indexes the decided members from the journal and selected seals, links matching checkpoints by ordinal, and verifies rollback anchors for the remaining changed members and members named by rollback edges. The native anchor is checked once per coordinate, and distinct certified cuts are compared with the running hash during live WAL discovery. For nonzero selected observations without checkpoint links it reads the capsule through the exact admitted object reference. One dependency work list schedules certified journal groups, and a checkpointed dependency can supply a missing member. The pass checks required observed members' capsules and replays each required coordinate once, followed by each capsule's own replay. Seal-backed dependencies obey surviving journal order. A dependency missing from the journal needs its exact frame in the prefix and complete checkpoint coverage. The pass retains a scratch index of the exact native proof bindings for final and pre-use revalidation alongside the owner, counter, journal and live WALs. It exposes the entries at the ID inventory cut and the exact member evidence, without reconstructing ID lookup state or authorizing a group outcome.

`AdmitRecoveryPlan` uses the same joined sources under exclusive quiescence. A complete group has its exact live changed members or checkpoint links and its required observations. A superseded group has checkpoint proof for all nonzero members and requires no group replay. An undecided group or a group with crash-shaped loss can be incomplete if no durable owner requires its survival. A membership conflict, interior gap, protected loss or cut through a certified prefix refuses the entire plan. The scratch work list follows later GROUP frames on each affected WAL and groups observing those prefixes, including groups that were otherwise complete. After closure, the planner checks replay through surviving members and through each retained rollback prefix. It emits the admitted outcomes, the replay flag on each changed member and the measured WAL lengths and keep boundaries. Journal and ID repair, cut installation and recovery restart are separate startup work.

## Verification

`chunkdb_verify --data-dir <path>` checks the canonical INACTIVE root of a catalog or standalone store whose manifest claims `commit_groups` before checking chunk artifacts.
It reports `chunkdb.groups.objects`, `chunkdb.groups.journal` and `chunkdb.groups.counter`, and any owner name in a catalog table, as the warning `group_owner_unclaimed`, because no INACTIVE owner selects them.
The internal `VerifyCommitGroupOwner` checks an owner for a supplied scope without changing files; nothing reaches it from the command line until an ACTIVE owner can exist.
A missing or invalid catalog root is the error `data_dir_manifest_invalid`.
A standalone store reports `group_owner_missing` for a missing root and `group_owner_invalid` for an unreadable, foreign or non-generation-one INACTIVE root.
An INACTIVE root gets no further checks, because staged objects and journal generations under it are not admitted.
A PENDING root is the warning `group_owner_pending`.
For an ACTIVE root, any refusal of the selection is the error `group_journal_invalid` at the journal leaf once the inventory names it, else at the object directory.
A tail above the cut is the warning `group_journal_tail`, and the info `group_journal` gives the generation, the certified bytes and the uncertified record count.
