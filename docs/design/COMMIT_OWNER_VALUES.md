# Checked commit owner values

These prerequisite formats implement typed ownership facts for [#136](https://github.com/chunkdb/chunkdb/issues/136) and the [selected owner closure](COMMIT_GROUP_RECOVERY.md).
They grant no native admission, recovery, serving, counter allocation or publication authority.
The native closure must admit every referenced source and cross-check owner references in both directions before the reference cut can govern reclamation.
ACTIVE and PENDING runtime admission remain refused until their complete recovery paths exist.

## Compatibility and common bounds

The existing 512-byte root, page layout, key encodings and 204-byte membership capsule remain unchanged.
The explicit additions are object kind 11 for owner edges, tree kind 4 for owner edges and tree kind 5 for nonzero observations.
Unknown discriminants refuse without a legacy interpretation.
Coverage, group, observation and edge values use the existing checked 64-byte CKGO header and final CRC32.
Each payload has a checked tag-specific extent, exact scope and positive creating generation no newer than its selecting owner generation.
Every unused union field and reserved byte is zero.
Each value is at most 64 KiB; native records referenced inside values retain their independent native bounds.

A set commitment contains a page reference, measured key count, measured owned bytes and complete-set SHA-256.
Its tree kind determines its canonical fixed-width key and typed leaf value.
The set digest hashes a domain-separated tree-kind prefix, every ordered key and exact value reference, then the measured count.
Empty sets still select a checked empty page and the canonical empty-set digest.
Member, observation and owner-edge sets each have a format-wide 256 MiB owned-metadata ceiling, independently of current session limits.
Owned bytes count the tree pages and directly referenced capsules, not native bodies referenced inside capsules.
A nonempty set selects a root of at least one leaf page and owns one leaf page and one value capsule per key; only member, observation and owner-edge trees take set commitments.
Counts, extents and sums cannot wrap, and a declared count never determines an allocation before physical bounds pass.

## Fixed native source locators

A journal-record locator contains its checked directory/journal/generation context, record offset, complete record length and complete raw SHA-256.
A seal locator contains its complete raw length and SHA-256 and has no journal context or record offset.
The discriminant determines the exact permitted fields and native record kind.
Decisions, seals and receipts retain their existing format-wide bounds and are streamed during native admission.
An immutable image or WAL-prefix locator similarly binds its exact native kind, complete owned extent and raw digest; the containing value supplies its original table epoch, dimensions and coordinate.
Names are derived by the native owner from these typed identities; no locator contains a filesystem path.
The raw SHA includes embedded checksums and does not replace native header, schema, content or source-generation admission.

## Coverage values

A coverage value contains its complete 41-byte coverage key, selected state kind, current producing revision/time/schema, typed artifact or retained proof, covered-member set commitment and optional producer membership fact.
Image and retained-empty states have nonzero current revision and schema and exact selected artifact identity.
Never-written state has no artifact, producer or producing identity; only zero observed memberships can bind such a selected state.
A producer is always a changed member, has the same coverage key and exactly matches the current producing identity.
An observed member cannot become a producer merely because its value is equal.
Covered historical membership retains its original producing identity rather than substituting the selected artifact's later revision.

A retained proof owns the exact 52-byte or 60-byte CKIX deleted record, dimensional CKIX header, checked CKII header and selected-entry context, original inventory length/SHA and committed record position.
Inactive dimensional padding is zero and all copied native checksums, epochs, coordinates, whole-record boundaries and producing fields agree.
Certificate creation first admits the complete original inventory/log context and actual selected deleted state.
Later owned-copy validation checks this self-contained checked certificate under its selecting owner and original schema context; it does not require an unavailable replaced CKII file.
The original inventory digest identifies the admitted creation context rather than claiming that a copied entry alone is a new complete-inventory admission.

Forgotten-empty state exposes no current producing identity or producer.
It owns the historical retained-empty proof and a checked deletion-floor context covering that historical revision.
The native closure additionally admits the table's nonregressing deletion floor; a later revision or floor alone never manufactures the historical proof.
Forgotten coverage cannot recreate a visible tombstone or coordinate entry.

## Retained group values and observations

A group value contains its exact group identity, original decision SHA, fixed tagged decision-or-seal locator and typed durability evidence.
It binds complete canonical member, owner-edge and required-observation set commitments.
The member set uses the existing 24-byte group/ordinal keys and unchanged membership capsules.
The observations tree uses those same key bytes with observation values, without repurposing membership payloads.
Each nonzero observed member requires exactly one observation capsule, zero observed members require none, and changed members require none.

An observation capsule contains its exact original observed membership fact and a tagged image, retained-empty or complete owned WAL-prefix proof.
Its revision and schema are nonzero and its group, decision SHA, ordinal, count, coverage key and producing fields bind the original decision.
A WAL-prefix proof additionally owns its exact durable image/retained-empty/never-written base and complete prefix digest/boundary.
Native admission checks the resulting producing identity after complete bounded prefix replay; a checksum-valid prefix alone does not establish that identity.
Observed zero identities have no capsule or invented file.

Durability evidence distinguishes an unsettled relaxed decision, an originally synced decision, a specific durability receipt and complete durable member coverage.
An originally synced claim requires that mode in the exact original decision.
A receipt binds its own exact source and original decision SHA.
Complete-coverage durability requires every changed and nonzero observed proof, not a numeric journal cut or a caller-provided success flag.
Pure consistency validation does not certify that any referenced byte is durable.

## Owner-edge keys and values

An owner-edge key has exactly 49 bytes: owner class u8 followed by a 48-byte canonical typed source key.
Ordinals in keys use most-significant-byte-first encoding; numeric payload fields remain little-endian.
Classes are distinct even when they retain the same group and coordinate.

| Class | Canonical source key after the class byte | Required checked source |
| --- | --- | --- |
| Current producer, 1 | Coverage key 41, seven zero bytes | Exact coverage value and changed target ordinal |
| Covered member, 2 | Coverage key 41, seven zero bytes | Exact coverage value, its committed covered set and target ordinal |
| Rollback anchor, 3 | Dependent group identity 16, source ordinal u64, 24 zero bytes | Exact dependent decision/member incarnation and bound earlier anchor |
| Feed history, 4 | Selected CKSL SHA 32, slot ordinal u64, eight zero bytes | Exact checked CKSL epoch/slot context and complete retained archive/group witness |
| Retained ID, 5 | Length-delimited principal/ID key SHA 32, 16 zero bytes | Exact selected CKID generation, entry extent and raw binding |
| Recovery transition, 6 | Plan/provenance SHA 32, participant ordinal u64, eight zero bytes | Exact checked replacement-plan or restore-provenance context |

## Recovery sources

Recovery inventory, replacement plan and restore provenance each use the 64-byte tag-1 CKGO envelope and the complete-record CRC32. Each complete object is at most 64 KiB. Counts are checked against measured payload bytes before reading entries.

- **Recovery inventory (12)** contains a u32 epoch count, then entries of epoch 16, native manifest length u64 and manifest SHA-256 32. Epochs are strictly increasing. A u32 transition count follows, then 48-byte references to replacement plans or restore provenance in strictly increasing digest order. At least one entry is required. History epochs require catalog scope. The tag-2 root supplies length and digest for the whole inventory.
- **Replacement plan (7)** contains previous and final root references, participant count u32 and four zero bytes. Each 193-byte participant binds group 16, decision SHA-256 32, original ordinal u64, 41-byte coverage key, and before and after coverage references, with a zero reference for an absent leaf. Participants are strictly ordered by group and ordinal. The envelope generation is the intervening PENDING generation. A completed selected plan binds all changed coverage keys and the exact old and final contexts. A participant's original member must be linked to at least one of its leaves. Zero participants require an unchanged coverage reference and a changed journal, ID inventory or reference cursor. Admission independently walks the ownership of both selected roots through their own certified journal and ID cuts.
- **Restore provenance (8)** contains backup marker length u64 and SHA-256 32, source directory, source group and destination group identities of 16 bytes each, source seal length u64 and SHA-256 32, destination decision SHA-256 32, source and destination transactions u64, and a 48-byte first witness-page reference. The zero reference represents an empty source member run.
- **Restore witness page (13)** contains first source ordinal u64, a 48-byte next-page reference, row count u32 and four zero bytes. A page has one or more 96-byte rows in source-ordinal order. Each row contains a destination ordinal u64, source manifest length u64 and SHA-256 32, and a 48-byte source coverage reference. Destination ordinal `UINT64_MAX` marks an omitted member. A zero observed identity has a zero coverage reference. Pages have the provenance generation, form a contiguous source run, and end with a zero next reference. Every destination ordinal occurs exactly once.

The native source marker, seal, manifest copies, coverage proof objects and image witnesses are stored by raw digest. The backup marker lists the seal, coverage proof objects and images under their digest-derived names and lists each source manifest under its managed table name or original history-only epoch. It checks their raw lengths and CRC32. Every nonzero source member has a coverage link to the exact seal member and a native image or retained-deletion witness in its original schema, including omitted source members. An omitted epoch can be present only as a history witness with no managed backup table cut.

Above the reference replay cut, the coordinator can resolve a CKGO observation capsule at `chunkdb.groups.objects/<decision SHA-256>-<decimal ordinal>.observation`. The name is derived from the raw checked decision and its ordinal. The envelope and membership fields check the same decision digest, group, ordinal, coordinate and producing identity. Admission pins the raw capsule bytes and validates its native proof. A publisher must make any such capsule required by a synced decision durable before certifying that decision.

Each transition participant ordinal requires one exact reverse edge in the selected local group. The selected edge must also match the source reference, generation and participant. A history-only epoch opens through its lower-case hex epoch in the history namespace. Its manifest supplies the checked geometry and schema, and exact artifact references are admitted through coverage and the native owner sources that name that epoch.

Each edge binds its complete target group identity and decision SHA, derived key and class-specific typed source incarnation.
Source locators and full target bindings are checked separately from the key hash.
A duplicate key or a colliding key with a different typed source is damage, never an overwrite or merged owner.
Native closure must prove every selected edge has its actual source and every actual source owner appears in the selected commitment.
The feed ordinal is the zero-based position in the serialized CKSL slot records. The record at that position must have the edge's slot name. The archive frame separately binds the target decision's member ordinal. Feed admission also checks the retained archive framing and group witnesses.
Transition/provenance admission depends on their complete checked payloads and original/destination mappings; unsupported native sources refuse.
No source reference may form a recursive raw-hash dependency on its selecting root or containing value.
The selected cut commits explicit acyclic edges, while newer admitted decisions and the current checked PENDING plan remain additional implicit owners until processed or completed.
Complete bidirectional ownership admission and reclamation cover both explicit and implicit sources; a group value alone is never the complete closure.
Pure edge parsing does not choose a pending side or certify a transition.

## Directory transaction counter

The counter is a separate fixed 96-byte CKTC/tag-1 native record at `chunkdb.groups.counter` under the directory or standalone store that owns the group root.
Its generation is independent of owner-root generations because counter reservation can precede later root publication.

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 4 | CKTC |
| 4 | 2 | Tag 1 |
| 6 | 1 | Owner role |
| 7 | 1 | Zero |
| 8 | 8 | Exact complete extent, 96 |
| 16 | 16 | Directory identity |
| 32 | 16 | Stable group-owner identity |
| 48 | 16 | Counter-owner identity |
| 64 | 8 | Positive counter-record generation |
| 72 | 8 | Exclusive reserved ceiling |
| 80 | 12 | Zero |
| 92 | 4 | CRC32 of bytes 0 through 91 |

All identities are nonzero, the role agrees with scope, and the exclusive ceiling starts at one.
Only positive values strictly below an admitted durable ceiling can have been exposed from its reserved range.
A successor preserves exact scope and counter owner, advances generation without wrapping and strictly increases the ceiling.
UINT64_MAX is the last representable exclusive ceiling, so exposing that value itself is impossible and further reservation refuses.
Restart discards unused reserved values instead of reusing a prior process's range.
The selecting owner binds this exact counter owner and a minimum ceiling; native admission also checks every retained exposed value against the actual reservation.
A merely present unselected counter record grants no range or publication authority.
Internal recovery reads the selected name through the pinned native owner directory and checks its exact extent, bytes, scope, identity and ceiling. It rechecks the native binding with the journal and WAL evidence. Counter creation, durable reservation and allocation remain native-owner responsibilities.

## Remaining native admission and tests

The [joined recovery pass](COMMIT_GROUP_COORDINATOR.md#recovery-inputs) consumes these values for managed checkpoints, rollback and feed edges, retained IDs and observations.
The internal recovery planner admits transition participants and history-only epochs through the checked source readers. Crash-safe installation and canonical owner publication remain separate steps.
No constructor ticket, writer permit or recovery capability can be constructed from these codec results.

Tests cover golden layouts, both dimensions and negative coordinates, every truncation cut, appended bytes, reserved fields, unknown kinds, checksums and wrong scope/generation/key bindings.
They distinguish observed from changed producers, zero from nonzero observations, retained from forgotten state, selected from merely present counters and every owner class.
Valid different same-length source records exercise raw digest and exact incarnation checks independently of checksum refusal.
Sparse oversized headers and allocation guards verify admission before complete-body allocation.
Every accepted single-byte change of each golden value re-encodes to exactly the accepted bytes.
Every targeted omitted production safeguard must compile and fail its regression assertion, followed by an independently rebuilt restored positive.
