#include "commit_group_coordinator.hpp"

#include <algorithm>
#include <stdexcept>
#include <string>
#include <utility>

#include "commit_group_scratch.hpp"
#include "process_lock.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

#ifdef CHUNKDB_FAILPOINTS
thread_local std::function<void()> observation_journal_recheck_observer;
#endif

[[noreturn]] void Fail(const std::string& reason) { throw std::runtime_error("commit group coordinator: " + reason); }

void RequireReservedTransaction(std::uint64_t txn, const CommitOwnerCounterProof& counter) {
    if (txn == 0U) return;
    if (counter.exclusive_ceiling == 0U) Fail("commit group transaction needs native transaction counter admission");
    if (txn >= counter.exclusive_ceiling) Fail("commit group transaction ID is outside the counter reservation");
}

bool WithinCut(const CommitJournalRecord& record, std::uint64_t cut) {
    return record.offset <= cut && record.bytes <= cut - record.offset;
}

CommitOwnerRoot Inactive(const CommitOwnerScope& scope) {
    CommitOwnerRoot root; root.scope = scope; return root;
}
CommitOwnerObjectRef InactiveReference(const CommitOwnerScope& scope) {
    const auto bytes = SerializeCommitOwnerRoot(Inactive(scope));
    return {CommitOwnerObjectKind::kRoot, bytes.size(), crypto::Sha256Of(bytes)};
}
CommitOwnerPage EmptyPage(const CommitOwnerScope& scope, CommitOwnerTreeKind tree, std::uint64_t generation) {
    CommitOwnerPage page; page.scope = scope; page.generation = generation; page.tree = tree; return page;
}

void BindOwnerDecision(const CommitOwnerGroupValue& group, const CommitOwnerMemberValue& member, const CommitOwnerMemberKey& key,
    const CommitGroupDecision& decision, const crypto::Sha256Digest& sha256) {
    const auto observed = std::count_if(decision.members.begin(), decision.members.end(), [](const auto& candidate) {
        return candidate.kind == CommitGroupMemberKind::kObserved && candidate.revision != 0U;
    });
    ValidateCommitOwnerGroupBinding(group, {decision.directory_id, decision.id, sha256,
        decision.durability, decision.members.size(), static_cast<std::uint64_t>(observed)});
    ValidateCommitOwnerMemberBinding(member, key, member.coverage, decision, sha256);
}

// Index exact record locations from one admitted scan. Only the requested
// decisions are decoded again, even when the coverage set exceeds memory.
class CoverageJournalRecords {
  public:
    struct Entry {
        CommitJournalRecord record{};
        bool certified = false;
    };

    explicit CoverageJournalRecords(const CommitGroupScratchIo& scratch)
        : records_(scratch), index_(records_), requests_(records_) {}

    void Add(const CommitJournalRecord& record, bool certified) {
        Index::Value bytes{};
        group_scratch::Store(bytes, 0U, record.offset);
        group_scratch::Store(bytes, 8U, record.bytes);
        std::copy(record.sha256.begin(), record.sha256.end(), bytes.begin() + 16);
        bytes.back() = certified ? 1U : 0U;
        index_.Put(Key(record.group, record.kind), bytes);
    }

    std::optional<Entry> Find(const CommitGroupId& group, CommitRecordKind kind) const {
        const auto bytes = index_.Find(Key(group, kind));
        if (!bytes) return {};
        Entry entry{{group_scratch::Load<std::uint64_t>(*bytes, 0U), group_scratch::Load<std::uint64_t>(*bytes, 8U),
            kind, group, {}}, bytes->back() != 0U};
        std::copy_n(bytes->begin() + 16, entry.record.sha256.size(), entry.record.sha256.begin());
        return entry;
    }

    void AddRequest(const CommitRequestBinding& request, const CommitGroupId& group) {
        // The journal visitor receives decisions in increasing byte order.
        requests_.Put(CommitOwnerIdKey(request.user, request.id), group);
    }

    std::optional<CommitGroupId> LatestRequest(const CommitIdEntry& entry) const {
        return requests_.Find(CommitOwnerIdKey(entry.user, entry.id));
    }

  private:
    using Index = group_scratch::Index<CommitGroupId{}.size() + 1U, 2U * sizeof(std::uint64_t) + crypto::Sha256Digest{}.size() + 1U>;
    static Index::Key Key(const CommitGroupId& group, CommitRecordKind kind) {
        Index::Key key{};
        std::copy(group.begin(), group.end(), key.begin());
        key.back() = static_cast<std::uint8_t>(kind);
        return key;
    }
    group_scratch::Records records_;
    Index index_;
    group_scratch::Index<crypto::Sha256Digest{}.size(), CommitGroupId{}.size()> requests_;
};

}  // namespace

#ifdef CHUNKDB_FAILPOINTS
void SetRecoveryObservationJournalRecheckObserverForTests(std::function<void()> observer) {
    observation_journal_recheck_observer = std::move(observer);
}
#endif

CommitGroupCoordinator::CommitGroupCoordinator(const std::filesystem::path& directory, const CommitOwnerScope& scope)
    : scope_(scope), writable_(false), io_(directory, scope) {}

CommitGroupCoordinator::CommitGroupCoordinator(const std::filesystem::path& directory, const CommitOwnerScope& scope,
    const ProcessLock& lock, bool allow_multiple_processes)
    : scope_(scope), writable_(true), io_(directory, scope, lock, allow_multiple_processes) {}

std::optional<CommitOwnerRootArtifact> CommitGroupCoordinator::ReadOwner() const {
    auto owner = io_.ReadCanonicalRoot();
    // Only bootstrap creates INACTIVE, and no successor transition yields it.
    if (owner && owner->value.state == CommitOwnerState::kInactive && owner->value.generation != 1U)
        Fail("INACTIVE owner root generation is not one");
    return owner;
}

CommitGroupSelection CommitGroupCoordinator::AdmitSelection(const CommitOwnerRoot& root) const {
    return AdmitSelection(root, {}, nullptr);
}

CommitGroupSelection CommitGroupCoordinator::AdmitSelection(const CommitOwnerRoot& root,
    const CommitJournalVisitor& visit, crypto::Sha256Digest* binding) const {
    if (root.scope != scope_) Fail("owner root names another scope");
    if (root.state == CommitOwnerState::kPending) Fail("pending owner replacement is not admitted by this build");
    if (root.state != CommitOwnerState::kActive) Fail("owner root has no selections");
    if (root.recovery_inventory != CommitOwnerObjectRef{}) Fail("recovery inventory requires joined admission");
    // Point proofs cannot admit the complete coverage and owner reference closure.
    for (const auto tree : {CommitOwnerTreeKind::kCoverage, CommitOwnerTreeKind::kGroups}) {
        const auto& reference = tree == CommitOwnerTreeKind::kCoverage ? root.coverage_tree : root.group_tree;
        const auto page = io_.ReadPage(reference, tree, root.generation);
        ValidateCommitOwnerRootPage(root, tree, page.value, page.reference);
        if (page.value.node != CommitOwnerNodeKind::kEmpty) Fail("nonempty owner trees are not admitted by this build");
    }
    return AdmitJournalSelection(root, visit, binding);
}

CommitGroupSelection CommitGroupCoordinator::AdmitJournalSelection(const CommitOwnerRoot& root,
    const CommitJournalVisitor& visit, crypto::Sha256Digest* binding, const CommitIdInventoryHeader* checkpoint_ids,
    bool historical) const {
    CommitGroupSelection selection{io_.ReadJournalInventory(root.journal_inventory), {}, {}};
    selection.counter = io_.ReadCounter(root);
    const auto& context = selection.journal.value.context;
    // The named generation stays pinned while both cursors are admitted.
    auto journal = io_.OpenJournalReadOnly(context);
    if (binding) *binding = journal.ReadBinding();
    selection.ids = checkpoint_ids ? *checkpoint_ids : io_.ReadIdInventory(root.id_inventory, context).header;
    // The checkpoint preflight checks each selected entry and owner edge
    // while its native inventory is pinned. Other callers require emptiness.
    if (!checkpoint_ids && selection.ids.entry_count != 0U) Fail("retained ID entries are not admitted by this build");
    const std::uint64_t cursors[] = {selection.ids.replay.bytes, root.reference_replay.bytes};
    selection.scan = journal.ScanForRecovery(selection.journal.value, cursors,
        [&](const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
            if (const auto* decision = std::get_if<CommitGroupDecision>(&value))
                RequireReservedTransaction(decision->txn, selection.counter);
            if (visit) visit(record, certified, value);
        }, binding != nullptr, historical);
    if (binding && journal.ReadBinding(historical ? nullptr : &selection.scan) != *binding)
        Fail("native journal changed during admission");
    ValidateCommitOwnerSelections(root, {selection.journal.reference, selection.journal.value, selection.scan.certified,
        root.id_inventory, selection.ids, selection.scan.cursors[0], selection.scan.cursors[1]});
    RecheckCounter(root, selection.counter);
    return selection;
}

void CommitGroupCoordinator::RecheckCounter(const CommitOwnerRoot& root, const CommitOwnerCounterProof& expected) const {
    if (io_.ReadCounter(root) != expected) Fail("selected counter changed during recovery admission");
}

CommitGroupLiveWalInventory CommitGroupCoordinator::DiscoverLiveWals(const CommitGroupWalFrameVisitor& visit_frame,
    const CommitGroupLiveWalVisitor& visit_wal, const CommitGroupLiveTableVisitor& visit_table) const {
    if (!writable_) Fail("live WAL discovery requires the exclusive writer");
    if (!visit_frame || !visit_wal) throw std::invalid_argument("live WAL discovery requires both visitors");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive) Fail("live WAL discovery requires an ACTIVE owner");
    const CommitGroupLiveWalInventory inventory{owner->reference, io_.ReadLiveWalBindings(visit_frame, visit_wal, visit_table)};
    ValidateLiveWalInventory(inventory);
    return inventory;
}

void CommitGroupCoordinator::ValidateLiveWalInventory(const CommitGroupLiveWalInventory& inventory) const {
    if (!writable_) Fail("live WAL inventory validation requires the exclusive writer");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive || owner->reference != inventory.owner)
        Fail("canonical owner changed during live WAL discovery");
    if (io_.ReadLiveWalBindings({}, {}, {}, {}, inventory.includes_history ? &owner->value : nullptr) != inventory.bindings)
        Fail("native bindings or extents changed during live WAL discovery");
    const auto current = ReadOwner();
    if (!current || current->reference != inventory.owner) Fail("canonical owner changed during live WAL discovery");
}

CommitGroupRecoveryInputs CommitGroupCoordinator::DiscoverRecoveryInputs(const CommitJournalVisitor& visit_record,
    const CommitGroupWalFrameVisitor& visit_frame, const CommitGroupLiveWalVisitor& visit_wal) const {
    if (!writable_) Fail("recovery input discovery requires the exclusive writer");
    if (!visit_record || !visit_frame || !visit_wal) throw std::invalid_argument("recovery input discovery requires all visitors");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive) Fail("recovery input discovery requires an ACTIVE owner");

    CommitGroupRecoveryInputs inputs;
    {
        const auto selection = AdmitSelection(owner->value, visit_record, &inputs.journal_binding);
        inputs.journal_certified = selection.scan.certified.cut;
        inputs.journal_complete_bytes = selection.scan.complete_bytes;
        inputs.journal_measured_bytes = selection.scan.measured_bytes;
        inputs.counter = selection.counter;
    }
    inputs.wals = {owner->reference, io_.ReadLiveWalBindings(visit_frame, visit_wal)};
    ValidateRecoveryInputs(inputs);
    return inputs;
}

void CommitGroupCoordinator::ValidateRecoveryInputs(const CommitGroupRecoveryInputs& inputs) const {
    ValidateLiveWalInventory(inputs.wals);
    const auto owner = ReadOwner();
    if (!owner || owner->reference != inputs.wals.owner) Fail("canonical owner changed during recovery input discovery");
    const auto inventory = io_.ReadJournalInventory(owner->value.journal_inventory);
    if (inventory.value.certified != inputs.journal_certified ||
        io_.OpenJournalReadOnly(inventory.value.context).ReadBinding() != inputs.journal_binding)
        Fail("selected journal changed during recovery input discovery");
    RecheckCounter(owner->value, inputs.counter);
    if (inputs.native_proofs) io_.ValidateRecoveryProofBindings(*inputs.native_proofs);
    const auto current = ReadOwner();
    if (!current || current->reference != inputs.wals.owner) Fail("canonical owner changed during recovery input discovery");
}

CommitGroupRecoveryNativeProofs CommitGroupCoordinator::VerifyRecoveryNativeProofs(
    std::string_view table, const CommitGroupMember& member) const {
    if (!writable_) Fail("recovery proof verification requires the exclusive writer");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive) Fail("recovery proof verification requires an ACTIVE owner");
    const auto proofs = io_.ReadRecoveryNativeProofs(table, member);
    const auto current = ReadOwner();
    if (!current || current->reference != owner->reference) Fail("canonical owner changed during recovery proof verification");
    return proofs;
}

std::optional<CommitOwnerObservation> CommitGroupCoordinator::FindRecoveryObservation(const CommitOwnerMemberKey& key) const {
    return FindRecoveryObservation(key, std::nullopt);
}

void CommitGroupCoordinator::WithCoverageDecisions(const CommitOwnerRoot& root,
    const std::function<void(const CommitOwnerDecisionProof&)>& verify,
    const CommitIdInventoryHeader* checkpoint_ids, const CommitJournalVisitor& visit, CommitGroupRecoveryInputs* inputs,
    CommitOwnerProofBindings* bindings, bool historical) const {
    const auto scratch = io_.NewRecoveryScratch();
    CoverageJournalRecords records(scratch);
    std::optional<CommitGroupJournalFile> journal;
    crypto::Sha256Digest binding{};
    CommitOwnerCounterProof counter{};
    const auto admit_journal = [&] {
        if (!journal) {
            const auto admitted = AdmitJournalSelection(root,
                [&](const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
                    records.Add(record, certified);
                    if (visit) visit(record, certified, value);
                    if (checkpoint_ids && checkpoint_ids->entry_count != 0U && certified &&
                        WithinCut(record, checkpoint_ids->replay.bytes)) {
                        if (const auto* decision = std::get_if<CommitGroupDecision>(&value); decision && decision->request)
                            records.AddRequest(*decision->request, decision->id);
                    }
                }, &binding, checkpoint_ids, historical);
            journal.emplace(io_.OpenJournalReadOnly(admitted.journal.value.context));
            counter = admitted.counter;
            if (inputs) {
                inputs->journal_binding = binding;
                inputs->journal_certified = admitted.scan.certified.cut;
                inputs->journal_complete_bytes = admitted.scan.complete_bytes;
                inputs->journal_measured_bytes = admitted.scan.measured_bytes;
                inputs->counter = admitted.counter;
            }
        }
    };
    // A directory preflight must check the certified cursors even when the
    // group tree is empty. A point check only needs the journal for references.
    if (checkpoint_ids) admit_journal();
    verify([&](const CommitOwnerGroupValue& group, const CommitIdEntry* retained_id,
        const CommitOwnerDecisionVisitor& use_decision) {
        admit_journal();
        if (group.receipt) {
            const auto receipt = records.Find(group.group_id, CommitRecordKind::kReceipt);
            if (!receipt || !receipt->certified || *group.receipt != CommitOwnerJournalRecord{
                    journal->context(), receipt->record.kind, receipt->record.offset, receipt->record.bytes, receipt->record.sha256})
                Fail("coverage receipt differs from the certified journal receipt");
        }
        const auto live = records.Find(group.group_id, CommitRecordKind::kDecision);
        const auto use_checked_decision = [&](const CommitGroupDecision& decision, bool retired) {
            use_decision(decision, retired, live ? live->record.offset : 0U);
            if (retained_id && checkpoint_ids) {
                if (live && live->certified && !WithinCut(live->record, checkpoint_ids->replay.bytes))
                    Fail("retained ID decision is past the ID replay cut");
                const auto latest = records.LatestRequest(*retained_id);
                if (latest && *latest != retained_id->group_id)
                    Fail("retained ID decision is superseded within the ID replay cut");
            }
        };
        if (const auto* seal_source = std::get_if<CommitOwnerSealSource>(&group.source)) {
            io_.WithRecoverySeal(*seal_source, group.group_id, [&](const CommitGroupSeal& seal) {
                if (live && live->record.sha256 != seal.decision_sha256)
                    Fail("selected seal conflicts with a live journal decision");
                if (group.decision_sha256 != seal.decision_sha256)
                    Fail("complete decision/member/observation binding differs from the selected seal");
                RequireReservedTransaction(seal.decision.txn, counter);
                use_checked_decision(seal.decision, !live || !live->certified);
            }, bindings);
            return;
        }
        const auto& source = std::get<CommitOwnerJournalRecord>(group.source);
        if (!live || !live->certified || source.context != journal->context() || source.kind != live->record.kind ||
                source.offset != live->record.offset || source.bytes != live->record.bytes || source.sha256 != live->record.sha256)
            Fail("coverage source differs from the certified journal decision");
        if (!WithinCut(live->record, root.reference_replay.bytes))
            Fail("coverage source is past the selected reference replay cut");
        use_checked_decision(journal->ReadRecoveryDecision(live->record), false);
    });
    if (journal) {
        if (io_.OpenJournalReadOnly(journal->context()).ReadBinding() != binding)
            Fail("selected journal changed during recovery coverage");
        RecheckCounter(root, counter);
    }
}

std::optional<CommitOwnerCoverageValue> CommitGroupCoordinator::VerifyRecoveryCoverage(
    std::string_view table, const CommitOwnerCoverageKey& key) const {
    if (!writable_) Fail("recovery coverage requires the exclusive writer");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive) Fail("recovery coverage requires an ACTIVE owner");
    std::optional<CommitOwnerCoverageValue> coverage;
    WithCoverageDecisions(owner->value, [&](const CommitOwnerDecisionProof& with_decision) {
        coverage = io_.VerifySelectedCoverage(owner->value, table, key,
            [&](const CommitOwnerGroupValue& group, const CommitOwnerMemberValue& member) {
                with_decision(group, nullptr, [&](const CommitGroupDecision& decision, bool, std::uint64_t) {
                    BindOwnerDecision(group, member, {member.group_id, member.ordinal}, decision, group.decision_sha256);
                });
            });
    });
    const auto current = ReadOwner();
    if (!current || current->reference != owner->reference) Fail("canonical owner changed during recovery coverage");
    return coverage;
}

void CommitGroupCoordinator::VerifyRecoveryCheckpointCoverage() const {
    if (!writable_) Fail("recovery checkpoint coverage requires the exclusive writer");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive)
        Fail("recovery checkpoint coverage requires an ACTIVE owner");
    const auto bindings = io_.NewRecoveryProofBindings();
    WithHistoricalRecoveryRoots(bindings.get(), [&](const CommitOwnerHistoricalRootVisitor& historical) {
        io_.WithRecoveryIdInventory(owner->value, [&](const CommitIdInventoryHeader& ids, std::span<const std::uint8_t> bytes) {
            WithCoverageDecisions(owner->value, [&](const CommitOwnerDecisionProof& with_decision) {
                io_.VerifyCheckpointCoverage(owner->value, with_decision, ids, bytes, {}, nullptr, bindings.get(), historical);
            }, &ids, {}, nullptr, bindings.get());
        }, bindings.get());
    });
    io_.ValidateRecoveryProofBindings(*bindings);
    const auto current = ReadOwner();
    if (!current || current->reference != owner->reference)
        Fail("canonical owner changed during recovery checkpoint coverage");
}

void CommitGroupCoordinator::WithHistoricalRecoveryRoots(CommitOwnerProofBindings* bindings,
    const std::function<void(const CommitOwnerHistoricalRootVisitor&)>& verify) const {
    const auto scratch = io_.NewRecoveryScratch();
    group_scratch::Records records(scratch);
    group_scratch::Index<32U, 1U> seen(records);
    std::uint64_t pending = 0U;
    const CommitOwnerHistoricalRootVisitor enqueue = [&](const CommitOwnerObjectRef& ref) {
        if (seen.Find(ref.sha256)) return;
        seen.Put(ref.sha256, {1U});
        std::array<std::uint8_t, 40U> entry{};
        std::copy(ref.sha256.begin(), ref.sha256.end(), entry.begin());
        group_scratch::Store(entry, 32U, pending);
        pending = records.Append(entry);
    };
    verify(enqueue);
    while (pending != 0U) {
        const auto entry = records.Read<40U>(pending);
        pending = group_scratch::Load<std::uint64_t>(entry, 32U);
        CommitOwnerObjectRef ref{CommitOwnerObjectKind::kRoot, kCommitOwnerRootBytes, {}};
        std::copy_n(entry.begin(), ref.sha256.size(), ref.sha256.begin());
        const auto selected = io_.ReadRoot(ref).value;
        io_.WithRecoveryIdInventory(selected, [&](const CommitIdInventoryHeader& ids, std::span<const std::uint8_t> bytes) {
            WithCoverageDecisions(selected, [&](const CommitOwnerDecisionProof& with_decision) {
                io_.VerifyCheckpointCoverage(selected, with_decision, ids, bytes, {}, nullptr, bindings, enqueue, true);
            }, &ids, {}, nullptr, bindings, true);
        }, bindings);
    }
}

void CommitGroupCoordinator::VerifyRecoveryCoverageOwnership() const {
    if (!writable_) Fail("recovery coverage ownership requires the exclusive writer");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive)
        Fail("recovery coverage ownership requires an ACTIVE owner");
    io_.VerifyCoverageOwnership(owner->value);
    const auto current = ReadOwner();
    if (!current || current->reference != owner->reference)
        Fail("canonical owner changed during recovery coverage ownership");
}

std::optional<CommitOwnerObservation> CommitGroupCoordinator::VerifyRecoveryObservation(
    std::string_view table, const CommitOwnerMemberKey& key) const {
    return FindRecoveryObservation(key, table);
}

void CommitGroupCoordinator::RecheckObservationJournal(const CommitJournalContext& context,
    const crypto::Sha256Digest& binding) const {
#ifdef CHUNKDB_FAILPOINTS
    if (observation_journal_recheck_observer) observation_journal_recheck_observer();
#endif
    if (io_.OpenJournalReadOnly(context).ReadBinding() != binding)
        Fail("selected journal changed during recovery observation");
}

std::optional<CommitOwnerObservation> CommitGroupCoordinator::FindRecoveryObservation(
    const CommitOwnerMemberKey& key, std::optional<std::string_view> proof_table) const {
    if (!writable_) Fail("recovery observation requires the exclusive writer");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive) Fail("recovery observation requires an ACTIVE owner");
    auto selected = io_.ReadSelectedObservation(owner->value, key);
    const auto* seal_source = selected ? std::get_if<CommitOwnerSealSource>(&selected->group.source) : nullptr;
    if (seal_source) {
        io_.WithRecoverySeal(*seal_source, key.group_id, [&](const CommitGroupSeal& seal) {
            BindOwnerDecision(selected->group, selected->member, key, seal.decision, seal.decision_sha256);
            crypto::Sha256Digest binding{};
            const auto journal = AdmitJournalSelection(owner->value,
                [&](const CommitJournalRecord& record, bool, const CommitJournalValue&) {
                    if (record.kind == CommitRecordKind::kDecision && record.group == key.group_id &&
                        record.sha256 != seal.decision_sha256) Fail("selected seal conflicts with a live journal decision");
                }, &binding);
            RequireReservedTransaction(seal.decision.txn, journal.counter);
            if (proof_table && selected->capsule)
                io_.VerifyObservationSource(*proof_table, *selected->capsule, [](const CommitGroupWalFrame&) {
                    Fail("sealed observation WAL needs ordered GROUP dependency admission");
                });
            RecheckObservationJournal(journal.journal.value.context, binding);
            RecheckCounter(owner->value, journal.counter);
        });
    } else if (selected) {
        const auto* source = std::get_if<CommitOwnerJournalRecord>(&selected->group.source);
        if (!source || source->kind != CommitRecordKind::kDecision || source->context != owner->value.reference_context)
            Fail("observation requires a decision in the selected journal generation");
        bool found = false;
        bool synced = false;
        std::optional<CommitJournalRecord> certified_receipt;
        crypto::Sha256Digest binding{};
        const auto journal = AdmitJournalSelection(owner->value, [&](const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
            if (record.offset != source->offset) {
                if (certified && record.group == selected->group.group_id && record.kind == CommitRecordKind::kReceipt)
                    certified_receipt = record;
                return;
            }
            const auto* decision = std::get_if<CommitGroupDecision>(&value);
            if (!certified || !decision || record.bytes != source->bytes || record.sha256 != source->sha256)
                Fail("observation source differs from the certified decision");
            const auto cut = owner->value.reference_replay.bytes;
            if (record.offset > cut || record.bytes > cut - record.offset)
                Fail("observation source is past the selected reference replay cut");
            BindOwnerDecision(selected->group, selected->member, key, *decision, record.sha256);
            synced = decision->durability == CommitGroupDurability::kSynced;
            found = true;
        }, &binding);
        if (!found) Fail("observation source is absent from the certified journal");
        if (proof_table && selected->capsule) {
            // Zero admits surviving state for an unsettled observation. No
            // journal cutoff means the asserted durability needs coverage.
            std::optional<std::uint64_t> durable_before;
            const auto& receipt = selected->group.receipt;
            if (receipt && (!certified_receipt || receipt->context != journal.journal.value.context ||
                    receipt->offset != certified_receipt->offset || receipt->bytes != certified_receipt->bytes ||
                    receipt->sha256 != certified_receipt->sha256))
                Fail("observation receipt differs from the certified journal");
            if (synced) durable_before = source->offset;
            else if (certified_receipt) durable_before = certified_receipt->offset;
            else if (selected->group.durability == CommitOwnerDurabilityProof::kUnsettled) durable_before = 0U;
            VerifyObservationPrefix(*proof_table, *owner, *selected->capsule, source->offset, durable_before, binding, journal.counter);
        }
        RecheckObservationJournal(journal.journal.value.context, binding);
        RecheckCounter(owner->value, journal.counter);
    }
    const auto current = ReadOwner();
    if (!current || current->reference != owner->reference) Fail("canonical owner changed during recovery observation");
    return selected ? std::move(selected->capsule) : std::nullopt;
}

CommitOwnerStagedArtifact CommitGroupCoordinator::InstallInactiveOwner() {
    if (!writable_) Fail("read-only coordinator cannot install an owner");
    return io_.InstallCanonicalInactive();
}

CommitGroupActivation CommitGroupCoordinator::StageActivation() {
    if (!writable_) Fail("read-only coordinator cannot stage an activation");
    const auto owner = ReadOwner();
    if (!owner) Fail("canonical owner is missing");
    if (owner->value != Inactive(scope_)) Fail("canonical owner is not INACTIVE");
    // A visible INACTIVE root may be left by an installer that failed before its syncs.
    (void)io_.SettleCanonicalInactive();

    const CommitJournalContext context{scope_.directory_id, NewStoreId(), 1U};
    const auto header = SerializeCommitJournalHeader(context);
    const CommitJournalCut empty{kCommitJournalHeaderBytes, {}, CommitRecordKind::kNone, crypto::Sha256Of(header)};
    CommitOwnerRoot value;
    value.scope = scope_;
    value.generation = 2U;
    value.state = CommitOwnerState::kActive;
    // The created file is released at once, so no writable journal handle outlives staging.
    (void)io_.CreateJournal(context);
    value.coverage_tree = io_.StagePage(EmptyPage(scope_, CommitOwnerTreeKind::kCoverage, value.generation)).reference;
    value.group_tree = io_.StagePage(EmptyPage(scope_, CommitOwnerTreeKind::kGroups, value.generation)).reference;
    value.journal_inventory = io_.StageJournalInventory({context, 1U, empty}).reference;
    value.id_inventory = io_.StageIdInventory({context, 1U, empty, {}}).reference;
    value.reference_context = context;
    value.reference_replay = empty;
    // Every selected object and its parent names are durable before this root names them.
    const CommitGroupActivation candidate{io_.StageRoot(value).reference, value};
    ValidateActivation(candidate);
    return candidate;
}

void CommitGroupCoordinator::ValidateActivation(const CommitGroupActivation& candidate) const {
    const auto owner = ReadOwner();
    if (!owner || owner->reference != InactiveReference(scope_)) Fail("canonical owner is not INACTIVE");
    const auto staged = io_.ReadRoot(candidate.root, 2U);
    if (staged.value != candidate.value) Fail("activation root object does not match its candidate");
    ValidateCommitOwnerRootSuccessor(owner->value, candidate.value);
    if (candidate.value.counter_owner != CommitGroupId{}) Fail("activation counter is not empty");
    const auto selection = AdmitSelection(candidate.value);
    const auto& journal = selection.journal.value;
    if (journal.generation != 1U || journal.certified.bytes != kCommitJournalHeaderBytes ||
        !selection.scan.uncertified.empty() || selection.scan.measured_bytes != kCommitJournalHeaderBytes)
        Fail("activation journal is not empty");
    const auto& ids = selection.ids;
    if (ids.generation != 1U || ids.entry_count != 0U || ids.replay != journal.certified)
        Fail("activation ID inventory is not empty");
}

}  // namespace chunkdb
