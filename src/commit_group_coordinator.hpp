#pragma once

#include <filesystem>
#include <functional>
#include <optional>
#include <string_view>

#include "commit_group_journal.hpp"
#include "commit_group_recovery.hpp"
#include "commit_owner_artifact_io.hpp"

namespace chunkdb {

class ProcessLock;

#ifdef CHUNKDB_FAILPOINTS
void SetRecoveryObservationJournalRecheckObserverForTests(std::function<void()> observer);
void SetRecoveryCoordinateReplayObserverForTests(std::function<void(const CommitGroupMember&)> observer);
#endif

// A staged ACTIVE root object that names an empty journal generation; never canonical.
struct CommitGroupActivation {
    CommitOwnerObjectRef root;
    CommitOwnerRoot value;
};

// Facts admitted for one ACTIVE root; scan.cursors holds the ID cursor, then the reference cursor.
struct CommitGroupSelection {
    CommitJournalInventoryArtifact journal;
    CommitIdInventoryHeader ids{};
    CommitJournalScan scan;
    CommitOwnerCounterProof counter{};
};

struct CommitGroupLiveWalInventory {
    CommitOwnerObjectRef owner{};
    crypto::Sha256Digest bindings{};
    bool includes_history = false;
};

struct CommitGroupRecoveryInputs {
    CommitGroupLiveWalInventory wals{};
    crypto::Sha256Digest journal_binding{};
    CommitJournalCut journal_certified{};
    std::uint64_t journal_complete_bytes = kCommitJournalHeaderBytes;
    std::uint64_t journal_measured_bytes = kCommitJournalHeaderBytes;
    CommitOwnerCounterProof counter{};
    std::shared_ptr<const CommitOwnerProofBindings> native_proofs{};
};

// The lazy owner of one data directory's or standalone store's commit group
// state. It is serialized by its caller and nothing in the server constructs it
// in this build: commit groups stay inactive, and no path makes a canonical
// ACTIVE root. The owner-transition permit arrives with the first ACTIVE
// mutation.
class CommitGroupCoordinator {
  public:
    // Read-only view.
    CommitGroupCoordinator(const std::filesystem::path& directory, const CommitOwnerScope& scope);
    // Writer; the exclusive lock must outlive the coordinator.
    CommitGroupCoordinator(const std::filesystem::path& directory, const CommitOwnerScope& scope,
        const ProcessLock& lock, bool allow_multiple_processes);

    [[nodiscard]] const CommitOwnerScope& scope() const noexcept { return scope_; }
    [[nodiscard]] bool writable() const noexcept { return writable_; }

    // The canonical root as facts; an INACTIVE root must be generation one.
    [[nodiscard]] std::optional<CommitOwnerRootArtifact> ReadOwner() const;
    // Admits the selections of an ACTIVE root without changing files; refuses
    // PENDING roots, nonempty trees and retained ID entries.
    [[nodiscard]] CommitGroupSelection AdmitSelection(const CommitOwnerRoot& root) const;

    // Visits every live WAL in a quiescent ACTIVE directory or standalone
    // store. The caller must own exclusive writer admission, with metadata
    // recovery complete and table opens and mutations excluded. Visitors
    // collect private facts only and discard all of them on refusal. Each
    // WAL's frame visits and its pathname and extent checks precede its WAL
    // visit. The optional table visitor receives the checked epoch and managed
    // name (empty for standalone). Byte binding and inventory revalidation follow. Journal,
    // history-only epochs and rollback evidence need separate admission before repair.
    CommitGroupLiveWalInventory DiscoverLiveWals(const CommitGroupWalFrameVisitor& visit_frame,
        const CommitGroupLiveWalVisitor& visit_wal, const CommitGroupLiveTableVisitor& visit_table = {}) const;
    // Recheck the complete live namespace immediately before admitting a plan.
    // The same exclusive writer and quiescence must extend through its use.
    void ValidateLiveWalInventory(const CommitGroupLiveWalInventory& inventory) const;

    // Stream the selected journal, then the managed live WALs, under the same
    // quiescent exclusive writer and canonical ACTIVE root. Visitors keep only
    // private facts and discard them all if any part of discovery refuses.
    // The result does not admit membership, coverage, replay or repair.
    [[nodiscard]] CommitGroupRecoveryInputs DiscoverRecoveryInputs(const CommitJournalVisitor& visit_record,
        const CommitGroupWalFrameVisitor& visit_frame, const CommitGroupLiveWalVisitor& visit_wal) const;
    // Recheck the native inputs before using those facts in plan admission.
    // The original exclusive writer and quiescence must extend through use.
    void ValidateRecoveryInputs(const CommitGroupRecoveryInputs& inputs) const;

    // Bind exact decision ordinals to the discovered live WAL frames, and
    // stream the evidence still needed by whole-group planning. The caller
    // retains exclusive quiescence and revalidates the inputs before admission.
    [[nodiscard]] CommitGroupRecoveryInputs DiscoverRecoveryMembership(const CommitGroupRecoveryVisitors& visits) const;

    // Join selected native ownership and observation evidence to the exact
    // journal and live WAL facts under exclusive quiescence. All delivered
    // facts are provisional until the enclosing admission returns.
    [[nodiscard]] CommitGroupRecoveryInputs DiscoverRecoveryEvidence(const CommitGroupRecoveryVisitors& visits) const;

    // Admit replay membership and rollback cuts as one private observation.
    // The exclusive writer and its quiescence must extend through use, and
    // the returned native bindings must be checked again before use.
    [[nodiscard]] CommitGroupRecoveryInputs AdmitRecoveryPlan(const CommitGroupRecoveryVisitors& visits) const;

    // Under the same exclusive quiescence as discovery, verify the selected
    // changed member's canonical rollback anchor and any certified WAL prefix.
    // The caller supplies a managed table name from the native inventory (or
    // an empty name for standalone). The file context must match the epoch.
    // These checks grant no replay or repair rights. The planner must retain
    // the observation and revalidate the native sources before admission.
    [[nodiscard]] CommitGroupRecoveryNativeProofs VerifyRecoveryNativeProofs(
        std::string_view table, const CommitGroupMember& member) const;

    // Under exclusive quiescence, verify one selected checkpoint leaf, its
    // native artifact and its covered and producer links to original decisions
    // and matching owner edges. Directory-wide closure and WAL replay are separate.
    [[nodiscard]] std::optional<CommitOwnerCoverageValue> VerifyRecoveryCoverage(
        std::string_view table, const CommitOwnerCoverageKey& key) const;

    // Verify both directions of all selected producer and covered owner edges
    // under one ACTIVE root and exclusive quiescence. This is a metadata
    // check, independent of native producing artifacts and group outcomes.
    void VerifyRecoveryCoverageOwnership() const;

    // Check all selected native checkpoint artifacts and their group links
    // and the selected retained-ID ownership under one ACTIVE root and
    // exclusive quiescence. Complete-coverage claims and retired groups
    // retained by an ID require a checkpoint proof for every nonzero member.
    void VerifyRecoveryCheckpointCoverage() const;

    // With exclusive quiescence, bind the selected capsule to its decision in
    // the certified journal or a selected immutable seal. A missing group or a
    // member requiring no capsule returns none.
    [[nodiscard]] std::optional<CommitOwnerObservation> FindRecoveryObservation(const CommitOwnerMemberKey& key) const;

    // Also checks the selected native source. WAL dependency replay requires
    // earlier certified decisions with only changed members, all live in
    // managed tables, and transaction IDs within the admitted reservation.
    // A catalog caller supplies the name of the observed table.
    [[nodiscard]] std::optional<CommitOwnerObservation> VerifyRecoveryObservation(
        std::string_view table, const CommitOwnerMemberKey& key) const;

    // Installs or re-syncs the fixed generation-one INACTIVE root. Only
    // creation and ENABLE FEATURE may call this, before their manifest claims
    // the feature; late initialization of an existing directory is forbidden.
    // This build has no production caller.
    CommitOwnerStagedArtifact InstallInactiveOwner();
    // Re-syncs the canonical INACTIVE root, then stages and syncs a fresh empty
    // journal generation, empty trees, both inventories and a generation-two
    // ACTIVE root object. The canonical root is never changed.
    [[nodiscard]] CommitGroupActivation StageActivation();
    // The INACTIVE-to-ACTIVE handover check: the canonical root is still the
    // generation-one INACTIVE root, and the candidate is its admitted empty
    // successor. It proves admission, not durability.
    void ValidateActivation(const CommitGroupActivation& candidate) const;

  private:
    [[nodiscard]] CommitGroupRecoveryInputs JoinRecovery(const CommitGroupRecoveryVisitors& visits, bool classify) const;
    [[nodiscard]] std::optional<CommitOwnerObservation> FindRecoveryObservation(
        const CommitOwnerMemberKey& key, std::optional<std::string_view> proof_table) const;
    void RecheckObservationJournal(const CommitJournalContext& context, const crypto::Sha256Digest& binding) const;
    void RecheckCounter(const CommitOwnerRoot& root, const CommitOwnerCounterProof& expected) const;
    void WithCoverageDecisions(const CommitOwnerRoot& root,
        const std::function<void(const CommitOwnerDecisionProof&)>& verify,
        const CommitIdInventoryHeader* checkpoint_ids = nullptr,
        const CommitJournalVisitor& visit = {}, CommitGroupRecoveryInputs* inputs = nullptr,
        CommitOwnerProofBindings* bindings = nullptr, bool historical = false) const;
    void WithHistoricalRecoveryRoots(CommitOwnerProofBindings* bindings,
        const std::function<void(const CommitOwnerHistoricalRootVisitor&)>& verify) const;
    void VerifyObservationPrefix(std::string_view table, const CommitOwnerRootArtifact& owner,
        const CommitOwnerObservation& capsule, std::uint64_t observation_offset, std::optional<std::uint64_t> durable_before,
        const crypto::Sha256Digest& journal_binding, const CommitOwnerCounterProof& counter) const;
    [[nodiscard]] CommitGroupSelection AdmitJournalSelection(const CommitOwnerRoot& root,
        const CommitJournalVisitor& visit, crypto::Sha256Digest* binding,
        const CommitIdInventoryHeader* checkpoint_ids = nullptr, bool historical = false) const;
    [[nodiscard]] CommitGroupSelection AdmitSelection(const CommitOwnerRoot& root,
        const CommitJournalVisitor& visit, crypto::Sha256Digest* binding) const;
    CommitOwnerScope scope_;
    bool writable_ = false;
    CommitOwnerArtifactIo io_;
};

}  // namespace chunkdb
