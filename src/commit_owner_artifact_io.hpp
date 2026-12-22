#pragma once

#include <cstddef>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "commit_group_journal.hpp"
#include "commit_group_owner_format.hpp"
#include "commit_group_wal.hpp"
#include "commit_owner_value_format.hpp"

namespace chunkdb {

class ProcessLock;
class CommitOwnerContext;
class CommitOwnerDirectoryContext;
class CommitOwnerBootstrap;
class CommitOwnerStoreAdmission;
class CommitOwnerProofBindings;
struct CommitOwnerBootstrapDecision;
struct CommitGroupRecoveryNativeProofs;
struct CommitGroupRecoveryCut;

#ifdef CHUNKDB_FAILPOINTS
void SetRecoveryIdInventoryRecheckObserverForTests(std::function<void()> observer);
void SetRecoveryRollbackAnchorObserverForTests(std::function<void(const CommitGroupMember&)> observer);
#endif

struct CommitOwnerRootArtifact {
    CommitOwnerObjectRef reference;
    CommitOwnerRoot value;
};
struct CommitOwnerPageArtifact {
    CommitOwnerObjectRef reference;
    CommitOwnerPage value;
};
struct CommitOwnerSelectedObservation {
    CommitOwnerGroupValue group{};
    CommitOwnerMemberValue member{};
    std::optional<CommitOwnerObservation> capsule{};
};
// A retired decision comes from a seal without a certified journal decision.
// The current journal offset is zero only when no matching record survives.
using CommitOwnerDecisionVisitor = std::function<void(const CommitGroupDecision&, bool retired, std::uint64_t journal_offset)>;
// The optional entry requests the additional retained-ID decision proof.
using CommitOwnerDecisionProof = std::function<void(const CommitOwnerGroupValue&, const CommitIdEntry*,
    const CommitOwnerDecisionVisitor&)>;
using CommitOwnerHistoricalRootVisitor = std::function<void(const CommitOwnerObjectRef&)>;
struct CommitOwnerCheckpointVisitors {
    std::function<void(const CommitOwnerGroupValue&, const CommitGroupDecision&)> group{};
    std::function<void(const CommitOwnerMemberKey&)> checkpoint{};
    std::function<void(const CommitOwnerMemberKey&, const CommitOwnerObjectRef&)> observation{};
    std::function<void(const CommitOwnerMemberKey&)> rollback{};
    std::function<void(const CommitGroupId&)> retained{};
    CommitGroupWalFrameVisitor suffix_feed_frame{};
};
using CommitGroupLiveBoundaryVisitor = std::function<void(const CommitOwnerCoverageKey&,
    std::uint64_t, const crypto::Sha256&)>;
// A zero ceiling denotes an owner without a selected counter. Otherwise the
// witness binds the native file generation, extent and complete record bytes.
struct CommitOwnerCounterProof {
    std::uint64_t exclusive_ceiling = 0U;
    crypto::Sha256Digest binding{};
    friend bool operator==(const CommitOwnerCounterProof&, const CommitOwnerCounterProof&) = default;
};
struct CommitJournalInventoryArtifact {
    CommitOwnerObjectRef reference;
    CommitJournalInventory value;
};
struct CommitIdInventoryArtifact {
    CommitOwnerObjectRef reference;
    CommitIdInventoryHeader header;
    CommitIdInventory value;
};
// A durable private object, not permission to select a root or authorize a group.
struct CommitOwnerStagedArtifact {
    CommitOwnerObjectRef reference;
    bool installed = false;
};

// One pinned journal generation below chunkdb.groups.journal. A writable file
// appends only at an end it admitted itself, through a tail-free Scan or its
// own appends; the exclusive writer lock must outlive it. A failed write or
// sync fences this object; only a fresh scan from disk may admit a new end.
class CommitGroupJournalFile {
  public:
    ~CommitGroupJournalFile();
    CommitGroupJournalFile(CommitGroupJournalFile&&) noexcept;
    CommitGroupJournalFile& operator=(CommitGroupJournalFile&&) noexcept;

    [[nodiscard]] const CommitJournalContext& context() const noexcept;
    [[nodiscard]] bool writable() const noexcept;
    [[nodiscard]] std::uint64_t MeasuredBytes() const;
    // Refuses an extent change during the scan; a tail-free result admits its end.
    [[nodiscard]] CommitJournalScan Scan(const CommitJournalInventory& certified,
        std::span<const std::uint64_t> cursors = {});
    // Appends one completely admitted record at the admitted end without
    // syncing it, and returns the new end.
    std::uint64_t Append(std::span<const std::uint8_t> record);
    // Syncs this pinned generation.
    void Sync();

  private:
    friend class CommitOwnerArtifactIo;
    friend class CommitGroupCoordinator;
    [[nodiscard]] crypto::Sha256Digest ReadBinding(const CommitJournalScan* scan = nullptr) const;
    [[nodiscard]] CommitJournalScan ScanForRecovery(const CommitJournalInventory& certified,
        std::span<const std::uint64_t> cursors, const CommitJournalVisitor& visit, bool use_scratch,
        bool certified_only = false) const;
    [[nodiscard]] CommitGroupDecision ReadRecoveryDecision(const CommitJournalRecord& admitted) const;
    struct Impl;
    explicit CommitGroupJournalFile(std::unique_ptr<Impl> impl) noexcept;
    std::unique_ptr<Impl> impl_;
};

class CommitOwnerArtifactIo {
  public:
    CommitOwnerArtifactIo(const std::filesystem::path& directory, const CommitOwnerScope& scope);
    // The exclusive lock must outlive this object; shared-writer mode refuses.
    CommitOwnerArtifactIo(const std::filesystem::path& directory, const CommitOwnerScope& scope,
        const ProcessLock& exclusive_lock, bool allow_multiple_processes);
    ~CommitOwnerArtifactIo();
    CommitOwnerArtifactIo(const CommitOwnerArtifactIo&) = delete;
    CommitOwnerArtifactIo& operator=(const CommitOwnerArtifactIo&) = delete;

    [[nodiscard]] std::optional<CommitOwnerRootArtifact> ReadCanonicalRoot() const;
    [[nodiscard]] CommitOwnerRootArtifact ReadRoot(const CommitOwnerObjectRef& reference,
        std::optional<std::uint64_t> expected_generation = {}) const;
    [[nodiscard]] CommitOwnerPageArtifact ReadPage(const CommitOwnerObjectRef& reference,
        CommitOwnerTreeKind tree, std::uint64_t selecting_generation) const;
    [[nodiscard]] CommitJournalInventoryArtifact ReadJournalInventory(const CommitOwnerObjectRef& reference) const;
    [[nodiscard]] CommitIdInventoryArtifact ReadIdInventory(const CommitOwnerObjectRef& reference,
        const CommitJournalContext& expected) const;
    [[nodiscard]] CommitOwnerStagedArtifact StageInactive();
    [[nodiscard]] CommitOwnerStagedArtifact StageRoot(const CommitOwnerRoot& value);
    [[nodiscard]] CommitOwnerStagedArtifact StagePage(const CommitOwnerPage& value);
    [[nodiscard]] CommitOwnerStagedArtifact StageJournalInventory(const CommitJournalInventory& value);
    [[nodiscard]] CommitOwnerStagedArtifact StageIdInventory(const CommitIdInventory& value);

    // Writer only: creates, syncs and pins a new journal generation holding
    // only its header; an existing generation is refused, never adopted.
    [[nodiscard]] CommitGroupJournalFile CreateJournal(const CommitJournalContext& context);
    // Writable exactly when this is a writer view.
    [[nodiscard]] CommitGroupJournalFile OpenJournal(const CommitJournalContext& context) const;

    // Writer only: publishes the fixed generation-one INACTIVE root without
    // replacement, or admits an identical existing root, and syncs it and the
    // root directory. It never accepts another root. Creation and ENABLE FEATURE
    // are its only intended callers; this build has none.
    [[nodiscard]] CommitOwnerStagedArtifact InstallCanonicalInactive();
    // Writer only: the same admission and syncs for an existing root; refuses when absent.
    [[nodiscard]] CommitOwnerStagedArtifact SettleCanonicalInactive();

  private:
    friend class CommitGroupCoordinator;
    friend class CommitOwnerContext;
    friend class CommitOwnerDirectoryContext;
    friend class CommitOwnerBootstrap;
    friend class CommitOwnerStoreAdmission;
    struct Impl;
    explicit CommitOwnerArtifactIo(std::unique_ptr<Impl> impl);
    [[nodiscard]] std::shared_ptr<CommitOwnerArtifactIo> PinDirectories(std::span<const std::string> names) const;
    [[nodiscard]] bool MatchesDirectory(const std::filesystem::path& directory) const;
    [[nodiscard]] std::vector<std::string> CatalogTableNames() const;
    [[nodiscard]] static CommitGroupScratchIo NewRecoveryScratch();
    [[nodiscard]] std::shared_ptr<CommitOwnerProofBindings> NewRecoveryProofBindings() const;
    void ValidateRecoveryProofBindings(const CommitOwnerProofBindings& bindings) const;
    [[nodiscard]] CommitGroupJournalFile OpenJournalReadOnly(const CommitJournalContext& context) const;
    [[nodiscard]] CommitOwnerCounterProof ReadCounter(const CommitOwnerRoot& root) const;
    [[nodiscard]] crypto::Sha256Digest ReadLiveWalBindings(const CommitGroupWalFrameVisitor& visit_frame,
        const CommitGroupLiveWalVisitor& visit_wal, const CommitGroupLiveTableVisitor& visit_table = {},
        const CommitGroupLiveBoundaryVisitor& visit_boundary = {}, const CommitOwnerRoot* recovery_root = nullptr,
        const CommitGroupLiveTableVisitor& visit_history = {}) const;
    [[nodiscard]] crypto::Sha256Digest ReadRecoveryTableBinding() const;
    [[nodiscard]] CommitGroupRecoveryNativeProofs ReadRecoveryNativeProofs(
        std::string_view table, const CommitGroupMember& member, CommitOwnerProofBindings* bindings = nullptr) const;
    // Replay one coordinate through its last required changed member in
    // private scratch. The caller matches every GROUP frame, rollback base
    // and certified boundary against the entire scheduled dependency closure.
    void VerifyRecoveryCoordinateReplay(std::string_view table, const CommitGroupMember& last,
        const CommitGroupWalFrameVisitor& require_group, const CommitGroupWalBoundaryVisitor& visit_boundary,
        CommitOwnerProofBindings* bindings = nullptr) const;
    void VerifyRecoveryCut(std::string_view table, const CommitGroupRecoveryCut& cut,
        const CommitGroupWalFrameVisitor& require_group, CommitOwnerProofBindings* bindings) const;
    void VerifyImplicitRecoveryOwners(const CommitOwnerRoot& root, std::string_view table,
        const CommitGroupMember& member, bool live, const CommitGroupWalFrameVisitor& require_group,
        const std::function<void(const CommitGroupId&)>& rollback_owner, const std::function<void()>& feed_owner,
        CommitOwnerProofBindings* bindings) const;
    void ScanObservationWalGroups(std::string_view table, const CommitOwnerObservation& capsule,
        const CommitGroupWalFrameVisitor& visit) const;
    bool VerifyObservationSource(std::string_view table, const CommitOwnerObservation& capsule,
        const CommitGroupWalFrameVisitor& require_group, CommitOwnerProofBindings* bindings = nullptr,
        bool admit_short_wal = false) const;
    [[nodiscard]] std::optional<CommitOwnerObservation> ReadSuffixRecoveryObservation(const CommitOwnerRoot& root,
        const CommitOwnerMemberValue& member, CommitOwnerProofBindings* bindings) const;
    [[nodiscard]] std::optional<CommitOwnerSelectedObservation> ReadSelectedObservation(
        const CommitOwnerRoot& root, const CommitOwnerMemberKey& key) const;
    [[nodiscard]] CommitOwnerObservation ReadRecoveryObservation(const CommitOwnerRoot& root,
        const CommitOwnerMemberKey& key, const CommitOwnerObjectRef& admitted_ref, CommitOwnerProofBindings* bindings) const;
    // Check a required certified decision against any explicit selection.
    // An absent selection leaves the checked journal as the dependency source.
    void VerifySelectedRecoveryDependency(const CommitOwnerRoot& root, const CommitGroupJournalFile& journal,
        const CommitJournalRecord& decision, const std::optional<CommitOwnerJournalRecord>& certified_receipt) const;
    [[nodiscard]] std::optional<CommitOwnerCoverageValue> VerifySelectedCoverage(
        const CommitOwnerRoot& root, std::string_view table, const CommitOwnerCoverageKey& key,
        const std::function<void(const CommitOwnerGroupValue&, const CommitOwnerMemberValue&)>& verify_decision) const;
    void VerifyCoverageOwnership(const CommitOwnerRoot& root) const;
    void WithRecoveryIdInventory(const CommitOwnerRoot& root,
        const std::function<void(const CommitIdInventoryHeader&, std::span<const std::uint8_t>)>& verify,
        CommitOwnerProofBindings* bindings = nullptr) const;
    void VerifyCheckpointCoverage(const CommitOwnerRoot& root, const CommitOwnerDecisionProof& with_decision,
        const CommitIdInventoryHeader& ids, std::span<const std::uint8_t> id_bytes,
        const CommitOwnerCheckpointVisitors& visits = {}, crypto::Sha256Digest* admitted_tables = nullptr,
        CommitOwnerProofBindings* bindings = nullptr, const CommitOwnerHistoricalRootVisitor& historical_root = {},
        bool historical = false) const;
    // Keep the selected native generation pinned through the proof and check
    // both its name and exact bytes again before returning.
    void WithRecoverySeal(const CommitOwnerSealSource& source, const CommitGroupId& group,
        const std::function<void(const CommitGroupSeal&)>& verify, CommitOwnerProofBindings* bindings = nullptr) const;
    [[nodiscard]] std::optional<std::vector<std::uint8_t>> ReadManifestBytes(bool directory) const;
    [[nodiscard]] static std::shared_ptr<CommitOwnerArtifactIo> OpenBootstrapDirectory(const std::filesystem::path& directory);
    [[nodiscard]] std::optional<std::vector<std::uint8_t>> ReadBootstrapBytes() const;
    void ValidateBootstrapTemporaries(const CommitOwnerBootstrapDecision& decision) const;
    void PublishBootstrapBytes(std::span<const std::uint8_t> bytes);
    void SyncFeatureDecision(std::span<const std::uint8_t> bytes);
    void RequireRestoreGuard() const;
    void RequireRestoreDirectory() const;
    void RewriteRestoredInactive(const CommitOwnerScope& source_scope, const CommitOwnerScope& destination_scope);
    [[nodiscard]] std::optional<std::vector<std::uint8_t>> ReadEmptyInventoryBytes() const;
    void RequireNoPendingMetadata() const;
    std::unique_ptr<Impl> impl_;
};

}  // namespace chunkdb
