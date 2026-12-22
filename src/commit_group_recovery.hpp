#pragma once

#include <cstdint>
#include <functional>
#include <optional>

#include "commit_group_owner_format.hpp"
#include "commit_group_wal.hpp"

namespace chunkdb {

enum class CommitGroupRecoveryOutcome : std::uint8_t {
    kUnclassified, kComplete, kIncomplete, kSuperseded, kConflicting
};

// Evidence from the selected journal and managed live WALs. A missing frame
// still needs anchor, prefix and coverage admission before classifying the
// group. In particular, the decision's certified bit only describes journal
// bytes, and an observed member has independent proof requirements.
struct CommitGroupRecoveryGroup {
    CommitGroupId id{};
    std::uint64_t decision_offset = 0U;  // zero for an undecided or seal-only group
    crypto::Sha256Digest decision_sha256{};
    CommitGroupDurability durability = CommitGroupDurability::kRelaxed;
    bool decision_certified = false;
    std::uint64_t receipt_offset = 0U;
    bool receipt_certified = false;
    std::uint64_t member_count = 0U;  // only a WAL header claim if undecided
    std::uint64_t changed_count = 0U;  // meaningful only with a decision
    std::uint64_t live_frames = 0U;
    bool selected_seal = false;
    bool complete_checkpoint = false;
    CommitGroupRecoveryOutcome outcome = CommitGroupRecoveryOutcome::kUnclassified;
};

struct CommitGroupRecoveryMember {
    CommitGroupId group{};
    std::uint64_t ordinal = 0U;
    CommitGroupMember expected{};
    bool live_frame = false;
    bool checkpoint = false;
    bool native_rollback = false;
    bool native_observation = false;
    bool replay = false;  // set only by whole-directory plan admission
    bool implicit_feed_owner = false;
    CommitGroupId implicit_rollback_owner{};
};

struct CommitGroupRecoveryCut {
    CommitOwnerCoverageKey coordinate{};
    std::uint64_t measured_bytes = 0U;
    std::uint64_t keep_bytes = 0U;
    bool remove = false;  // interrupted creation, with no checked header
    std::uint64_t first_removed_revision = 0U;  // zero when there is no complete discarded frame
};

// Native facts for a changed decision member. These facts do not resolve
// earlier GROUP frames or admit replay over the checked anchor.
struct CommitGroupRecoveryNativeProofs {
    CommitRollbackBase rollback_anchor{};
    std::optional<CommitWalPrefixCertificate> wal_prefix{};
};

struct CommitGroupRecoveryVisitors {
    // Summaries come in group ID order, followed by the decision's members in
    // ordinal order. These callbacks run after the paired scan's recheck.
    std::function<void(const CommitGroupRecoveryGroup&)> group{};
    std::function<void(const CommitGroupRecoveryMember&)> member{};
    // WAL facts keep discovery order, including the frame offsets of groups
    // with no decision. All visits are private and provisional on refusal.
    CommitGroupWalFrameVisitor undecided_frame{};
    CommitGroupLiveWalVisitor wal{};
    // Optional, for DiscoverRecoveryEvidence. These are the selected CKID
    // entries at the admitted cut, before processing the journal suffix.
    std::function<void(const CommitIdEntry&)> retained_id{};
    // Only AdmitRecoveryPlan delivers cuts, after closure and revalidation.
    std::function<void(const CommitGroupRecoveryCut&)> cut{};
};

}  // namespace chunkdb
