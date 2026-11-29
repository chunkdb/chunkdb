#pragma once

#include <cstdint>
#include <functional>
#include <optional>

#include "commit_group_wal.hpp"

namespace chunkdb {

// Evidence from the selected journal and managed live WALs. A missing frame
// still needs anchor, prefix and coverage admission before classifying the
// group. In particular, the decision's certified bit only describes journal
// bytes, and an observed member has independent proof requirements.
struct CommitGroupRecoveryGroup {
    CommitGroupId id{};
    std::uint64_t decision_offset = 0U;  // zero for an undecided group
    crypto::Sha256Digest decision_sha256{};
    CommitGroupDurability durability = CommitGroupDurability::kRelaxed;
    bool decision_certified = false;
    std::uint64_t receipt_offset = 0U;
    bool receipt_certified = false;
    std::uint64_t member_count = 0U;  // only a WAL header claim if undecided
    std::uint64_t changed_count = 0U;  // meaningful only with a decision
    std::uint64_t live_frames = 0U;
};

struct CommitGroupRecoveryMember {
    CommitGroupId group{};
    std::uint64_t ordinal = 0U;
    CommitGroupMember expected{};
    bool live_frame = false;
};

// Native facts for a changed decision member. Presence means the exact source
// matched at this observation. These facts do not resolve earlier GROUP frames.
struct CommitGroupRecoveryNativeProofs {
    std::optional<CommitRollbackBase> image_anchor{};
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
};

}  // namespace chunkdb
