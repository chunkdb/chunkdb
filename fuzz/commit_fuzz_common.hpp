#pragma once

#include "fuzz_common.hpp"
#include "commit_group_format.hpp"
#include "commit_owner_value_format.hpp"

// The context the commit group harnesses expect and the seeds are written with.
namespace chunkdb::fuzz {
inline constexpr CommitGroupId kGroupId{0x22};
inline constexpr CommitGroupId kTableEpoch{0x33};
inline const CommitJournalContext kJournal{kId, kOtherId, 7U};
inline const CommitOwnerScope kScope{kId, kOtherId, CommitOwnerRole::kCatalog};
inline const CommitOwnerCoverageKey kCoverageKey{kTableEpoch, 2U, {-4, 7, 0}};
inline const CommitOwnerMemberKey kMemberKey{kGroupId, 0U};
// The key of an ID edge whose key digest starts with 7.
inline constexpr std::array<std::uint8_t, kCommitOwnerEdgeKeyBytes> kEdgeKey{5U, 7U};
}  // namespace chunkdb::fuzz
