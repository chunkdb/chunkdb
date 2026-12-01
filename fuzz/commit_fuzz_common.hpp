#pragma once

#include "fuzz_common.hpp"
#include "commit_group_format.hpp"
#include "commit_owner_value_format.hpp"

#include <optional>
#include <span>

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

// An edge input: the key the edge is stored under, then the edge value.
struct EdgeInput {
    std::span<const std::uint8_t, kCommitOwnerEdgeKeyBytes> key;
    std::span<const std::uint8_t> value;
};
inline std::optional<EdgeInput> SplitEdgeInput(std::span<const std::uint8_t> bytes) {
    if (bytes.size() < kCommitOwnerEdgeKeyBytes) return std::nullopt;
    return EdgeInput{bytes.first<kCommitOwnerEdgeKeyBytes>(), bytes.subspan(kCommitOwnerEdgeKeyBytes)};
}
inline Bytes JoinEdgeInput(std::span<const std::uint8_t, kCommitOwnerEdgeKeyBytes> key, std::span<const std::uint8_t> value) {
    Bytes bytes(key.begin(), key.end());
    bytes.insert(bytes.end(), value.begin(), value.end());
    return bytes;
}
}  // namespace chunkdb::fuzz
