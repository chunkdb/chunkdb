#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"
#include "replication_log_entry.hpp"

namespace chunkdb {

// The members of a replication group as records in its log, and the election
// record `CKME` version 2 that carries them. Nothing here reads or writes a
// file.
inline constexpr std::size_t kMaxGroupMembers = 64U;
inline constexpr std::size_t kMaxMembersEntryBytes = 64U * 1024U;

// Made at random on the member's own disk, so a lost disk is a new member.
using MemberIdentity = StoreId;

// An optional field of a later version. A member that does not know the type
// keeps the bytes, because the next leader writes the whole list again.
struct MemberExtension {
    std::uint16_t type = 0U;
    std::vector<std::uint8_t> bytes{};
    friend bool operator==(const MemberExtension&, const MemberExtension&) = default;
};

struct MemberRecord {
    MemberIdentity identity{};
    // A member with neither right is a learner. During a joint change
    // `incoming` marks the complete next set of voters, old ones included.
    bool voter = false;
    bool incoming = false;
    bool wants_vote = false;
    // Index of the log entry that added the member, 1 for a founder. 0 only in
    // a request to join.
    std::uint64_t admitted = 0U;
    // The voter of the same name whose vote this member takes, or zero.
    MemberIdentity replaces{};
    std::string name{};
    std::string endpoint{};
    // In ascending type order.
    std::vector<MemberExtension> extensions{};
    friend bool operator==(const MemberRecord&, const MemberRecord&) = default;
};

struct GroupMembers {
    // Index of the entry that last changed the members, 1 for the founders. It
    // does not move with a term start, so it survives compaction.
    std::uint64_t index = 0U;
    // In ascending identity order.
    std::vector<MemberRecord> members{};

    [[nodiscard]] const MemberRecord* Find(const MemberIdentity& identity) const noexcept;
    [[nodiscard]] bool joint() const noexcept;
    // Whether the members for which `holds(identity)` is true are a majority of
    // the voters and, during a joint change, also of the incoming ones.
    template <class Holds>
    [[nodiscard]] bool Quorum(const Holds& holds) const {
        const auto majority = [&](bool MemberRecord::*set) {
            std::size_t all = 0U;
            std::size_t held = 0U;
            for (const auto& member : members) {
                if (!(member.*set)) continue;
                ++all;
                if (holds(member.identity)) ++held;
            }
            return held > all / 2U;
        };
        return majority(&MemberRecord::voter) && (!joint() || majority(&MemberRecord::incoming));
    }
    // The members after the joint change ends at log index `at`. Learners stay. Throws
    // std::invalid_argument without a joint change.
    [[nodiscard]] GroupMembers Final(std::uint64_t at) const;
    friend bool operator==(const GroupMembers&, const GroupMembers&) = default;
};

// An endpoint in the form in which two of them are compared. Throws
// std::invalid_argument for one that no member can have.
[[nodiscard]] std::string EndpointKey(const std::string& endpoint);
// Throws std::invalid_argument unless the members can form a group.
void CheckGroupMembers(const GroupMembers& group);

struct MembersEntry {
    enum class Kind : std::uint16_t { kTermStart = 1U, kJoint = 2U, kFinal = 3U, kLearners = 4U };
    Kind kind = Kind::kTermStart;
    // SHA-256 of the users file and of the catalog revision file.
    crypto::Sha256Digest users{};
    crypto::Sha256Digest catalog{};
    GroupMembers members{};
    friend bool operator==(const MembersEntry&, const MembersEntry&) = default;
};

// One record with its length, as a joining or connecting member sends it.
// Encoding throws std::invalid_argument for a record that a member would
// refuse. Decoding throws std::runtime_error.
[[nodiscard]] std::vector<std::uint8_t> EncodeMemberRecord(const MemberRecord& member);
[[nodiscard]] MemberRecord DecodeMemberRecord(std::span<const std::uint8_t> bytes);

[[nodiscard]] std::vector<std::uint8_t> EncodeMembersEntry(const MembersEntry& entry);
// Skips sections that their writer marked as optional. The bytes stay in the
// log.
[[nodiscard]] MembersEntry DecodeMembersEntry(const DirectoryLogEntry& entry);

// Throws std::runtime_error unless the decoded record may follow `previous`,
// the members at the entry before it, which has the position `preceding`. The
// caller checks that a joint change is committed before its final record.
void CheckMembersTransition(const MembersEntry& entry, DirectoryLogPosition position, const GroupMembers& previous,
    DirectoryLogPosition preceding);

}  // namespace chunkdb
