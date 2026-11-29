#include "commit_group_coordinator.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <stdexcept>
#include <string>

#include "commit_group_scratch.hpp"

namespace chunkdb {
namespace {

using group_scratch::Load;
using group_scratch::Store;

constexpr std::size_t kIdBytes = CommitGroupId{}.size();
constexpr std::size_t kMemberBytes = kCommitGroupMemberBytes + 1U;
using GroupIndex = group_scratch::Index<kIdBytes, 83U>;
using OrdinalIndex = group_scratch::Index<kIdBytes + 8U, 1U>;
using CoordinateIndex = group_scratch::Index<2U * kIdBytes + 24U, 1U>;

struct Group {
    CommitGroupRecoveryGroup evidence{};
    std::uint64_t first_member = 0U;
};

GroupIndex::Value EncodeGroup(const Group& group) {
    GroupIndex::Value bytes{};
    const auto& value = group.evidence;
    Store(bytes, 0U, value.decision_offset);
    Store(bytes, 8U, value.receipt_offset);
    Store(bytes, 16U, group.first_member);
    Store(bytes, 24U, value.member_count);
    Store(bytes, 32U, value.changed_count);
    Store(bytes, 40U, value.live_frames);
    std::copy(value.decision_sha256.begin(), value.decision_sha256.end(), bytes.begin() + 48U);
    bytes[80] = static_cast<std::uint8_t>(value.durability);
    bytes[81] = value.decision_certified ? 1U : 0U;
    bytes[82] = value.receipt_certified ? 1U : 0U;
    return bytes;
}

Group DecodeGroup(const CommitGroupId& id, const GroupIndex::Value& bytes) {
    Group group;
    auto& value = group.evidence;
    value.id = id;
    value.decision_offset = Load<std::uint64_t>(bytes, 0U);
    value.receipt_offset = Load<std::uint64_t>(bytes, 8U);
    group.first_member = Load<std::uint64_t>(bytes, 16U);
    value.member_count = Load<std::uint64_t>(bytes, 24U);
    value.changed_count = Load<std::uint64_t>(bytes, 32U);
    value.live_frames = Load<std::uint64_t>(bytes, 40U);
    std::copy_n(bytes.begin() + 48U, value.decision_sha256.size(), value.decision_sha256.begin());
    value.durability = static_cast<CommitGroupDurability>(bytes[80]);
    value.decision_certified = bytes[81] != 0U;
    value.receipt_certified = bytes[82] != 0U;
    return group;
}

OrdinalIndex::Key OrdinalKey(const WalGroupRef& ref) {
    OrdinalIndex::Key key{};
    std::copy(ref.id.begin(), ref.id.end(), key.begin());
    Store(key, kIdBytes, ref.member_ordinal);
    return key;
}

CoordinateIndex::Key CoordinateKey(const CommitGroupWalFrame& frame) {
    CoordinateIndex::Key key{};
    std::copy(frame.group.id.begin(), frame.group.id.end(), key.begin());
    std::copy(frame.table_epoch.begin(), frame.table_epoch.end(), key.begin() + kIdBytes);
    Store(key, 2U * kIdBytes, std::bit_cast<std::uint64_t>(frame.coord.x));
    Store(key, 2U * kIdBytes + 8U, std::bit_cast<std::uint64_t>(frame.coord.y));
    Store(key, 2U * kIdBytes + 16U, std::bit_cast<std::uint64_t>(frame.coord.z));
    return key;
}

[[noreturn]] void Bad(const char* reason) { throw std::runtime_error(std::string("commit group recovery: ") + reason); }

class Membership {
  public:
    explicit Membership(const CommitGroupScratchIo& io) : records_(io), groups_(records_), ordinals_(records_), coords_(records_) {}

    void Journal(const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
        Group group;
        if (const auto* decision = std::get_if<CommitGroupDecision>(&value)) {
            group.evidence.decision_offset = record.offset;
            group.evidence.decision_sha256 = record.sha256;
            group.evidence.decision_certified = certified;
            group.evidence.durability = decision->durability;
            group.evidence.member_count = decision->members.size();
            // Fixed extents let a WAL ordinal go directly to its member.
            std::uint64_t ordinal = 0U;
            for (const auto& member : decision->members) {
                const auto encoded = EncodeCommitGroupMember(member, ordinal++);
                std::array<std::uint8_t, kMemberBytes> bytes{};
                std::copy(encoded.begin(), encoded.end(), bytes.begin());
                const auto address = records_.Append(bytes);
                if (group.first_member == 0U) group.first_member = address;
                if (member.kind == CommitGroupMemberKind::kChanged) ++group.evidence.changed_count;
            }
        } else {
            const auto existing = groups_.Find(record.group);
            if (!existing) Bad("receipt is missing its indexed decision");
            group = DecodeGroup(record.group, *existing);
            group.evidence.receipt_offset = record.offset;
            group.evidence.receipt_certified = certified;
        }
        groups_.Put(record.group, EncodeGroup(group));
    }

    void Wal(const CommitGroupWalFrame& frame, const CommitGroupWalFrameVisitor& visit_undecided) {
        const auto& ref = frame.group;
        const auto existing = groups_.Find(ref.id);
        Group group;
        if (existing) {
            group = DecodeGroup(ref.id, *existing);
        } else {
            group.evidence.member_count = ref.member_count;
        }
        if (ref.member_count != group.evidence.member_count || ref.member_ordinal >= group.evidence.member_count)
            Bad("WAL member count or ordinal differs within the group");
        if (group.evidence.decision_offset != 0U) {
            const auto address = MemberAddress(group, ref.member_ordinal);
            auto bytes = records_.Read<kMemberBytes>(address);
            if (bytes.back() != 0U) Bad("duplicate live WAL member ordinal");
            ValidateCommitGroupWalMember(Member(bytes, ref.member_ordinal), frame);
            bytes.back() = 1U;
            records_.Replace(address, bytes);
        } else {
            // An unchecked count can be enormous. Index only extant ordinals
            // and coordinates, and never synthesize unseen members.
            const auto ordinal = OrdinalKey(ref);
            const auto coord = CoordinateKey(frame);
            if (ordinals_.Find(ordinal)) Bad("duplicate undecided WAL member ordinal");
            if (coords_.Find(coord)) Bad("duplicate undecided WAL member coordinate");
            ordinals_.Put(ordinal, {1U});
            coords_.Put(coord, {1U});
            visit_undecided(frame);
        }
        ++group.evidence.live_frames;
        groups_.Put(ref.id, EncodeGroup(group));
    }

    void Visit(const CommitGroupRecoveryVisitors& visits) const {
        groups_.VisitLeaves([&](const CommitGroupId& id, const GroupIndex::Value& bytes) {
            const auto group = DecodeGroup(id, bytes);
            visits.group(group.evidence);
            if (group.evidence.decision_offset == 0U) return;
            for (std::uint64_t ordinal = 0U; ordinal < group.evidence.member_count; ++ordinal) {
                const auto member = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
                visits.member({id, ordinal, Member(member, ordinal), member.back() != 0U});
            }
        });
    }

  private:
    static std::uint64_t MemberAddress(const Group& group, std::uint64_t ordinal) {
        // The checked decision supplied this fixed-size run before its index
        // leaf was written. Records checked every append's offset for overflow.
        return group.first_member + ordinal * group_scratch::Records::Extent<kMemberBytes>;
    }

    static CommitGroupMember Member(const std::array<std::uint8_t, kMemberBytes>& bytes, std::uint64_t ordinal) {
        return DecodeCommitGroupMember(std::span(bytes).first<kCommitGroupMemberBytes>(), ordinal);
    }

    group_scratch::Records records_;
    GroupIndex groups_;
    OrdinalIndex ordinals_;
    CoordinateIndex coords_;
};

}  // namespace

CommitGroupRecoveryInputs CommitGroupCoordinator::DiscoverRecoveryMembership(const CommitGroupRecoveryVisitors& visits) const {
    if (!visits.group || !visits.member || !visits.undecided_frame || !visits.wal)
        throw std::invalid_argument("commit group recovery membership requires all visitors");
    const auto scratch = io_.NewRecoveryScratch();
    Membership membership(scratch);
    const auto inputs = DiscoverRecoveryInputs(
        [&](const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
            membership.Journal(record, certified, value);
        },
        [&](const CommitGroupWalFrame& frame) { membership.Wal(frame, visits.undecided_frame); }, visits.wal);
    membership.Visit(visits);
    return inputs;
}

}  // namespace chunkdb
