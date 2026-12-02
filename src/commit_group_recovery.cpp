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
constexpr std::size_t kMemberBytes = kCommitGroupMemberBytes + kIdBytes + 1U;
using GroupIndex = group_scratch::Index<kIdBytes, 86U>;
using OrdinalIndex = group_scratch::Index<kIdBytes + 8U, 1U>;
using CoordinateIndex = group_scratch::Index<2U * kIdBytes + 24U, 1U>;
using DecisionOrder = group_scratch::Index<8U, kIdBytes>;

struct Group {
    CommitGroupRecoveryGroup evidence{};
    std::uint64_t first_member = 0U;
    bool single_table = false;
    bool live_mismatch = false;
    bool replayed = false;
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
    bytes[83] = group.single_table ? 1U : 0U;
    bytes[84] = group.live_mismatch ? 1U : 0U;
    bytes[85] = group.replayed ? 1U : 0U;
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
    group.single_table = bytes[83] != 0U;
    group.live_mismatch = bytes[84] != 0U;
    group.replayed = bytes[85] != 0U;
    return group;
}

DecisionOrder::Key OrderKey(std::uint64_t offset) {
    DecisionOrder::Key key{};
    for (std::size_t i = 0U; i < key.size(); ++i) key[key.size() - 1U - i] = static_cast<std::uint8_t>(offset >> (8U * i));
    return key;
}

std::uint64_t DurableBy(const CommitGroupRecoveryGroup& group) {
    if (group.durability == CommitGroupDurability::kSynced && group.decision_certified) return group.decision_offset;
    return group.receipt_certified ? group.receipt_offset : 0U;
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
    explicit Membership(const CommitGroupScratchIo& io)
        : records_(io), groups_(records_), ordinals_(records_), coords_(records_), required_(records_) {}

    void Journal(const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
        Group group;
        if (const auto* decision = std::get_if<CommitGroupDecision>(&value)) {
            group.evidence.decision_offset = record.offset;
            group.evidence.decision_sha256 = record.sha256;
            group.evidence.decision_certified = certified;
            group.evidence.durability = decision->durability;
            group.evidence.member_count = decision->members.size();
            group.single_table = decision->versions.size() == 1U;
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
            if (const auto* reason = AddLive(group, frame, {})) Bad(reason);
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
            ++group.evidence.live_frames;
        }
        groups_.Put(ref.id, EncodeGroup(group));
    }

    // Observe all WALs once. A membership mismatch is only part of this point
    // proof if its group is in the observation's dependency closure.
    void ObservationWal(const CommitGroupWalFrame& frame, const CommitGroupId& prior) {
        const auto existing = groups_.Find(frame.group.id);
        if (!existing) return;
        auto group = DecodeGroup(frame.group.id, *existing);
        if (AddLive(group, frame, prior)) group.live_mismatch = true;
        groups_.Put(frame.group.id, EncodeGroup(group));
    }

    void RequireObservedFrame(const CommitGroupWalFrame& frame, std::uint64_t before, std::uint64_t durable_before) {
        const auto group = Earlier(frame.group.id, before, durable_before);
        MatchFrame(group, frame);
        Schedule(group);
    }

    // Expand the closure using a scratch-backed work list, then replay it in
    // ascending decision order. Admitting one group never enters another.
    template <typename Replay> void ReplayRequired(const StoreId& epoch, const Replay& replay) {
        while (pending_ != 0U) {
            const auto link = records_.Read<8U + kIdBytes>(pending_);
            pending_ = Load<std::uint64_t>(link, 0U);
            CommitGroupId id{};
            std::copy_n(link.begin() + 8U, kIdBytes, id.begin());
            const auto group = FindGroup(id);
            const auto& evidence = group.evidence;
            if (!group.single_table || evidence.member_count != evidence.changed_count)
                Bad("observation WAL group needs all changed members in its table");
            if (group.live_mismatch) Bad("observation WAL group live member exact frame differs from decision");
            if (evidence.live_frames != evidence.member_count) Bad("observation WAL group has missing live members");
            for (std::uint64_t ordinal = 0U; ordinal < evidence.member_count; ++ordinal) {
                const auto bytes = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
                if (Member(bytes, ordinal).table_epoch != epoch) Bad("observation WAL group needs all changed members in its table");
                CommitGroupId prior{};
                std::copy_n(bytes.begin() + kCommitGroupMemberBytes, kIdBytes, prior.begin());
                if (prior != CommitGroupId{}) Schedule(Earlier(prior, evidence.decision_offset, DurableBy(evidence)));
            }
        }

        required_.VisitLeaves([&](const DecisionOrder::Key&, const CommitGroupId& id) {
            auto group = FindGroup(id);
            const auto& evidence = group.evidence;
            for (std::uint64_t ordinal = 0U; ordinal < evidence.member_count; ++ordinal) {
                const auto bytes = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
                replay(CommitGroupRecoveryMember{id, ordinal, Member(bytes, ordinal), true}, evidence.member_count,
                    [&](const CommitGroupWalFrame& frame) {
                        RequireReplayed(frame, evidence.decision_offset, DurableBy(evidence));
                    });
            }
            group.replayed = true;
            groups_.Put(id, EncodeGroup(group));
        });
    }

    void RequireReplayed(const CommitGroupWalFrame& frame, std::uint64_t before, std::uint64_t durable_before) const {
        const auto group = Earlier(frame.group.id, before, durable_before);
        if (!group.replayed) Bad("WAL group frame requires replayed earlier members");
        MatchFrame(group, frame);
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
    Group FindGroup(const CommitGroupId& id) const {
        const auto found = groups_.Find(id);
        if (!found) Bad("WAL group frame requires directory admission: missing earlier decision");
        return DecodeGroup(id, *found);
    }

    Group Earlier(const CommitGroupId& id, std::uint64_t before, std::uint64_t durable_before) const {
        auto group = FindGroup(id);
        const auto& evidence = group.evidence;
        if (evidence.decision_offset >= before) Bad("WAL group decision is not earlier than the observation or dependent group");
        if (!evidence.decision_certified) Bad("observation WAL group needs a certified decision");
        const auto settled = DurableBy(evidence);
        if (durable_before != 0U && (settled == 0U || settled >= durable_before))
            Bad("WAL group dependency lacks earlier certified durability");
        return group;
    }

    void Schedule(const Group& group) {
        const auto key = OrderKey(group.evidence.decision_offset);
        if (required_.Find(key)) return;
        required_.Put(key, group.evidence.id);
        std::array<std::uint8_t, 8U + kIdBytes> link{};
        Store(link, 0U, pending_);
        std::copy(group.evidence.id.begin(), group.evidence.id.end(), link.begin() + 8U);
        pending_ = records_.Append(link);
    }

    const char* AddLive(Group& group, const CommitGroupWalFrame& frame, const CommitGroupId& prior) {
        const auto ordinal = frame.group.member_ordinal;
        if (frame.group.member_count != group.evidence.member_count || ordinal >= group.evidence.member_count)
            return "WAL member count or ordinal differs within the group";
        const auto address = MemberAddress(group, ordinal);
        auto bytes = records_.Read<kMemberBytes>(address);
        if (bytes.back() != 0U) return "duplicate live WAL member ordinal";
        if (const auto* reason = CommitGroupWalMemberMismatch(Member(bytes, ordinal), frame)) return reason;
        std::copy(prior.begin(), prior.end(), bytes.begin() + kCommitGroupMemberBytes);
        bytes.back() = 1U;
        records_.Replace(address, bytes);
        ++group.evidence.live_frames;
        return nullptr;
    }

    void MatchFrame(const Group& group, const CommitGroupWalFrame& frame) const {
        const auto ordinal = frame.group.member_ordinal;
        if (frame.group.member_count != group.evidence.member_count || ordinal >= group.evidence.member_count)
            Bad("WAL member count or ordinal differs within the group");
        const auto bytes = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
        ValidateCommitGroupWalMember(Member(bytes, ordinal), frame);
    }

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
    DecisionOrder required_;
    std::uint64_t pending_ = 0U;
};

}  // namespace

void CommitGroupCoordinator::VerifyObservationPrefix(std::string_view table, const CommitOwnerRootArtifact& owner,
    const CommitOwnerObservation& capsule, std::uint64_t observation_offset, std::optional<std::uint64_t> durable_before,
    const crypto::Sha256Digest& journal_binding) const {
    std::optional<CommitGroupScratchIo> scratch;
    std::optional<Membership> membership;
    io_.VerifyObservationSource(table, capsule, [&](const CommitGroupWalFrame& frame) {
        if (!durable_before) Bad("observation WAL group needs checkpoint durability admission");
        if (!membership) {
            scratch.emplace(io_.NewRecoveryScratch());
            membership.emplace(*scratch);
            crypto::Sha256Digest binding{};
            (void)AdmitJournalSelection(owner.value, [&](const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
                membership->Journal(record, certified, value);
            }, &binding);
            if (binding != journal_binding) Bad("selected journal changed during observation group admission");

            CommitGroupId prior{};
            const auto inventory = DiscoverLiveWals([&](const CommitGroupWalFrame& live) {
                membership->ObservationWal(live, prior);
                prior = live.group.id;
            }, [&](const auto&) { prior = {}; });
            if (inventory.owner != owner.reference) Bad("canonical owner changed during observation group admission");

            io_.ScanObservationWalGroups(table, capsule, [&](const CommitGroupWalFrame& required) {
                membership->RequireObservedFrame(required, observation_offset, *durable_before);
            });
            membership->ReplayRequired(capsule.member.coverage.table_epoch,
                [&](const CommitGroupRecoveryMember& member, std::uint64_t count, const CommitGroupWalFrameVisitor& earlier) {
                    io_.VerifyRecoveryMemberReplay(table, member, count, earlier);
                });
            ValidateLiveWalInventory(inventory);
        }
        membership->RequireReplayed(frame, observation_offset, *durable_before);
    });
}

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
