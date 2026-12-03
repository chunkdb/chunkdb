#include "commit_group_coordinator.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <map>
#include <stdexcept>
#include <string>
#include <utility>

#include "commit_group_scratch.hpp"

namespace chunkdb {
namespace {

using group_scratch::Load;
using group_scratch::Store;

constexpr std::size_t kIdBytes = CommitGroupId{}.size();
constexpr std::size_t kMemberBytes = kCommitGroupMemberBytes + kIdBytes + 1U;
constexpr auto kCoverageKeyBytes = decltype(EncodeCommitOwnerCoverageKey(CommitOwnerCoverageKey{})){}.size();
using GroupIndex = group_scratch::Index<kIdBytes, 124U>;
using OrdinalIndex = group_scratch::Index<kIdBytes + 8U, 1U>;
using CoordinateIndex = group_scratch::Index<2U * kIdBytes + 24U, 1U>;
using DecisionOrder = group_scratch::Index<8U, kIdBytes>;
using ReplayCoordinates = group_scratch::Index<kCoverageKeyBytes, 32U>;
using ReplayCuts = group_scratch::Index<kCoverageKeyBytes + 8U, crypto::Sha256Digest{}.size()>;

#ifdef CHUNKDB_FAILPOINTS
thread_local std::function<void(const CommitGroupMember&)> coordinate_replay_observer;
#endif

struct Group {
    CommitGroupRecoveryGroup evidence{};
    std::uint64_t first_member = 0U;
    bool live_mismatch = false;
    std::uint64_t decision_bytes = 0U;
    crypto::Sha256Digest receipt_sha256{};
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
    bytes[83] = group.live_mismatch ? 1U : 0U;
    Store(bytes, 84U, group.decision_bytes);
    std::copy(group.receipt_sha256.begin(), group.receipt_sha256.end(), bytes.begin() + 92U);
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
    group.live_mismatch = bytes[83] != 0U;
    group.decision_bytes = Load<std::uint64_t>(bytes, 84U);
    std::copy_n(bytes.begin() + 92U, group.receipt_sha256.size(), group.receipt_sha256.begin());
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

ReplayCuts::Key CutKey(const ReplayCoordinates::Key& coordinate, std::uint64_t offset) {
    ReplayCuts::Key key{};
    std::copy(coordinate.begin(), coordinate.end(), key.begin());
    Store(key, coordinate.size(), offset);
    return key;
}

[[noreturn]] void Bad(const char* reason) { throw std::runtime_error(std::string("commit group recovery: ") + reason); }

class Membership {
  public:
    explicit Membership(const CommitGroupScratchIo& io)
        : records_(io), groups_(records_), ordinals_(records_), coords_(records_), required_(records_),
          replay_coordinates_(records_), replay_cuts_(records_) {}

    void Journal(const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
        Group group;
        if (const auto* decision = std::get_if<CommitGroupDecision>(&value)) {
            group.evidence.decision_offset = record.offset;
            group.evidence.decision_sha256 = record.sha256;
            group.evidence.decision_certified = certified;
            group.evidence.durability = decision->durability;
            group.evidence.member_count = decision->members.size();
            group.decision_bytes = record.bytes;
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
            group.receipt_sha256 = record.sha256;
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

    // Prove the complete ordered dependency graph before replaying any peer
    // WAL. Replay is local to each coordinate and all its results stay private
    // until every required member and prefix cut passes.
    template <typename CheckSelection, typename Replay> void ReplayRequired(const CheckSelection& check_selection, const Replay& replay) {
        while (pending_ != 0U) {
            const auto link = records_.Read<8U + kIdBytes>(pending_);
            pending_ = Load<std::uint64_t>(link, 0U);
            CommitGroupId id{};
            std::copy_n(link.begin() + 8U, kIdBytes, id.begin());
            const auto group = FindGroup(id);
            const auto& evidence = group.evidence;
            if (evidence.member_count != evidence.changed_count)
                Bad("observation WAL dependency needs proof for its observed members");
            if (group.live_mismatch) Bad("observation WAL group live member exact frame differs from decision");
            if (evidence.live_frames != evidence.member_count) Bad("observation WAL group has missing live members");
            check_selection(group);
            for (std::uint64_t ordinal = 0U; ordinal < evidence.member_count; ++ordinal) {
                const auto bytes = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
                CommitGroupId prior{};
                std::copy_n(bytes.begin() + kCommitGroupMemberBytes, kIdBytes, prior.begin());
                // Every earlier frame is reached through its immediate
                // successor. Decision order and required durability are transitive.
                if (prior != CommitGroupId{}) Schedule(Earlier(prior, evidence.decision_offset, DurableBy(evidence)));
            }
        }

        required_.VisitLeaves([&](const DecisionOrder::Key&, const CommitGroupId& id) {
            const auto group = FindGroup(id);
            for (std::uint64_t ordinal = 0U; ordinal < group.evidence.member_count; ++ordinal) {
                const auto address = MemberAddress(group, ordinal);
                ScheduleReplay(address, ordinal, Member(records_.Read<kMemberBytes>(address), ordinal));
            }
        });

        replay_coordinates_.VisitLeaves([&](const ReplayCoordinates::Key& key, const ReplayCoordinates::Value& value) {
            const auto last = ReadReplayMember(value);
            auto frames_left = Load<std::uint64_t>(value, kReplayFrames);
            auto cuts_left = Load<std::uint64_t>(value, kReplayCuts);
            replay(last, [&](const CommitGroupWalFrame& frame) {
                const auto group = FindGroup(frame.group.id);
                if (frames_left == 0U || !required_.Find(OrderKey(group.evidence.decision_offset)))
                    Bad("unexpected GROUP frame in dependency replay");
                // Matching the exact offset prevents counting a member
                // twice as the cursor advances.
                MatchFrame(group, frame);
                --frames_left;
            }, [&](std::uint64_t offset, const crypto::Sha256& running) {
                if (cuts_left == 0U) return;
                if (const auto expected = replay_cuts_.Find(CutKey(key, offset))) {
                    auto prefix = running;
                    if (prefix.Finish() != *expected) Bad("certified WAL prefix digest differs during replay");
                    --cuts_left;
                }
            });
            if (frames_left != 0U) Bad("missing exact recovery member from replay");
            if (cuts_left != 0U) Bad("certified WAL prefix ends inside a frame or header");
        });
        replay_complete_ = true;
    }

    void RequireReplayed(const CommitGroupWalFrame& frame, std::uint64_t before, std::uint64_t durable_before) const {
        const auto group = Earlier(frame.group.id, before, durable_before);
        if (!replay_complete_ || !required_.Find(OrderKey(group.evidence.decision_offset)))
            Bad("WAL group frame requires replayed earlier members");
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
    static constexpr std::size_t kReplayAddress = 0U;
    static constexpr std::size_t kReplayOrdinal = 8U;
    static constexpr std::size_t kReplayFrames = 16U;
    static constexpr std::size_t kReplayCuts = 24U;

    CommitGroupMember ReadReplayMember(const ReplayCoordinates::Value& value) const {
        return Member(records_.Read<kMemberBytes>(Load<std::uint64_t>(value, kReplayAddress)),
            Load<std::uint64_t>(value, kReplayOrdinal));
    }

    void ScheduleReplay(std::uint64_t address, std::uint64_t ordinal, const CommitGroupMember& member) {
        const auto key = EncodeCommitOwnerCoverageKey({member.table_epoch, member.dims, member.coord});
        const auto existing = replay_coordinates_.Find(key);
        auto value = existing.value_or(ReplayCoordinates::Value{});
        if (existing) {
            const auto previous = ReadReplayMember(value);
            if (previous.frame_offset + previous.frame_bytes > member.frame_offset)
                Bad("WAL member order conflicts with journal decision order");
            if (previous.rollback_base != member.rollback_base)
                Bad("WAL dependency members disagree on the rollback anchor");
        }
        Store(value, kReplayAddress, address);
        Store(value, kReplayOrdinal, ordinal);
        Store(value, kReplayFrames, Load<std::uint64_t>(value, kReplayFrames) + 1U);
        if (const auto& prefix = member.certified_prefix; prefix.bytes != 0U) {
            const auto cut = CutKey(key, prefix.bytes);
            if (const auto digest = replay_cuts_.Find(cut)) {
                if (*digest != prefix.sha256) Bad("conflicting certificates for one WAL prefix");
            } else {
                replay_cuts_.Put(cut, prefix.sha256);
                Store(value, kReplayCuts, Load<std::uint64_t>(value, kReplayCuts) + 1U);
            }
        }
        replay_coordinates_.Put(key, value);
    }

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
    ReplayCoordinates replay_coordinates_;
    ReplayCuts replay_cuts_;
    std::uint64_t pending_ = 0U;
    bool replay_complete_ = false;
};

}  // namespace

#ifdef CHUNKDB_FAILPOINTS
void SetRecoveryCoordinateReplayObserverForTests(std::function<void(const CommitGroupMember&)> observer) {
    coordinate_replay_observer = std::move(observer);
}
#endif

void CommitGroupCoordinator::VerifyObservationPrefix(std::string_view table, const CommitOwnerRootArtifact& owner,
    const CommitOwnerObservation& capsule, std::uint64_t observation_offset, std::optional<std::uint64_t> durable_before,
    const crypto::Sha256Digest& journal_binding, const CommitOwnerCounterProof& counter) const {
    std::optional<CommitGroupScratchIo> scratch;
    std::optional<Membership> membership;
    io_.VerifyObservationSource(table, capsule, [&](const CommitGroupWalFrame& frame) {
        if (!durable_before) Bad("observation WAL group needs checkpoint durability admission");
        if (!membership) {
            scratch.emplace(io_.NewRecoveryScratch());
            membership.emplace(*scratch);
            crypto::Sha256Digest binding{};
            const auto selection = AdmitJournalSelection(owner.value, [&](const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
                membership->Journal(record, certified, value);
            }, &binding);
            if (binding != journal_binding) Bad("selected journal changed during observation group admission");
            if (selection.counter != counter) Bad("selected counter changed during observation group admission");

            CommitGroupId prior{};
            std::map<StoreId, std::string> tables;
            const auto inventory = DiscoverLiveWals([&](const CommitGroupWalFrame& live) {
                membership->ObservationWal(live, prior);
                prior = live.group.id;
            }, [&](const auto&) { prior = {}; },
                [&](const StoreId& epoch, std::string_view name) { tables.emplace(epoch, name); });
            if (inventory.owner != owner.reference) Bad("canonical owner changed during observation group admission");

            io_.ScanObservationWalGroups(table, capsule, [&](const CommitGroupWalFrame& required) {
                membership->RequireObservedFrame(required, observation_offset, *durable_before);
            });
            const auto journal = io_.OpenJournalReadOnly(selection.journal.value.context);
            membership->ReplayRequired(
                [&](const Group& group) {
                    const auto& evidence = group.evidence;
                    const CommitJournalRecord decision{evidence.decision_offset, group.decision_bytes,
                        CommitRecordKind::kDecision, evidence.id, evidence.decision_sha256};
                    std::optional<CommitOwnerJournalRecord> receipt;
                    if (evidence.receipt_certified) {
                        receipt = CommitOwnerJournalRecord{journal.context(), CommitRecordKind::kReceipt,
                            evidence.receipt_offset, kCommitReceiptBytes, group.receipt_sha256};
                    }
                    io_.VerifySelectedRecoveryDependency(owner.value, journal, decision, receipt);
                },
                [&](const CommitGroupMember& last, const CommitGroupWalFrameVisitor& require_group,
                    const CommitGroupWalBoundaryVisitor& visit_boundary) {
                    const auto source = tables.find(last.table_epoch);
                    if (source == tables.end()) Bad("WAL dependency epoch has no admitted managed table");
#ifdef CHUNKDB_FAILPOINTS
                    if (coordinate_replay_observer) coordinate_replay_observer(last);
#endif
                    io_.VerifyRecoveryCoordinateReplay(source->second, last, require_group, visit_boundary);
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
