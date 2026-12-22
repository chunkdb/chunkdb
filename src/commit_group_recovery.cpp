#include "commit_group_coordinator.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <map>
#include <set>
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
using GroupIndex = group_scratch::Index<kIdBytes, 142U>;
using OrdinalIndex = group_scratch::Index<kIdBytes + 8U, 1U>;
using ObservationRefs = group_scratch::Index<kIdBytes + 8U, 8U + crypto::Sha256Digest{}.size()>;
using CoordinateIndex = group_scratch::Index<2U * kIdBytes + 24U, 1U>;
using DecisionOrder = group_scratch::Index<8U, kIdBytes>;
using ReplayCoordinates = group_scratch::Index<kCoverageKeyBytes, 32U>;
using ReplayCuts = group_scratch::Index<kCoverageKeyBytes + 8U, crypto::Sha256Digest{}.size()>;
using RollbackCoordinates = group_scratch::Index<kCoverageKeyBytes, 24U>;
using RecoveryWals = group_scratch::Index<kCoverageKeyBytes, 33U>;
using GroupLinks = group_scratch::Index<kIdBytes, 8U>;
using RetainedGroups = group_scratch::Index<kIdBytes, 1U>;
using ImplicitRollback = group_scratch::Index<kIdBytes + 8U, kIdBytes>;

#ifdef CHUNKDB_FAILPOINTS
thread_local std::function<void(const CommitGroupMember&)> coordinate_replay_observer;
#endif

struct Group {
    CommitGroupRecoveryGroup evidence{};
    std::uint64_t first_member = 0U;
    bool live_mismatch = false;
    std::uint64_t decision_bytes = 0U;
    crypto::Sha256Digest receipt_sha256{};
    bool selected = false;
    std::uint64_t frames = 0U;
    std::uint64_t predecessors = 0U;

    bool HasDecision() const noexcept { return evidence.decision_offset != 0U || evidence.selected_seal; }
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
    bytes[124] = static_cast<std::uint8_t>((group.selected ? 1U : 0U) |
        (value.selected_seal ? 2U : 0U) | (value.complete_checkpoint ? 4U : 0U));
    bytes[125] = static_cast<std::uint8_t>(value.outcome);
    Store(bytes, 126U, group.frames);
    Store(bytes, 134U, group.predecessors);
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
    group.selected = (bytes[124] & 1U) != 0U;
    value.selected_seal = (bytes[124] & 2U) != 0U;
    value.complete_checkpoint = (bytes[124] & 4U) != 0U;
    value.outcome = static_cast<CommitGroupRecoveryOutcome>(bytes[125]);
    group.frames = Load<std::uint64_t>(bytes, 126U);
    group.predecessors = Load<std::uint64_t>(bytes, 134U);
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

bool HistoricalCheckpoint(const CommitGroupRecoveryGroup& group) {
    return group.selected_seal && !group.decision_certified && group.complete_checkpoint;
}

OrdinalIndex::Key OrdinalKey(const CommitGroupId& id, std::uint64_t ordinal) {
    OrdinalIndex::Key key{};
    std::copy(id.begin(), id.end(), key.begin());
    Store(key, kIdBytes, ordinal);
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
    explicit Membership(const CommitGroupScratchIo& io, bool joined = false, bool classify = false)
        : records_(io), groups_(records_), ordinals_(records_), coords_(records_), required_(records_),
          replay_coordinates_(records_), replay_cuts_(records_), proofs_(records_), observation_refs_(records_),
          rollback_coordinates_(records_), rollback_cuts_(records_), recovery_wals_(records_),
          dependents_(records_), retained_(records_), implicit_rollback_(records_), joined_(joined), classify_(classify) {}

    void Journal(const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
        Group group;
        if (const auto* decision = std::get_if<CommitGroupDecision>(&value)) {
            group.evidence.decision_offset = record.offset;
            group.evidence.decision_sha256 = record.sha256;
            group.evidence.decision_certified = certified;
            group.decision_bytes = record.bytes;
            StoreDecisionMembers(group, *decision);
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

    void Selected(const CommitOwnerGroupValue& selected, const CommitGroupDecision& decision) {
        Group group;
        if (const auto existing = groups_.Find(selected.group_id)) {
            group = DecodeGroup(selected.group_id, *existing);
            if (group.evidence.decision_sha256 != selected.decision_sha256)
                Bad("selected group decision differs from the discovered decision");
        } else {
            if (!std::holds_alternative<CommitOwnerSealSource>(selected.source))
                Bad("selected group has no discovered decision");
            group.evidence.decision_sha256 = selected.decision_sha256;
            StoreDecisionMembers(group, decision);
        }
        group.selected = true;
        group.evidence.selected_seal = std::holds_alternative<CommitOwnerSealSource>(selected.source);
        group.evidence.complete_checkpoint = selected.durability == CommitOwnerDurabilityProof::kCompleteCoverage;
        groups_.Put(selected.group_id, EncodeGroup(group));
    }

    void Checkpoint(const CommitOwnerMemberKey& member) { AddProof(member, kCheckpoint); }

    void Retain(const CommitGroupId& id) { retained_.Put(id, {1U}); }

    template <typename Verify>
    void VerifyImplicitOwners(std::uint64_t cut, const Verify& verify) {
        EachDecisionMember([&](const Group& group, const CommitOwnerMemberKey& key, const CommitGroupMember& member, bool live) {
            if (group.evidence.decision_offset == 0U || group.evidence.decision_offset < cut ||
                member.kind != CommitGroupMemberKind::kChanged) return;
            verify(member, live,
                [&](const CommitGroupId& owner) {
                    const auto earlier = FindGroup(owner);
                    RequireEarlierOffset(earlier.evidence, group.evidence.decision_offset);
                    implicit_rollback_.Put(OrdinalKey(key.group_id, key.ordinal), owner);
                    Retain(owner);
                },
                [&] { AddProof(key, kImplicitFeed); Retain(key.group_id); });
        });
    }

    void RequireKnownFrame(const CommitGroupWalFrame& frame, std::uint64_t cut = 0U) const {
        const auto group = FindGroup(frame.group.id);
        if (group.first_member == 0U || (cut != 0U && group.evidence.decision_offset < cut))
            Bad("feed archive GROUP frame has no admitted decision above the selected cut");
        MatchFrame(group, frame);
    }

    void SelectObservation(const CommitOwnerMemberKey& member, const CommitOwnerObjectRef& ref) {
        ObservationRefs::Value value{};
        Store(value, 0U, ref.bytes);
        std::copy(ref.sha256.begin(), ref.sha256.end(), value.begin() + 8U);
        observation_refs_.Put(OrdinalKey(member.group_id, member.ordinal), value);
    }

    void RequireRollback(const CommitOwnerMemberKey& member) { AddProof(member, kRequiredRollback); }

    void PrepareRollbackProofs() {
        EachDecisionMember([&](const Group& group, const CommitOwnerMemberKey& key, const CommitGroupMember& member, bool) {
            if (!NeedsRollback(key, member)) return;
            const auto coordinate = EncodeCommitOwnerCoverageKey({member.table_epoch, member.dims, member.coord});
            const auto existing = rollback_coordinates_.Find(coordinate);
            auto proof = existing.value_or(RollbackCoordinates::Value{});
            if (existing) {
                if (RollbackMember(proof).rollback_base != member.rollback_base)
                    Bad("recovery members disagree on the rollback anchor");
            } else {
                Store(proof, 0U, MemberAddress(group, key.ordinal));
                Store(proof, 8U, key.ordinal);
            }
            const auto& certificate = member.certified_prefix;
            if (certificate.bytes != 0U) {
                const auto cut = CutKey(coordinate, certificate.bytes);
                if (const auto digest = rollback_cuts_.Find(cut)) {
                    if (*digest != certificate.sha256) Bad("conflicting certificates for one WAL prefix");
                } else {
                    rollback_cuts_.Put(cut, certificate.sha256);
                    Store(proof, 16U, Load<std::uint64_t>(proof, 16U) + 1U);
                }
            }
            rollback_coordinates_.Put(coordinate, proof);
        });
    }

    void VerifyRollbackBoundary(const CommitOwnerCoverageKey& key, std::uint64_t offset, const crypto::Sha256& running) {
        const auto coordinate = EncodeCommitOwnerCoverageKey(key);
        auto proof = rollback_coordinates_.Find(coordinate);
        if (!proof) return;
        const auto left = Load<std::uint64_t>(*proof, 16U);
        if (left == 0U) return;
        if (const auto digest = rollback_cuts_.Find(CutKey(coordinate, offset))) {
            auto prefix = running;
            if (prefix.Finish() != *digest) Bad("certified pre-group WAL prefix digest differs");
            Store(*proof, 16U, left - 1U);
            rollback_coordinates_.Put(coordinate, *proof);
        }
    }

    template <typename Table, typename Verify>
    void VerifyRollbackAnchors(const Table& table_for, const Verify& verify, const std::set<StoreId>& history) {
        rollback_coordinates_.VisitLeaves([&](const auto&, const RollbackCoordinates::Value& proof) {
            if (Load<std::uint64_t>(proof, 16U) != 0U)
                Bad("certified pre-group WAL prefix is missing or ends outside a complete boundary");
            auto member = RollbackMember(proof);
            // The pinned live scan already validated every certified cut.
            member.certified_prefix = {};
            verify(table_for(member.table_epoch), member);
        });
        EachDecisionMember([&](const Group&, const CommitOwnerMemberKey& key, const CommitGroupMember& member, bool) {
            if (history.contains(member.table_epoch)) {
                if ((member.revision != 0U && (Proofs(key) & kCheckpoint) == 0U) || NeedsRollback(key, member))
                    Bad("history-only decision member lacks checkpoint coverage");
                return;
            }
            (void)table_for(member.table_epoch);
            if (NeedsRollback(key, member)) AddProof(key, kNativeRollback);
        });
    }

    template <typename Visit>
    void VisitRequiredObservations(const Visit& visit) const {
        EachDecisionMember([&](const Group& group, const CommitOwnerMemberKey& key, const CommitGroupMember& member, bool) {
            if ((!classify_ && !group.selected) || member.kind != CommitGroupMemberKind::kObserved || member.revision == 0U ||
                (Proofs(key) & kCheckpoint) != 0U) return;
            const auto ref = observation_refs_.Find(OrdinalKey(key.group_id, key.ordinal));
            CommitOwnerObjectRef capsule{};
            if (ref) {
                capsule = {CommitOwnerObjectKind::kObservation, Load<std::uint64_t>(*ref, 0U), {}};
                std::copy_n(ref->begin() + 8U, capsule.sha256.size(), capsule.sha256.begin());
            } else if (!classify_) Bad("native observation has no selected capsule");
            visit(group.evidence, key, member, capsule);
        });
    }

    void Observation(const CommitOwnerMemberKey& member) { AddProof(member, kNativeObservation); }

    void RecordWal(const CommitGroupLiveWal& wal) {
        if (!classify_ || wal.history_only) return;
        const auto key = EncodeCommitOwnerCoverageKey({wal.table_epoch, wal.dims, wal.coord});
        RecoveryWals::Value value{};
        Store(value, kWalMeasured, wal.measured_bytes);
        Store(value, kWalComplete, wal.scan.complete_bytes);
        Store(value, kWalKeep, wal.scan.complete_bytes);
        value[kWalRemove] = wal.scan.end == CommitGroupWalEnd::kInterruptedCreation ? 1U : 0U;
        recovery_wals_.Put(key, value);
    }

    void RecordObservationDependency(const CommitGroupWalFrame& frame, const CommitGroupRecoveryGroup& observation) {
        auto group = FindGroup(observation.id);
        auto source = FindGroup(frame.group.id);
        if (source.HasDecision()) MatchFrame(source, frame);
        RecordDependency(frame.group.id, group);
        if (HistoricalCheckpoint(observation) && !source.evidence.complete_checkpoint) group.live_mismatch = true;
        groups_.Put(observation.id, EncodeGroup(group));
    }

    // Every rejected group queues its complete set of live frames. Cutting
    // at any of those frames reaches later groups on that WAL through the
    // immediate-successor links. Observation prefixes add cross-WAL links.
    void Classify() {
        using Outcome = CommitGroupRecoveryOutcome;
        if (needs_cycle_check_) CheckDependencyOrder();
        std::uint64_t rollback_pending = 0U;
        groups_.VisitLeaves([&](const CommitGroupId& id, const GroupIndex::Value& raw) {
            auto group = DecodeGroup(id, raw);
            bool missing = !group.HasDecision();
            const bool retired_seal = group.evidence.selected_seal && !group.evidence.decision_certified;
            bool checkpoint = false;
            bool replay = false;
            bool observed = false;
            for (std::uint64_t ordinal = 0U; group.HasDecision() && ordinal < group.evidence.member_count; ++ordinal) {
                const auto bytes = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
                const auto member = Member(bytes, ordinal);
                const CommitOwnerMemberKey key{id, ordinal};
                if ((Proofs(key) & kCheckpoint) != 0U) {
                    checkpoint = true;
                } else if (retired_seal && member.revision != 0U) {
                    group.live_mismatch = true;
                } else if (member.kind == CommitGroupMemberKind::kChanged) {
                    if (bytes.back() != 0U) {
                        replay = true;
                    } else {
                        missing = true;
                        const auto wal = recovery_wals_.Find(EncodeCommitOwnerCoverageKey({member.table_epoch, member.dims, member.coord}));
                        if (wal && Load<std::uint64_t>(*wal, kWalComplete) > member.frame_offset) group.live_mismatch = true;
                    }
                } else if (member.revision != 0U) {
                    observed = true;
                    if ((Proofs(key) & kNativeObservation) == 0U) missing = true;
                }
            }
            if (checkpoint) Retain(id);
            if (group.live_mismatch || (missing && Protected(group))) {
                group.evidence.outcome = Outcome::kConflicting;
            } else if (missing) {
                group.evidence.outcome = Outcome::kIncomplete;
                PushGroup(rollback_pending, id);
            } else {
                group.evidence.outcome = checkpoint && !replay && !observed ? Outcome::kSuperseded : Outcome::kComplete;
            }
            groups_.Put(id, EncodeGroup(group));
        });

        while (rollback_pending != 0U) {
            const auto id = PopGroup(rollback_pending);
            const auto group = FindGroup(id);
            for (auto link = group.frames; link != 0U;) {
                const auto frame = records_.Read<kRollbackFrameBytes>(link);
                RecoveryWals::Key key{};
                std::copy_n(frame.begin(), key.size(), key.begin());
                auto wal = recovery_wals_.Find(key);
                if (!wal) Bad("rollback frame lacks a native WAL");
                const auto offset = Load<std::uint64_t>(frame, kRollbackFrameOffset);
                if (offset < Load<std::uint64_t>(*wal, kWalKeep)) {
                    Store(*wal, kWalKeep, offset);
                    Store(*wal, kWalFirstRemovedRevision, Load<std::uint64_t>(frame, kRollbackFrameRevision));
                    recovery_wals_.Put(key, *wal);
                }
                link = Load<std::uint64_t>(frame, kRollbackFrameNext);
            }
            auto link = FirstDependent(id);
            while (link != 0U) {
                const auto child = PopGroup(link);
                auto rejected = FindGroup(child);
                if (rejected.evidence.outcome == Outcome::kComplete || rejected.evidence.outcome == Outcome::kSuperseded) {
                    rejected.evidence.outcome = Protected(rejected) ? Outcome::kConflicting : Outcome::kIncomplete;
                    groups_.Put(child, EncodeGroup(rejected));
                    if (rejected.evidence.outcome == Outcome::kIncomplete) PushGroup(rollback_pending, child);
                }
            }
        }
        groups_.VisitLeaves([&](const CommitGroupId& id, const GroupIndex::Value& raw) {
            if (DecodeGroup(id, raw).evidence.outcome == Outcome::kConflicting)
                Bad("conflicting whole-group recovery outcome");
        });
        rollback_cuts_.VisitLeaves([&](const ReplayCuts::Key& cut, const auto&) {
            RecoveryWals::Key key{};
            std::copy_n(cut.begin(), key.size(), key.begin());
            const auto wal = recovery_wals_.Find(key);
            if (!wal || Load<std::uint64_t>(*wal, kWalKeep) < Load<std::uint64_t>(cut, key.size()))
                Bad("dependent rollback cut crosses a certified WAL prefix");
        });
    }

    void RequireClassifiedFrame(const CommitGroupWalFrame& frame) const {
        const auto group = FindGroup(frame.group.id);
        if (group.evidence.outcome != CommitGroupRecoveryOutcome::kComplete &&
            group.evidence.outcome != CommitGroupRecoveryOutcome::kSuperseded)
            Bad("WAL replay reached a group rejected by recovery classification");
        MatchFrame(group, frame);
    }

    template <typename Replay>
    void VerifyClassifiedReplay(const Replay& replay) {
        EachDecisionMember([&](const Group& group, const CommitOwnerMemberKey& key, const CommitGroupMember& member, bool live) {
            if (ReplayMember(group, key, live))
                ScheduleReplay(MemberAddress(group, key.ordinal), key.ordinal, member, false);
        });
        replay_coordinates_.VisitLeaves([&](const ReplayCoordinates::Key& key, const ReplayCoordinates::Value& value) {
            auto frames_left = Load<std::uint64_t>(value, kReplayFrames);
            auto cuts_left = Load<std::uint64_t>(value, kReplayCuts);
            replay(ReadReplayMember(value), [&](const CommitGroupWalFrame& frame) {
                RequireClassifiedFrame(frame);
                CountReplayMember(frame, frames_left);
            }, [&](std::uint64_t offset, const crypto::Sha256& running) {
                CheckReplayBoundary(key, offset, running, cuts_left);
            });
            RequireCompleteReplay(frames_left, cuts_left);
        });
    }

    void VisitCuts(const std::function<void(const CommitGroupRecoveryCut&)>& visit) const {
        if (!visit) return;
        recovery_wals_.VisitLeaves([&](const RecoveryWals::Key& key, const RecoveryWals::Value& bytes) {
            const auto measured = Load<std::uint64_t>(bytes, kWalMeasured);
            const auto keep = Load<std::uint64_t>(bytes, kWalKeep);
            const bool remove = bytes[kWalRemove] != 0U;
            if (remove || keep < measured)
                visit({DecodeCommitOwnerCoverageKey(key), measured, keep, remove,
                    Load<std::uint64_t>(bytes, kWalFirstRemovedRevision)});
        });
    }

    void Wal(const CommitGroupWalFrame& frame, const CommitGroupWalFrameVisitor& visit_undecided,
        const CommitGroupId& prior = {}, bool history = false) {
        const auto& ref = frame.group;
        const auto existing = groups_.Find(ref.id);
        Group group;
        if (existing) {
            group = DecodeGroup(ref.id, *existing);
        } else {
            group.evidence.member_count = ref.member_count;
        }
        if (history && (group.first_member == 0U || (Proofs({ref.id, ref.member_ordinal}) & kCheckpoint) == 0U))
            Bad("history-only WAL frame lacks selected checkpoint ownership");
        if (ref.member_count != group.evidence.member_count || ref.member_ordinal >= group.evidence.member_count) {
            if (!classify_) Bad("WAL member count or ordinal differs within the group");
            group.live_mismatch = true;
        }
        if (group.HasDecision()) {
            if (const auto* reason = AddLive(group, frame, prior)) {
                if (!classify_) Bad(reason);
                group.live_mismatch = true;
            }
        } else {
            // An unchecked count can be enormous. Index only extant ordinals
            // and coordinates, and never synthesize unseen members.
            const auto ordinal = OrdinalKey(ref.id, ref.member_ordinal);
            const auto coord = CoordinateKey(frame);
            if (ordinals_.Find(ordinal)) Bad("duplicate undecided WAL member ordinal");
            if (coords_.Find(coord)) Bad("duplicate undecided WAL member coordinate");
            ordinals_.Put(ordinal, {1U});
            coords_.Put(coord, {1U});
            visit_undecided(frame);
            ++group.evidence.live_frames;
        }
        if (classify_ && !history) {
            const auto coordinate = EncodeCommitOwnerCoverageKey({frame.table_epoch, frame.dims, frame.coord});
            std::array<std::uint8_t, kRollbackFrameBytes> entry{};
            std::copy(coordinate.begin(), coordinate.end(), entry.begin());
            Store(entry, kRollbackFrameOffset, frame.offset);
            Store(entry, kRollbackFrameRevision, frame.revision);
            Store(entry, kRollbackFrameNext, group.frames);
            group.frames = records_.Append(entry);
            group.evidence.id = ref.id;
            if (prior != CommitGroupId{} && prior != ref.id) RecordDependency(prior, group);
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

    void RequireObservationDependency(const CommitGroupWalFrame& frame, const CommitGroupRecoveryGroup& observation,
        bool replayed) {
        if (frame.group.id == observation.id) Bad("observation WAL contains a member of its own group");
        if (observation.selected_seal && !observation.decision_certified) {
            const auto group = FindGroup(frame.group.id);
            RequireEarlierOffset(group.evidence, observation.decision_offset);
            if (!group.evidence.complete_checkpoint) Bad("sealed observation dependency lacks complete checkpoint coverage");
            MatchFrame(group, frame);
        } else if (replayed) {
            RequireReplayed(frame, observation.decision_offset, DurableBy(observation));
        } else {
            RequireObservedFrame(frame, observation.decision_offset, DurableBy(observation));
        }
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
            if (!joined_ && evidence.member_count != evidence.changed_count)
                Bad("observation WAL dependency needs proof for its observed members");
            if (group.live_mismatch) Bad("observation WAL group live member exact frame differs from decision");
            if (!joined_ && evidence.live_frames != evidence.member_count) Bad("observation WAL group has missing live members");
            check_selection(group);
            for (std::uint64_t ordinal = 0U; ordinal < evidence.member_count; ++ordinal) {
                const auto bytes = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
                const auto member = Member(bytes, ordinal);
                const bool checkpoint = (Proofs({id, ordinal}) & kCheckpoint) != 0U;
                if (member.kind == CommitGroupMemberKind::kObserved) {
                    if (member.revision != 0U && !checkpoint && !group.selected)
                        Bad("observation WAL dependency has no selected proof for its observed member");
                    continue;
                }
                if (bytes.back() == 0U) {
                    if (!checkpoint) Bad("observation WAL group has missing live members or checkpoint proof");
                    continue;
                }
                CommitGroupId prior{};
                std::copy_n(bytes.begin() + kCommitGroupMemberBytes, kIdBytes, prior.begin());
                // Every earlier frame is reached through its immediate
                // successor. Decision order and required durability are transitive.
                if (prior != CommitGroupId{}) {
                    Schedule(Earlier(prior, evidence.decision_offset, DurableBy(evidence)));
                }
            }
        }

        required_.VisitLeaves([&](const DecisionOrder::Key&, const CommitGroupId& id) {
            const auto group = FindGroup(id);
            for (std::uint64_t ordinal = 0U; ordinal < group.evidence.member_count; ++ordinal) {
                const auto address = MemberAddress(group, ordinal);
                const auto bytes = records_.Read<kMemberBytes>(address);
                if (bytes.back() != 0U && (Proofs({id, ordinal}) & kCheckpoint) == 0U)
                    ScheduleReplay(address, ordinal, Member(bytes, ordinal));
            }
        });

        replay_coordinates_.VisitLeaves([&](const ReplayCoordinates::Key& key, const ReplayCoordinates::Value& value) {
            const auto last = ReadReplayMember(value);
            auto frames_left = Load<std::uint64_t>(value, kReplayFrames);
            auto cuts_left = Load<std::uint64_t>(value, kReplayCuts);
            std::uint64_t previous_decision = 0U;
            replay(last, [&](const CommitGroupWalFrame& frame) {
                const auto group = FindGroup(frame.group.id);
                const auto offset = group.evidence.decision_offset;
                if (offset != 0U) {
                    if (offset <= previous_decision)
                        Bad("WAL group decision is not earlier than the observation or dependent group");
                    previous_decision = offset;
                }
                if (HistoricalCheckpoint(group.evidence)) {
                    MatchFrame(group, frame);
                    return;
                }
                if (!required_.Find(OrderKey(group.evidence.decision_offset)))
                    Bad("unexpected GROUP frame in dependency replay");
                // Matching the exact offset prevents counting a member
                // twice as the cursor advances.
                MatchFrame(group, frame);
                CountReplayMember(frame, frames_left);
            }, [&](std::uint64_t offset, const crypto::Sha256& running) {
                CheckReplayBoundary(key, offset, running, cuts_left);
            });
            RequireCompleteReplay(frames_left, cuts_left);
        });
        replay_complete_ = true;
    }

    void RequireReplayed(const CommitGroupWalFrame& frame, std::uint64_t before, std::uint64_t durable_before) const {
        const auto group = Earlier(frame.group.id, before, durable_before);
        if (!replay_complete_ || (!HistoricalCheckpoint(group.evidence) && !required_.Find(OrderKey(group.evidence.decision_offset))))
            Bad("WAL group frame requires replayed earlier members");
        MatchFrame(group, frame);
    }

    void Visit(const CommitGroupRecoveryVisitors& visits) const {
        groups_.VisitLeaves([&](const CommitGroupId& id, const GroupIndex::Value& bytes) {
            const auto group = DecodeGroup(id, bytes);
            visits.group(group.evidence);
            if (group.first_member == 0U) return;
            for (std::uint64_t ordinal = 0U; ordinal < group.evidence.member_count; ++ordinal) {
                const auto member = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
                const auto proofs = Proofs({id, ordinal});
                visits.member({id, ordinal, Member(member, ordinal), member.back() != 0U,
                    (proofs & kCheckpoint) != 0U, (proofs & kNativeRollback) != 0U, (proofs & kNativeObservation) != 0U,
                    ReplayMember(group, {id, ordinal}, member.back() != 0U), (proofs & kImplicitFeed) != 0U,
                    implicit_rollback_.Find(OrdinalKey(id, ordinal)).value_or(CommitGroupId{})});
            }
        });
    }

  private:
    static constexpr std::uint8_t kCheckpoint = 1U;
    static constexpr std::uint8_t kNativeRollback = 2U;
    static constexpr std::uint8_t kNativeObservation = 4U;
    static constexpr std::uint8_t kRequiredRollback = 8U;
    static constexpr std::uint8_t kImplicitFeed = 16U;
    static constexpr std::size_t kReplayAddress = 0U;
    static constexpr std::size_t kReplayOrdinal = 8U;
    static constexpr std::size_t kReplayFrames = 16U;
    static constexpr std::size_t kReplayCuts = 24U;
    static constexpr std::size_t kWalMeasured = 0U;
    static constexpr std::size_t kWalComplete = 8U;
    static constexpr std::size_t kWalKeep = 16U;
    static constexpr std::size_t kWalFirstRemovedRevision = 24U;
    static constexpr std::size_t kWalRemove = 32U;
    static constexpr std::size_t kRollbackFrameOffset = kCoverageKeyBytes;
    static constexpr std::size_t kRollbackFrameRevision = kCoverageKeyBytes + 8U;
    static constexpr std::size_t kRollbackFrameNext = kCoverageKeyBytes + 16U;
    static constexpr std::size_t kRollbackFrameBytes = kCoverageKeyBytes + 24U;

    bool Protected(const Group& group) const {
        return DurableBy(group.evidence) != 0U || group.evidence.complete_checkpoint ||
            retained_.Find(group.evidence.id).has_value();
    }

    bool ReplayMember(const Group& group, const CommitOwnerMemberKey& key, bool live) const {
        return group.evidence.outcome == CommitGroupRecoveryOutcome::kComplete && live && (Proofs(key) & kCheckpoint) == 0U;
    }

    void PushGroup(std::uint64_t& head, const CommitGroupId& id) {
        std::array<std::uint8_t, 8U + kIdBytes> entry{};
        Store(entry, 0U, head);
        std::copy(id.begin(), id.end(), entry.begin() + 8U);
        head = records_.Append(entry);
    }

    CommitGroupId PopGroup(std::uint64_t& head) const {
        const auto entry = records_.Read<8U + kIdBytes>(head);
        head = Load<std::uint64_t>(entry, 0U);
        CommitGroupId id{};
        std::copy_n(entry.begin() + 8U, kIdBytes, id.begin());
        return id;
    }

    std::uint64_t FirstDependent(const CommitGroupId& id) const {
        return Load<std::uint64_t>(dependents_.Find(id).value_or(GroupLinks::Value{}), 0U);
    }

    // Decision offsets alone cannot order a path through an undecided
    // group. Topologically drain the whole graph, including the suffix
    // slated for rollback. Both counts and the work list live in scratch.
    void CheckDependencyOrder() {
        std::uint64_t ready = 0U, remaining = 0U;
        groups_.VisitLeaves([&](const CommitGroupId& id, const GroupIndex::Value& raw) {
            ++remaining;
            if (DecodeGroup(id, raw).predecessors == 0U) PushGroup(ready, id);
        });
        while (ready != 0U) {
            auto link = FirstDependent(PopGroup(ready));
            --remaining;
            while (link != 0U) {
                const auto child = PopGroup(link);
                auto group = FindGroup(child);
                if (--group.predecessors == 0U) PushGroup(ready, child);
                groups_.Put(child, EncodeGroup(group));
            }
        }
        if (remaining != 0U) Bad("dependency cycle in WAL group history");
    }

    void RecordDependency(const CommitGroupId& earlier, Group& dependent) {
        const auto source = FindGroup(earlier);
        const auto& dependent_evidence = dependent.evidence;
        const auto& earlier_evidence = source.evidence;
        const auto durable = DurableBy(dependent_evidence);
        const auto earlier_durable = DurableBy(earlier_evidence);
        if (earlier == dependent_evidence.id ||
            (earlier_evidence.decision_offset != 0U && dependent_evidence.decision_offset != 0U &&
                earlier_evidence.decision_offset >= dependent_evidence.decision_offset) ||
            (durable != 0U && (earlier_durable == 0U || earlier_durable >= durable))) {
            dependent.live_mismatch = true;
        }
        if (!earlier_evidence.decision_offset || !dependent_evidence.decision_offset) needs_cycle_check_ = true;
        ++dependent.predecessors;
        auto head = FirstDependent(earlier);
        PushGroup(head, dependent_evidence.id);
        GroupLinks::Value link{};
        Store(link, 0U, head);
        dependents_.Put(earlier, link);
    }

    bool NeedsRollback(const CommitOwnerMemberKey& key, const CommitGroupMember& member) const {
        const auto flags = Proofs(key);
        return member.kind == CommitGroupMemberKind::kChanged &&
            ((flags & kCheckpoint) == 0U || (flags & kRequiredRollback) != 0U);
    }

    CommitGroupMember RollbackMember(const RollbackCoordinates::Value& value) const {
        return Member(records_.Read<kMemberBytes>(Load<std::uint64_t>(value, 0U)), Load<std::uint64_t>(value, 8U));
    }

    void StoreDecisionMembers(Group& group, const CommitGroupDecision& decision) {
        group.evidence.durability = decision.durability;
        group.evidence.member_count = decision.members.size();
        // Fixed extents let a WAL ordinal go directly to its member.
        std::uint64_t ordinal = 0U;
        for (const auto& member : decision.members) {
            const auto encoded = EncodeCommitGroupMember(member, ordinal++);
            std::array<std::uint8_t, kMemberBytes> bytes{};
            std::copy(encoded.begin(), encoded.end(), bytes.begin());
            const auto address = records_.Append(bytes);
            if (group.first_member == 0U) group.first_member = address;
            if (member.kind == CommitGroupMemberKind::kChanged) ++group.evidence.changed_count;
        }
    }

    template <typename Visit>
    void EachDecisionMember(const Visit& visit) const {
        groups_.VisitLeaves([&](const CommitGroupId& id, const GroupIndex::Value& bytes) {
            const auto group = DecodeGroup(id, bytes);
            if (group.first_member == 0U) return;
            for (std::uint64_t ordinal = 0U; ordinal < group.evidence.member_count; ++ordinal) {
                const auto member = records_.Read<kMemberBytes>(MemberAddress(group, ordinal));
                visit(group, CommitOwnerMemberKey{id, ordinal}, Member(member, ordinal), member.back() != 0U);
            }
        });
    }

    std::uint8_t Proofs(const CommitOwnerMemberKey& member) const {
        const auto proof = proofs_.Find(OrdinalKey(member.group_id, member.ordinal));
        return proof ? proof->front() : 0U;
    }

    void AddProof(const CommitOwnerMemberKey& member, std::uint8_t proof) {
        proofs_.Put(OrdinalKey(member.group_id, member.ordinal), {static_cast<std::uint8_t>(Proofs(member) | proof)});
    }

    CommitGroupMember ReadReplayMember(const ReplayCoordinates::Value& value) const {
        return Member(records_.Read<kMemberBytes>(Load<std::uint64_t>(value, kReplayAddress)),
            Load<std::uint64_t>(value, kReplayOrdinal));
    }

    void CountReplayMember(const CommitGroupWalFrame& frame, std::uint64_t& frames_left) const {
        if ((Proofs({frame.group.id, frame.group.member_ordinal}) & kCheckpoint) != 0U) return;
        if (frames_left == 0U) Bad("unexpected GROUP frame in dependency replay");
        --frames_left;
    }

    void CheckReplayBoundary(const ReplayCoordinates::Key& key, std::uint64_t offset, const crypto::Sha256& running,
        std::uint64_t& cuts_left) const {
        if (cuts_left == 0U) return;
        if (const auto expected = replay_cuts_.Find(CutKey(key, offset))) {
            auto prefix = running;
            if (prefix.Finish() != *expected) Bad("certified WAL prefix digest differs during replay");
            --cuts_left;
        }
    }

    static void RequireCompleteReplay(std::uint64_t frames_left, std::uint64_t cuts_left) {
        if (frames_left != 0U) Bad("missing exact recovery member from replay");
        if (cuts_left != 0U) Bad("certified WAL prefix ends inside a frame or header");
    }

    void ScheduleReplay(std::uint64_t address, std::uint64_t ordinal, const CommitGroupMember& member, bool ordered = true) {
        const auto key = EncodeCommitOwnerCoverageKey({member.table_epoch, member.dims, member.coord});
        const auto existing = replay_coordinates_.Find(key);
        auto value = existing.value_or(ReplayCoordinates::Value{});
        bool last = true;
        if (existing) {
            const auto previous = ReadReplayMember(value);
            if (ordered && previous.frame_offset + previous.frame_bytes > member.frame_offset)
                Bad("WAL member order conflicts with journal decision order");
            if (previous.rollback_base != member.rollback_base)
                Bad("WAL dependency members disagree on the rollback anchor");
            last = previous.frame_offset < member.frame_offset;
        }
        // Group IDs need not follow WAL order. An earlier member still
        // contributes its frame and certificate when the cursor stays put.
        if (last) {
            Store(value, kReplayAddress, address);
            Store(value, kReplayOrdinal, ordinal);
        }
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

    static void RequireEarlierOffset(const CommitGroupRecoveryGroup& group, std::uint64_t before) {
        if (group.decision_offset != 0U && before != 0U && group.decision_offset >= before)
            Bad("WAL group decision is not earlier than the observation or dependent group");
    }

    Group Earlier(const CommitGroupId& id, std::uint64_t before, std::uint64_t durable_before) const {
        auto group = FindGroup(id);
        const auto& evidence = group.evidence;
        RequireEarlierOffset(evidence, before);
        // For a retired decision, the exact frame preceding the dependent's
        // WAL frame or inside the observation prefix supplies relative WAL
        // order. Complete coverage supplies the other member proofs.
        if (HistoricalCheckpoint(evidence) && durable_before == 0U)
            return group;
        if (!evidence.decision_certified) Bad("observation WAL group needs a certified decision");
        const auto settled = DurableBy(evidence);
        if (durable_before != 0U && (settled == 0U || settled >= durable_before))
            Bad("WAL group dependency lacks earlier certified durability");
        return group;
    }

    void Schedule(const Group& group) {
        if (HistoricalCheckpoint(group.evidence)) return;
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
    OrdinalIndex proofs_;
    ObservationRefs observation_refs_;
    RollbackCoordinates rollback_coordinates_;
    ReplayCuts rollback_cuts_;
    RecoveryWals recovery_wals_;
    GroupLinks dependents_;
    RetainedGroups retained_;
    ImplicitRollback implicit_rollback_;
    std::uint64_t pending_ = 0U;
    bool needs_cycle_check_ = false;
    bool replay_complete_ = false;
    bool joined_ = false;
    bool classify_ = false;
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

CommitGroupRecoveryInputs CommitGroupCoordinator::DiscoverRecoveryEvidence(const CommitGroupRecoveryVisitors& visits) const {
    return JoinRecovery(visits, false);
}

CommitGroupRecoveryInputs CommitGroupCoordinator::AdmitRecoveryPlan(const CommitGroupRecoveryVisitors& visits) const {
    return JoinRecovery(visits, true);
}

CommitGroupRecoveryInputs CommitGroupCoordinator::JoinRecovery(const CommitGroupRecoveryVisitors& visits, bool classify) const {
    if (!writable_) Bad("joined recovery evidence requires the exclusive writer");
    if (!visits.group || !visits.member || !visits.undecided_frame || !visits.wal)
        throw std::invalid_argument("joined recovery evidence requires all membership visitors");
    const auto owner = ReadOwner();
    if (!owner || owner->value.state != CommitOwnerState::kActive) Bad("joined recovery evidence requires an ACTIVE owner");

    const auto scratch = io_.NewRecoveryScratch();
    Membership membership(scratch, true, classify);
    CommitGroupRecoveryInputs inputs;
    const auto bindings = io_.NewRecoveryProofBindings();
    inputs.native_proofs = bindings;
    crypto::Sha256Digest table_binding{};
    io_.WithRecoveryIdInventory(owner->value, [&](const CommitIdInventoryHeader& ids, std::span<const std::uint8_t> bytes) {
        WithCoverageDecisions(owner->value, [&](const CommitOwnerDecisionProof& with_decision) {
            WithHistoricalRecoveryRoots(bindings.get(), [&](const CommitOwnerHistoricalRootVisitor& historical) {
                io_.VerifyCheckpointCoverage(owner->value, with_decision, ids, bytes, {
                    .group = [&](const CommitOwnerGroupValue& group, const CommitGroupDecision& decision) {
                        membership.Selected(group, decision);
                    },
                    .checkpoint = [&](const CommitOwnerMemberKey& key) { membership.Checkpoint(key); },
                    .observation = [&](const CommitOwnerMemberKey& key, const CommitOwnerObjectRef& ref) {
                        membership.SelectObservation(key, ref);
                    },
                    .rollback = [&](const CommitOwnerMemberKey& key) { membership.RequireRollback(key); },
                    .retained = [&](const CommitGroupId& id) { if (classify) membership.Retain(id); },
                    .suffix_feed_frame = [&](const CommitGroupWalFrame& frame) {
                        membership.RequireKnownFrame(frame, owner->value.reference_replay.bytes);
                    },
                }, &table_binding, bindings.get(), historical);
            });
            membership.PrepareRollbackProofs();
            std::map<StoreId, std::string> tables;
            std::set<StoreId> history;
            CommitGroupId prior{};
            inputs.wals = {owner->reference, io_.ReadLiveWalBindings([&](const CommitGroupWalFrame& frame) {
                membership.Wal(frame, visits.undecided_frame, prior, history.contains(frame.table_epoch));
                prior = frame.group.id;
            }, [&](const CommitGroupLiveWal& wal) {
                prior = {};
                membership.RecordWal(wal);
                visits.wal(wal);
            }, [&](const StoreId& epoch, std::string_view table) { tables.emplace(epoch, table); },
                [&](const CommitOwnerCoverageKey& key, std::uint64_t offset, const crypto::Sha256& running) {
                    membership.VerifyRollbackBoundary(key, offset, running);
                }, &owner->value, [&](const StoreId& epoch, std::string_view) { history.insert(epoch); }), true};
            const auto table_for = [&](const StoreId& epoch) -> const std::string& {
                const auto table = tables.find(epoch);
                if (table == tables.end()) Bad("recovery proof epoch has no admitted managed table");
                return table->second;
            };
            membership.VerifyRollbackAnchors(table_for, [&](std::string_view table, const CommitGroupMember& member) {
                (void)io_.ReadRecoveryNativeProofs(table, member, bindings.get());
            }, history);
            membership.VerifyImplicitOwners(owner->value.reference_replay.bytes, [&](const CommitGroupMember& member,
                bool live, const auto& rollback_owner, const auto& feed_owner) {
                if (history.contains(member.table_epoch)) return;
                io_.VerifyImplicitRecoveryOwners(owner->value, table_for(member.table_epoch), member, live,
                    [&](const CommitGroupWalFrame& frame) { membership.RequireKnownFrame(frame); },
                    rollback_owner, feed_owner, bindings.get());
            });
            const auto verify_coordinate = [&](const CommitGroupMember& last, const CommitGroupWalFrameVisitor& require_group,
                const CommitGroupWalBoundaryVisitor& visit_boundary) {
                io_.VerifyRecoveryCoordinateReplay(table_for(last.table_epoch), last, require_group, visit_boundary, bindings.get());
            };
            if (classify) {
                membership.VisitRequiredObservations([&](const CommitGroupRecoveryGroup& group, const CommitOwnerMemberKey& key,
                    const CommitGroupMember& member, const CommitOwnerObjectRef& ref) {
                    std::optional<CommitOwnerObservation> capsule;
                    if (ref.kind != CommitOwnerObjectKind::kNone) {
                        capsule = io_.ReadRecoveryObservation(owner->value, key, ref, bindings.get());
                    } else if (group.decision_offset >= owner->value.reference_replay.bytes) {
                        const CommitOwnerMemberValue expected{scope_, owner->value.generation, key.group_id, group.decision_sha256,
                            key.ordinal, group.member_count, {member.table_epoch, member.dims, member.coord}, member.kind,
                            member.revision, member.commit_time_ms, member.schema_version};
                        capsule = io_.ReadSuffixRecoveryObservation(owner->value, expected, bindings.get());
                    }
                    if (capsule && io_.VerifyObservationSource(table_for(member.table_epoch), *capsule,
                            [&](const CommitGroupWalFrame& frame) { membership.RecordObservationDependency(frame, group); },
                            bindings.get(), true)) membership.Observation(key);
                });
                membership.Classify();
                membership.VerifyClassifiedReplay(verify_coordinate);
                membership.VisitCuts([&](const CommitGroupRecoveryCut& cut) {
                    io_.VerifyRecoveryCut(table_for(cut.coordinate.table_epoch), cut,
                        [&](const CommitGroupWalFrame& frame) { membership.RequireClassifiedFrame(frame); }, bindings.get());
                });
            } else {
                membership.VisitRequiredObservations([&](const CommitGroupRecoveryGroup& group, const CommitOwnerMemberKey& key,
                    const CommitGroupMember& member, const CommitOwnerObjectRef& ref) {
                    const auto capsule = io_.ReadRecoveryObservation(owner->value, key, ref, bindings.get());
                    if (std::holds_alternative<CommitOwnerObservationWal>(capsule.source)) {
                        io_.ScanObservationWalGroups(table_for(member.table_epoch), capsule, [&](const CommitGroupWalFrame& frame) {
                            membership.RequireObservationDependency(frame, group, false);
                        });
                    }
                });
                membership.ReplayRequired([](const Group&) {}, verify_coordinate);
                membership.VisitRequiredObservations([&](const CommitGroupRecoveryGroup& group, const CommitOwnerMemberKey& key,
                    const CommitGroupMember& member, const CommitOwnerObjectRef& ref) {
                    io_.VerifyObservationSource(table_for(member.table_epoch),
                        io_.ReadRecoveryObservation(owner->value, key, ref, bindings.get()),
                        [&](const CommitGroupWalFrame& frame) { membership.RequireObservationDependency(frame, group, true); },
                        bindings.get());
                    membership.Observation(key);
                });
            }
        }, &ids, [&](const CommitJournalRecord& record, bool certified, const CommitJournalValue& value) {
            membership.Journal(record, certified, value);
        }, &inputs, bindings.get());
        if (visits.retained_id) {
            VisitCommitIdEntries(bytes, ids.context,
                [&](std::uint64_t, std::span<const std::uint8_t>, const CommitIdEntry& entry) { visits.retained_id(entry); });
        }
    }, bindings.get());
    ValidateRecoveryInputs(inputs);
    if (io_.ReadRecoveryTableBinding() != table_binding) Bad("managed tables changed during joined recovery evidence");
    membership.Visit(visits);
    if (classify) membership.VisitCuts(visits.cut);
    return inputs;
}

}  // namespace chunkdb
