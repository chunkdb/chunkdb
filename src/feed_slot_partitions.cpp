#include "feed_slot_partitions.hpp"

#include <algorithm>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <string>

namespace chunkdb {
namespace {
constexpr std::uint64_t SplitMix64(std::uint64_t value) noexcept {
    value += UINT64_C(0x9e3779b97f4a7c15);
    value = (value ^ (value >> 30U)) * UINT64_C(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27U)) * UINT64_C(0x94d049bb133111eb);
    return value ^ (value >> 31U);
}
bool Holds(const std::vector<std::uint16_t>& held, std::size_t partition) {
    return held.empty() || std::binary_search(held.begin(), held.end(), static_cast<std::uint16_t>(partition));
}
// The slot's position and resync from its partitions.
void Summarize(FeedSlotRecord& slot) {
    if (slot.partitions.empty()) return;
    slot.written = std::numeric_limits<std::uint64_t>::max();
    slot.resync = false;
    for (const auto& partition : slot.partitions) {
        slot.written = std::min(slot.written, partition.written);
        slot.resync = slot.resync || partition.resync;
    }
}
}  // namespace

std::uint32_t FeedSlotPartitionOf(const ChunkCoord& coord, std::uint32_t count) noexcept {
    if (count <= 1U) return 0U;
    auto hash = SplitMix64(static_cast<std::uint64_t>(coord.x));
    hash = SplitMix64(hash ^ static_cast<std::uint64_t>(coord.y));
    hash = SplitMix64(hash ^ static_cast<std::uint64_t>(coord.z));
    return static_cast<std::uint32_t>(hash % count);
}

std::vector<std::uint16_t> NormalizeFeedSlotPartitions(std::vector<std::uint16_t> partitions, std::uint32_t count) {
    std::sort(partitions.begin(), partitions.end());
    for (std::size_t i = 0U; i < partitions.size(); ++i) {
        if (partitions[i] >= count)
            throw std::invalid_argument("partition " + std::to_string(partitions[i]) + " is not below the slot's " +
                                        std::to_string(count) + " partitions");
        if (i != 0U && partitions[i - 1U] == partitions[i])
            throw std::invalid_argument("partition " + std::to_string(partitions[i]) + " is given twice");
    }
    if (partitions.size() == count) partitions.clear();
    return partitions;
}

bool FeedSlotPartitionsOverlap(const std::vector<std::uint16_t>& first, const std::vector<std::uint16_t>& second) noexcept {
    if (first.empty() || second.empty()) return true;
    auto a = first.begin();
    auto b = second.begin();
    while (a != first.end() && b != second.end()) {
        if (*a == *b) return true;
        if (*a < *b) ++a; else ++b;
    }
    return false;
}

void BalanceFeedSlotMembers(FeedSlotAssignments& members, std::uint32_t count, std::span<const std::uint16_t> reserved) {
    if (members.empty()) return;
    std::vector<bool> used(count);
    for (const auto partition : reserved) used[partition] = true;
    const auto available = count - reserved.size();
    const auto base = available / members.size();
    const auto extras = available % members.size();
    struct Share {
        FeedSlotAssignments::iterator member{};
        std::size_t size = 0U;
    };
    std::vector<Share> shares;
    for (auto member = members.begin(); member != members.end(); ++member) shares.push_back({member});
    // An extra place saves a move only for a member whose old share exceeds base.
    std::stable_sort(shares.begin(), shares.end(), [](const auto& a, const auto& b) {
        return a.member->second.size() > b.member->second.size();
    });
    for (std::size_t i = 0U; i < shares.size(); ++i) {
        auto& share = shares[i];
        share.size = base + (i < extras ? 1U : 0U);
        auto& held = share.member->second;
        if (held.size() > share.size) held.resize(share.size);
        for (const auto partition : held) used[partition] = true;
    }
    std::sort(shares.begin(), shares.end(), [](const auto& a, const auto& b) {
        return a.member->first < b.member->first;
    });
    std::size_t free = 0U;
    for (const auto& share : shares) {
        auto& held = share.member->second;
        while (held.size() < share.size) {
            while (used[free]) ++free;
            held.push_back(static_cast<std::uint16_t>(free++));
        }
        std::sort(held.begin(), held.end());
    }
}

FeedSlot FeedSlotPartitionView(FeedSlot slot, const std::vector<std::uint16_t>& held) {
    if (slot.partitions.empty() || held.empty()) return slot;
    auto lowest = std::numeric_limits<std::uint64_t>::max();
    bool resync = false;
    for (const auto partition : held) {
        if (partition >= slot.partitions.size()) throw std::logic_error("held partition is outside the slot");
        lowest = std::min(lowest, slot.partitions[partition].written);
        resync = resync || slot.partitions[partition].resync;
    }
    slot.position.revision = lowest;
    slot.resync = resync;
    return slot;
}

std::vector<std::uint64_t> FeedSlotPartitionFloors(const FeedSlot& slot, const std::vector<std::uint16_t>& held) {
    std::vector<std::uint64_t> floors;
    floors.reserve(slot.partitions.size());
    for (std::size_t i = 0U; i < slot.partitions.size(); ++i)
        floors.push_back(Holds(held, i) ? slot.partitions[i].written : std::numeric_limits<std::uint64_t>::max());
    return floors;
}

bool FeedSlotPartitionIncludes(std::span<const std::uint64_t> floors, const ChunkCoord& chunk,
    std::uint64_t revision) noexcept {
    return floors.empty() || floors[FeedSlotPartitionOf(chunk, static_cast<std::uint32_t>(floors.size()))] < revision;
}

std::shared_ptr<const FeedEntry> PartitionFeedEntry(const std::shared_ptr<const FeedEntry>& entry,
    const std::vector<std::uint64_t>& floors, bool chunks) {
    if (floors.empty() || !entry) return entry;
    if (entry->kind != FeedEntry::Kind::kChange && entry->kind != FeedEntry::Kind::kChunks) return entry;
    const auto revision = entry->position.revision;
    const auto keep = [&](const ChunkCoord& chunk) { return FeedSlotPartitionIncludes(floors, chunk, revision); };
    const bool owns_message = !entry->messages.empty() && entry->message_chunk && keep(*entry->message_chunk);
    const auto selected = [&](const auto& item) { return keep(item.chunk); };
    const bool forms = chunks || entry->kind == FeedEntry::Kind::kChunks;
    const auto any = [&](const auto& items) { return std::any_of(items.begin(), items.end(), selected); };
    if (!owns_message && !(forms ? any(entry->chunk_forms) : any(entry->blocks) || any(entry->chunk_changes)))
        return nullptr;
    const auto all = [&](const auto& items) { return std::all_of(items.begin(), items.end(), selected); };
    if (all(entry->blocks) && all(entry->chunk_changes) && all(entry->chunk_forms)) return entry;

    auto kept = std::make_shared<FeedEntry>();
    kept->kind = entry->kind;
    kept->position = entry->position;
    kept->commit_time_ms = entry->commit_time_ms;
    kept->user = entry->user;
    kept->schema_version = entry->schema_version;
    kept->chunk_forms_complete = entry->chunk_forms_complete;
    kept->columns = entry->columns;
    kept->dims = entry->dims;
    kept->chunk_columns = entry->chunk_columns;
    kept->messages = entry->messages;
    kept->message_chunk = entry->message_chunk;
    kept->tag = entry->tag;
    kept->txn = entry->txn;
    std::copy_if(entry->blocks.begin(), entry->blocks.end(), std::back_inserter(kept->blocks), selected);
    std::copy_if(entry->chunk_changes.begin(), entry->chunk_changes.end(), std::back_inserter(kept->chunk_changes), selected);
    std::copy_if(entry->chunk_forms.begin(), entry->chunk_forms.end(), std::back_inserter(kept->chunk_forms), selected);
    return kept;
}

void SetFeedSlotRecordPosition(FeedSlotRecord& slot, std::uint64_t revision) {
    slot.written = revision;
    for (auto& partition : slot.partitions) partition.written = revision;
}

void LowerFeedSlotRecordPositions(FeedSlotRecord& slot, std::uint64_t ceiling) {
    slot.written = std::min(slot.written, ceiling);
    for (auto& partition : slot.partitions) partition.written = std::min(partition.written, ceiling);
    Summarize(slot);
}

bool MarkFeedSlotRecordResync(FeedSlotRecord& slot) {
    if (slot.lost) return false;
    bool changed = !slot.resync;
    slot.resync = true;
    for (auto& partition : slot.partitions) {
        changed = changed || !partition.resync;
        partition.resync = true;
    }
    return changed;
}

void MarkFeedSlotRecordLost(FeedSlotRecord& slot) {
    slot.lost = true;
    slot.resync = false;
    for (auto& partition : slot.partitions) partition.resync = false;
}

bool AdvanceFeedSlotRecord(FeedSlotRecord& slot, const std::vector<std::uint16_t>& held, std::uint64_t revision,
    bool clear_resync) {
    if (slot.partitions.empty()) {
        if (revision <= slot.written) return false;
        slot.written = revision;
        if (clear_resync) slot.resync = false;
        return true;
    }
    bool changed = false;
    for (std::size_t i = 0U; i < slot.partitions.size(); ++i) {
        auto& partition = slot.partitions[i];
        if (!Holds(held, i) || revision <= partition.written) continue;
        partition.written = revision;
        if (clear_resync) partition.resync = false;
        changed = true;
    }
    if (changed) Summarize(slot);
    return changed;
}

}  // namespace chunkdb
