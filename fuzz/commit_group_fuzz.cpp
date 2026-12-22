#include "commit_fuzz_common.hpp"
#include "crypto.hpp"

#include <limits>
#include <span>

namespace {
using chunkdb::fuzz::Bytes;
using chunkdb::fuzz::Rejectable;
using chunkdb::fuzz::kId;
using View = std::span<const std::uint8_t>;

// Repairs either keep the stated extents, so a changed length reaches its
// extent check, or first set them from the input, to reach the fields behind.
enum class Extents { kKept, kSet };

#if CHUNKDB_FUZZ_COMMIT == 1
// Journal records (CKGR), the journal header (CKGJ) and its inventories (CKGC, CKID).
void Parse(const Bytes& bytes) {
    using namespace chunkdb;
    const View view(bytes);
    if (view.size() >= kCommitRecordHeaderBytes)
        Rejectable([&] { (void)InspectCommitGroupRecordHeader(view.first(kCommitRecordHeaderBytes), kId); });
    Rejectable([&] { (void)ParseCommitGroupDecision(view, kId); });
    Rejectable([&] { (void)ParseCommitGroupReceipt(view, kId); });
    Rejectable([&] { (void)ParseCommitGroupSeal(view, kId); });
    Rejectable([&] { (void)ParseCommitJournalHeader(view, fuzz::kJournal); });
    Rejectable([&] { (void)ParseCommitJournalInventory(view, kId); });
    if (view.size() >= kCommitIdInventoryHeaderBytes)
        Rejectable([&] { (void)InspectCommitIdInventoryHeader(view.first(kCommitIdInventoryHeaderBytes), fuzz::kJournal); });
    Rejectable([&] { (void)ParseCommitIdInventory(view, fuzz::kJournal); });
}
// A record envelope states its own extent and carries a header and a trailing CRC.
void RepairRecord(Bytes& bytes, std::size_t at, std::size_t size, Extents extents) {
    if (size < 68U) return;
    Bytes record(bytes.begin() + static_cast<std::ptrdiff_t>(at), bytes.begin() + static_cast<std::ptrdiff_t>(at + size));
    if (extents == Extents::kSet) {
        chunkdb::fuzz::Put64(record, 8U, size);
        chunkdb::fuzz::Put64(record, 48U, size - 68U);
    }
    chunkdb::fuzz::RepairCrcAt(record, 60U);
    chunkdb::fuzz::RepairTrailingCrc(record);
    std::copy(record.begin(), record.end(), bytes.begin() + static_cast<std::ptrdiff_t>(at));
}
void Repair(Bytes& bytes, Extents extents) {
    using namespace chunkdb;
    if (fuzz::HasMagic(bytes, "CKGR")) {
        // A seal holds a whole decision record after its length and digest.
        constexpr std::size_t kNested = kCommitRecordHeaderBytes + 40U;
        if (bytes.size() >= kNested + 68U + 4U && bytes[6] == static_cast<std::uint8_t>(CommitRecordKind::kSeal)) {
            const std::size_t room = bytes.size() - kNested - 4U;
            const auto stated = fuzz::Le64(bytes, kCommitRecordHeaderBytes);
            const std::size_t nested = extents == Extents::kSet ? room : static_cast<std::size_t>(std::min<std::uint64_t>(stated, room));
            RepairRecord(bytes, kNested, nested, extents);
            if (extents == Extents::kSet) fuzz::Put64(bytes, kCommitRecordHeaderBytes, nested);
            const auto digest = crypto::Sha256Of(View(bytes).subspan(kNested, nested));
            std::copy(digest.begin(), digest.end(), bytes.begin() + static_cast<std::ptrdiff_t>(kCommitRecordHeaderBytes + 8U));
        }
        RepairRecord(bytes, 0U, bytes.size(), extents);
    } else if (fuzz::HasMagic(bytes, "CKID")) {
        if (bytes.size() < kCommitIdInventoryHeaderBytes + 4U) return;
        if (extents == Extents::kSet) {
            fuzz::Put64(bytes, 8U, bytes.size());
            fuzz::Put64(bytes, 136U, bytes.size() - kCommitIdInventoryHeaderBytes - 4U);
        }
        fuzz::RepairCrcAt(bytes, 156U);
        fuzz::RepairTrailingCrc(bytes);
    } else {
        fuzz::RepairTrailingCrc(bytes); // CKGJ and CKGC end with their only CRC.
    }
}
#else
// Owner objects (CKGO), the counter record (CKTC), the scope and the tree keys.
void Parse(const Bytes& bytes) {
    using namespace chunkdb;
    const View view(bytes);
    // Any generation the object states is at or below the selecting one.
    constexpr auto kSelecting = std::numeric_limits<std::uint64_t>::max();
    Rejectable([&] { (void)ParseCommitOwnerScope(view); });
    Rejectable([&] { (void)ParseCommitOwnerRoot(view, fuzz::kScope); });
    for (const auto tree : {CommitOwnerTreeKind::kCoverage, CommitOwnerTreeKind::kGroups, CommitOwnerTreeKind::kMembers,
             CommitOwnerTreeKind::kOwnerEdges, CommitOwnerTreeKind::kObservations})
        Rejectable([&] { (void)ParseCommitOwnerPage(view, fuzz::kScope, tree, kSelecting); });
    Rejectable([&] { (void)ParseCommitOwnerMember(view, fuzz::kScope, kSelecting); });
    Rejectable([&] { (void)ParseCommitOwnerCoverage(view, fuzz::kScope, kSelecting, fuzz::kCoverageKey); });
    Rejectable([&] { (void)ParseCommitOwnerGroup(view, fuzz::kScope, kSelecting, fuzz::kGroupId); });
    Rejectable([&] { (void)ParseCommitOwnerObservation(view, fuzz::kScope, kSelecting, fuzz::kMemberKey); });
    Rejectable([&] { (void)ParseCommitOwnerEdge(view, fuzz::kScope, kSelecting, fuzz::kEdgeKey); });
    // An edge of any class, under the key the input carries before it.
    if (const auto edge = fuzz::SplitEdgeInput(view))
        Rejectable([&] { (void)ParseCommitOwnerEdge(edge->value, fuzz::kScope, kSelecting, edge->key); });
    Rejectable([&] { (void)ParseCommitCounter(view, fuzz::kScope); });
    Rejectable([&] { (void)DecodeCommitOwnerCoverageKey(view); });
    Rejectable([&] { (void)DecodeCommitOwnerGroupKey(view); });
    Rejectable([&] { (void)DecodeCommitOwnerMemberKey(view); });
    Rejectable([&] { ValidateCommitOwnerEdgeKey(view); });
}
// Objects inside an owner value keep their own CRCs: a nested member value,
// and the index headers and record a retained proof copies.
void RepairNested(Bytes& bytes, std::size_t begin, std::size_t end, Extents extents) {
    using namespace chunkdb;
    constexpr std::size_t kLog = 132U, kRecord = 184U; // after the copied inventory header
    for (std::size_t at = begin; at < end; ++at) {
        if (fuzz::HasMagicAt(bytes, at, "CKGO") && end - at >= kCommitOwnerMemberBytes &&
            bytes[at + 6U] == static_cast<std::uint8_t>(CommitOwnerObjectKind::kMemberValue)) {
            if (extents == Extents::kSet) fuzz::Put64(bytes, at + 8U, kCommitOwnerMemberBytes);
            fuzz::RepairCrcOver(bytes, at, at + 60U);
            fuzz::RepairCrcOver(bytes, at, at + kCommitOwnerMemberBytes - 4U);
        } else if (fuzz::HasMagicAt(bytes, at, "CKII") && end - at >= 60U) {
            fuzz::RepairCrcOver(bytes, at, at + 56U);
            if (end - at < kRecord + 60U || !fuzz::HasMagicAt(bytes, at + kLog, "CKIX")) continue;
            const unsigned dims = bytes[at + kLog + 6U];
            if (dims != 2U && dims != 3U) continue;
            fuzz::RepairCrcOver(bytes, at + kLog, at + kLog + 24U + 8U * dims);
            fuzz::RepairCrcOver(bytes, at + kRecord, at + kRecord + 32U + 8U * dims);
        }
    }
}
void Repair(Bytes& bytes, Extents extents) {
    using namespace chunkdb;
    // A value alone, or after the edge key it is stored under.
    const std::size_t at = fuzz::HasMagic(bytes, "CKGO") ? 0U : kCommitOwnerEdgeKeyBytes;
    if (fuzz::HasMagicAt(bytes, at, "CKGO") && bytes.size() - at >= kCommitOwnerHeaderBytes + 4U) {
        RepairNested(bytes, at + kCommitOwnerHeaderBytes, bytes.size() - 4U, extents);
        if (extents == Extents::kSet) fuzz::Put64(bytes, at + 8U, bytes.size() - at);
        fuzz::RepairCrcOver(bytes, at, at + 60U);
    }
    fuzz::RepairTrailingCrc(bytes);
}
#endif
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > chunkdb::fuzz::kMaxInput) return 0;
    Bytes bytes(data, data + size);
    Parse(bytes);
    Repair(bytes, Extents::kKept);
    Parse(bytes); // Stated extents behind valid checksums.
    Repair(bytes, Extents::kSet);
    Parse(bytes); // Fields behind the extent checks.
    return 0;
}
