#include "commit_fuzz_common.hpp"
#include "crypto.hpp"

#include <limits>
#include <span>

namespace {
using chunkdb::fuzz::Bytes;
using chunkdb::fuzz::Rejectable;
using chunkdb::fuzz::kId;
using View = std::span<const std::uint8_t>;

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
void RepairRecord(Bytes& bytes, std::size_t at, std::size_t size) {
    if (size < 68U) return;
    Bytes record(bytes.begin() + static_cast<std::ptrdiff_t>(at), bytes.begin() + static_cast<std::ptrdiff_t>(at + size));
    chunkdb::fuzz::Put64(record, 8U, size);
    chunkdb::fuzz::Put64(record, 48U, size - 68U);
    chunkdb::fuzz::RepairCrcAt(record, 60U);
    chunkdb::fuzz::RepairTrailingCrc(record);
    std::copy(record.begin(), record.end(), bytes.begin() + static_cast<std::ptrdiff_t>(at));
}
void Repair(Bytes& bytes) {
    using namespace chunkdb;
    if (fuzz::HasMagic(bytes, "CKGR")) {
        // A seal holds a whole decision record after its length and digest.
        constexpr std::size_t kNested = kCommitRecordHeaderBytes + 40U;
        if (bytes.size() >= kNested + 68U + 4U && bytes[6] == static_cast<std::uint8_t>(CommitRecordKind::kSeal)) {
            const auto nested = bytes.size() - kNested - 4U;
            RepairRecord(bytes, kNested, nested);
            fuzz::Put64(bytes, kCommitRecordHeaderBytes, nested);
            const auto digest = crypto::Sha256Of(View(bytes).subspan(kNested, nested));
            std::copy(digest.begin(), digest.end(), bytes.begin() + static_cast<std::ptrdiff_t>(kCommitRecordHeaderBytes + 8U));
        }
        RepairRecord(bytes, 0U, bytes.size());
    } else if (fuzz::HasMagic(bytes, "CKID")) {
        if (bytes.size() < kCommitIdInventoryHeaderBytes + 4U) return;
        fuzz::Put64(bytes, 8U, bytes.size());
        fuzz::Put64(bytes, 136U, bytes.size() - kCommitIdInventoryHeaderBytes - 4U);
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
    Rejectable([&] { (void)ParseCommitCounter(view, fuzz::kScope); });
    Rejectable([&] { (void)DecodeCommitOwnerCoverageKey(view); });
    Rejectable([&] { (void)DecodeCommitOwnerGroupKey(view); });
    Rejectable([&] { (void)DecodeCommitOwnerMemberKey(view); });
    Rejectable([&] { ValidateCommitOwnerEdgeKey(view); });
}
void Repair(Bytes& bytes) {
    using namespace chunkdb;
    if (fuzz::HasMagic(bytes, "CKGO") && bytes.size() >= kCommitOwnerHeaderBytes + 4U) {
        fuzz::Put64(bytes, 8U, bytes.size());
        fuzz::RepairCrcAt(bytes, 60U);
    }
    fuzz::RepairTrailingCrc(bytes);
}
#endif
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > chunkdb::fuzz::kMaxInput) return 0;
    Bytes bytes(data, data + size);
    Parse(bytes);
    Repair(bytes);
    Parse(bytes); // Fields behind the envelope checks.
    return 0;
}
