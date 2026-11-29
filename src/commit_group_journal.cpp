#include "commit_group_journal.hpp"

#include <algorithm>
#include <array>
#include <optional>
#include <stdexcept>
#include <utility>

#include "chunkdb/crc32.hpp"
#include "commit_group_scratch.hpp"

namespace chunkdb {
namespace {
constexpr std::size_t kHeader = kCommitRecordHeaderBytes;
constexpr std::size_t kSearchWindow = 64U * 1024U;

[[noreturn]] void Fail(const std::string& reason) { throw std::runtime_error("commit group journal: " + reason); }
std::string At(std::uint64_t value) { return std::to_string(value); }
// The codecs refuse with std::invalid_argument; this adds where the bytes were.
template <typename F> auto Admitted(const std::string& where, F&& call) {
    try {
        return call();
    } catch (const std::invalid_argument& error) {
        Fail(where + ": " + error.what());
    }
}
bool HeaderChecksum(std::span<const std::uint8_t> header) {
    return group_scratch::Load<std::uint32_t>(header, 60U) == Crc32(header.data(), 60U);
}
bool FinalChecksum(std::span<const std::uint8_t> record) {
    return group_scratch::Load<std::uint32_t>(record, record.size() - 4U) == Crc32(record.data(), record.size() - 4U);
}
bool FramedHeader(std::span<const std::uint8_t> bytes) {
    return bytes[0] == 'C' && bytes[1] == 'K' && bytes[2] == 'G' && bytes[3] == 'R' && HeaderChecksum(bytes);
}
std::string Where(bool certified, std::uint64_t offset) {
    return std::string(certified ? "certified record" : "record") + " at offset " + At(offset);
}
CommitRecordHeader Inspect(std::span<const std::uint8_t> header, const CommitGroupId& directory, const std::string& where) {
    const auto admitted = Admitted(where, [&] { return InspectCommitGroupRecordHeader(header, directory); });
    if (admitted.kind == CommitRecordKind::kSeal) Fail(where + ": seal records are not admitted in a live journal by this build");
    return admitted;
}
std::vector<std::uint8_t> ReadRecord(const CommitJournalReader& read, std::uint64_t offset,
    std::span<const std::uint8_t> header, std::uint64_t bytes) {
    std::vector<std::uint8_t> record(static_cast<std::size_t>(bytes));
    std::copy(header.begin(), header.end(), record.begin());
    read(offset + kHeader, std::span(record).subspan(kHeader));
    return record;
}
bool CheckedRecordAt(const CommitJournalReader& read, std::span<const std::uint8_t> header,
    std::uint64_t at, std::uint64_t available, std::uint64_t invalid,
    const std::optional<std::pair<std::uint64_t, std::uint64_t>>& tag) {
    const auto bytes = group_scratch::Load<std::uint64_t>(header, 8U);
    if (bytes < kHeader + 4U || bytes > available || bytes > kMaxCommitSealBytes ||
        group_scratch::Load<std::uint64_t>(header, 48U) != bytes - kHeader - 4U) return false;
    const auto relative = at - invalid;
    if (tag && relative >= tag->first && relative < tag->second && bytes <= tag->second - relative) return false;
    auto crc = Crc32(header.data(), header.size());
    std::array<std::uint8_t, kSearchWindow> block;
    const auto payload_end = bytes - 4U;
    for (std::uint64_t used = kHeader; used < payload_end;) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(block.size(), payload_end - used));
        read(at + used, std::span(block).first(count));
        crc = Crc32Extend(crc, block.data(), count);
        used += count;
    }
    std::array<std::uint8_t, 4U> trailer{};
    read(at + payload_end, trailer);
    return crc == group_scratch::Load<std::uint32_t>(trailer, 0U);
}

// From a checked boundary, a checked header suffices. In an ambiguous
// region require the candidate's complete extent and both checksums.
void RequireNoLaterFraming(const CommitJournalReader& read, std::uint64_t invalid, std::uint64_t from,
    std::uint64_t end, bool require_complete = false,
    const std::optional<std::pair<std::uint64_t, std::uint64_t>>& tag = {}) {
    std::vector<std::uint8_t> window;
    for (std::uint64_t at = from; at < end && end - at >= kHeader;) {
        const auto amount = static_cast<std::size_t>(std::min<std::uint64_t>(kSearchWindow, end - at));
        window.resize(amount);
        read(at, window);
        for (std::size_t i = 0U; i + kHeader <= amount; ++i) {
            const auto header = std::span(window).subspan(i, kHeader);
            if (FramedHeader(header) && (!require_complete || CheckedRecordAt(read, header, at + i, end - at - i, invalid, tag)))
                Fail("framing continues at offset " + At(at + i) + " after an invalid record at offset " + At(invalid));
        }
        if (amount == end - at) break;
        at += amount - (kHeader - 1U);
    }
}

CommitJournalGroup AdmitGroup(const std::optional<CommitJournalGroup>& current,
    const CommitJournalRecord& record, const crypto::Sha256Digest& decision) {
    if (record.kind == CommitRecordKind::kDecision) {
        if (current) Fail("conflicting decisions for one group at offset " + At(record.offset));
        return {decision, false};
    }
    if (!current || current->decision != decision)
        Fail("receipt at offset " + At(record.offset) + " has no matching decision");
    if (current->receipt) Fail("duplicate receipt for one group at offset " + At(record.offset));
    return {decision, true};
}

template <typename Admit> CommitJournalRecord AdmitRecord(std::span<const std::uint8_t> record, const CommitGroupId& directory,
    std::uint64_t offset, bool certified, const CommitJournalVisitor& visit, const Admit& admit) {
    const auto where = Where(certified, offset);
    if (record.size() < kHeader) Fail(where + ": record is shorter than its header");
    const auto header = Inspect(record.first(kHeader), directory, where);
    if (header.record_bytes != record.size()) Fail(where + ": complete extent mismatch");
    const CommitJournalRecord admitted{offset, record.size(), header.kind, header.id, crypto::Sha256Of(record)};
    if (header.kind == CommitRecordKind::kDecision) {
        auto decision = Admitted(where, [&] { return ParseCommitGroupDecision(record, directory); });
        admit(admitted, admitted.sha256);
        if (visit) visit(admitted, certified, std::move(decision));
    } else {
        const auto receipt = Admitted(where, [&] { return ParseCommitGroupReceipt(record, directory); });
        admit(admitted, receipt.decision_sha256);
        if (visit) visit(admitted, certified, receipt);
    }
    return admitted;
}

class ScratchGroups {
  public:
    explicit ScratchGroups(const CommitGroupScratchIo& scratch) : records_(scratch), index_(records_) {}

    void Admit(const CommitJournalRecord& record, const crypto::Sha256Digest& digest) {
        std::optional<CommitJournalGroup> current;
        if (const auto value = index_.Find(record.group)) {
            current.emplace();
            std::copy_n(value->begin(), current->decision.size(), current->decision.begin());
            current->receipt = value->back() != 0U;
        }
        const auto group = AdmitGroup(current, record, digest);
        Index::Value value{};
        std::copy(group.decision.begin(), group.decision.end(), value.begin());
        value.back() = group.receipt ? 1U : 0U;
        index_.Put(record.group, value);
    }

  private:
    using Index = group_scratch::Index<CommitGroupId{}.size(), crypto::Sha256Digest{}.size() + 1U>;
    group_scratch::Records records_;
    Index index_;
};
}  // namespace

std::string CommitJournalLeafName(const CommitJournalContext& context) {
    Admitted("journal context", [&] { (void)SerializeCommitJournalHeader(context); });
    constexpr char digits[] = "0123456789abcdef";
    std::string name;
    name.reserve(49U);
    for (const auto byte : context.journal_id) { name.push_back(digits[byte >> 4U]); name.push_back(digits[byte & 15U]); }
    name.push_back('-');
    for (int shift = 60; shift >= 0; shift -= 4) name.push_back(digits[(context.generation >> shift) & 15U]);
    return name;
}

CommitJournalRecord CommitJournalGroups::Admit(std::span<const std::uint8_t> record, const CommitGroupId& directory,
    std::uint64_t offset, bool certified, const CommitJournalVisitor& visit) {
    return AdmitRecord(record, directory, offset, certified, visit,
        [&](const CommitJournalRecord& admitted, const crypto::Sha256Digest& digest) {
            const auto found = groups_.find(admitted.group);
            const auto group = AdmitGroup(found == groups_.end() ? std::nullopt : std::optional(found->second), admitted, digest);
            if (found == groups_.end()) groups_.emplace(admitted.group, group);
            else found->second = group;
        });
}

CommitJournalScan ScanCommitJournal(const CommitJournalInventory& certified, std::uint64_t measured,
    const CommitJournalReader& read, std::span<const std::uint64_t> cursors, const CommitJournalVisitor& visit,
    const CommitGroupScratchIo* scratch) {
    Admitted("certified inventory", [&] { (void)SerializeCommitJournalInventory(certified); });
    const auto& context = certified.context;
    const auto& directory = context.directory_id;
    const auto cut = certified.certified.bytes;
    if (measured < kCommitJournalHeaderBytes) Fail("journal is shorter than its header");
    std::array<std::uint8_t, kCommitJournalHeaderBytes> journal_header{};
    read(0U, journal_header);
    Admitted("header", [&] { (void)ParseCommitJournalHeader(journal_header, context); });
    if (measured < cut) Fail("journal is shorter than its certified cut " + At(cut));

    CommitJournalScan scan;
    scan.measured_bytes = measured;
    std::optional<ScratchGroups> groups;
    if (scratch) groups.emplace(*scratch);
    const auto admit = [&](std::span<const std::uint8_t> record, std::uint64_t at, bool within_cut) {
        if (!groups) return scan.groups.Admit(record, directory, at, within_cut, visit);
        return AdmitRecord(record, directory, at, within_cut, visit,
            [&](const CommitJournalRecord& admitted, const crypto::Sha256Digest& digest) { groups->Admit(admitted, digest); });
    };
    crypto::Sha256 prefix;
    prefix.Update(journal_header);
    CommitJournalCut last{kCommitJournalHeaderBytes, {}, CommitRecordKind::kNone, {}};
    std::vector<std::optional<CommitJournalPrefixProof>> found(cursors.size());
    const auto boundary = [&](std::uint64_t at) {
        if (std::find(cursors.begin(), cursors.end(), at) == cursors.end()) return;
        auto copy = prefix;
        last.bytes = at;
        last.sha256 = copy.Finish();
        for (std::size_t i = 0U; i < cursors.size(); ++i) {
            if (cursors[i] == at) found[i] = CommitJournalPrefixProof{context, last, at};
        }
    };

    std::uint64_t offset = kCommitJournalHeaderBytes;
    boundary(offset);
    std::array<std::uint8_t, kHeader> header{};
    while (offset < cut) {
        if (cut - offset < kHeader) Fail("certified cut " + At(cut) + " is between records");
        read(offset, header);
        // A damaged length field below the cut is damage, never an interrupted append.
        const auto declared = Inspect(header, directory, Where(true, offset));
        if (declared.record_bytes > cut - offset) Fail("certified cut " + At(cut) + " is between records");
        const auto record = ReadRecord(read, offset, header, declared.record_bytes);
        const auto admitted = admit(record, offset, true);
        prefix.Update(record);
        offset += record.size();
        last.last_group = admitted.group;
        last.last_kind = admitted.kind;
        boundary(offset);
    }
    auto copy = prefix;
    if (copy.Finish() != certified.certified.sha256) Fail("certified prefix digest mismatch");
    if (last.last_group != certified.certified.last_group || last.last_kind != certified.certified.last_kind)
        Fail("certified last record mismatch");
    scan.certified = {context, certified.certified, cut};
    Admitted("certified prefix", [&] { ValidateCommitJournalPrefix(certified, scan.certified); });
    scan.cursors.reserve(cursors.size());
    for (std::size_t i = 0U; i < cursors.size(); ++i) {
        if (!found[i]) Fail("cursor " + At(cursors[i]) + " is not a complete record boundary within the certified cut");
        scan.cursors.push_back(*found[i]);
    }

    scan.complete_bytes = offset;
    while (offset < measured && measured - offset >= kHeader) {
        const auto remaining = measured - offset;
        read(offset, header);
        if (!HeaderChecksum(header)) {
            RequireNoLaterFraming(read, offset, offset + 1U, measured);
            break;
        }
        const auto declared = Inspect(header, directory, Where(false, offset));
        const auto check_later = [&](std::uint64_t next) {
            if (declared.kind == CommitRecordKind::kDecision) {
                const auto extent = RecoverCommitDecisionExtent(header, remaining,
                    [&](std::uint64_t at, std::span<std::uint8_t> bytes) { read(offset + at, bytes); });
                if (extent.checked_record_end) {
                    next = std::min(next, offset + *extent.checked_record_end);
                } else {
                    // An unchecked inner length can cover later records. Search
                    // the disputed range, excluding only bounded binary tags.
                    RequireNoLaterFraming(read, offset, offset + kHeader, measured, true, extent.tag);
                }
            }
            RequireNoLaterFraming(read, offset, next, measured);
        };
        if (declared.record_bytes > remaining) {
            check_later(measured);
            break;
        }
        const auto record = ReadRecord(read, offset, header, declared.record_bytes);
        if (!FinalChecksum(record)) {
            check_later(offset + record.size());
            break;
        }
        const auto admitted = admit(record, offset, false);
        if (!scratch) scan.uncertified.push_back(admitted);
        prefix.Update(record);
        offset += record.size();
        scan.complete_bytes = offset;
    }
    scan.complete_sha256 = prefix.Finish();
    return scan;
}

}  // namespace chunkdb
