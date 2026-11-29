#include "commit_group_journal.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>

#include "chunkdb/crc32.hpp"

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
template <typename UInt> UInt Stored(std::span<const std::uint8_t> bytes, std::size_t at) {
    UInt value = 0U;
    for (std::size_t i = 0U; i < sizeof(UInt); ++i) value |= static_cast<UInt>(bytes[at + i]) << (8U * i);
    return value;
}
template <typename UInt> void Store(std::span<std::uint8_t> bytes, std::size_t at, UInt value) {
    for (std::size_t i = 0U; i < sizeof(UInt); ++i) bytes[at + i] = static_cast<std::uint8_t>(value >> (8U * i));
}
bool HeaderChecksum(std::span<const std::uint8_t> header) {
    return Stored<std::uint32_t>(header, 60U) == Crc32(header.data(), 60U);
}
bool FinalChecksum(std::span<const std::uint8_t> record) {
    return Stored<std::uint32_t>(record, record.size() - 4U) == Crc32(record.data(), record.size() - 4U);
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
// Any checksum-valid record header after an invalid record is evidence of
// later framing, so the invalid record is damage rather than an interrupted append.
void RequireNoLaterFraming(const CommitJournalReader& read, std::uint64_t invalid, std::uint64_t from, std::uint64_t end) {
    std::vector<std::uint8_t> window;
    for (std::uint64_t at = from; at < end && end - at >= kHeader;) {
        const auto amount = static_cast<std::size_t>(std::min<std::uint64_t>(kSearchWindow, end - at));
        window.resize(amount);
        read(at, window);
        for (std::size_t i = 0U; i + kHeader <= amount; ++i) {
            if (FramedHeader(std::span(window).subspan(i, kHeader)))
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

// A compressed binary radix tree over the 128-bit group ID. Scratch grows by
// one leaf and at most one branch per decision. The first differing key bit
// determines the branch and every lookup walks at most 128 branches.
class ScratchGroups {
  public:
    explicit ScratchGroups(const CommitJournalScratch& scratch) : scratch_(scratch) {}

    void Admit(const CommitJournalRecord& record, const crypto::Sha256Digest& digest) {
        const auto& key = record.group;
        if (root_ == 0U) {
            root_ = Append(Leaf(key, AdmitGroup({}, record, digest)));
            return;
        }
        const auto found = Find(key, kLeaf);
        const auto node = Read(found.slot);
        const auto other = std::span(node).subspan(4U, key.size());
        const auto mismatch = std::mismatch(key.begin(), key.end(), other.begin());
        if (mismatch.first == key.end()) {
            CommitJournalGroup current;
            std::copy_n(node.begin() + 20U, current.decision.size(), current.decision.begin());
            current.receipt = node[1] != 0U;
            Write(found.slot, Leaf(key, AdmitGroup(current, record, digest)));
            return;
        }

        const auto next = AdmitGroup({}, record, digest);
        const auto difference = static_cast<std::uint8_t>(*mismatch.first ^ *mismatch.second);
        const auto byte = static_cast<std::size_t>(mismatch.first - key.begin());
        const auto bit = static_cast<std::uint8_t>(8U * byte + static_cast<unsigned>(std::countl_zero(difference)));
        const auto link = Find(key, bit);
        const auto side = Side(key, bit);
        const auto leaf = Append(Leaf(key, next));
        Node branch{};
        branch[0] = bit;
        Store(branch, ChildSlot(side), leaf);
        Store(branch, ChildSlot(1U - side), link.slot);
        const auto split = Append(branch);
        if (link.parent == 0U) {
            root_ = split;
        } else {
            auto parent = Read(link.parent);
            Store(parent, ChildSlot(Side(key, parent[0])), split);
            Write(link.parent, parent);
        }
    }

  private:
    using Node = std::array<std::uint8_t, 56U>;
    static constexpr std::uint8_t kLeaf = 128U;
    struct Link {
        std::uint64_t slot = 0U;
        std::uint64_t parent = 0U;
    };

    static Node Leaf(const CommitGroupId& key, const CommitJournalGroup& group) {
        Node node{};
        node[0] = kLeaf;
        node[1] = group.receipt ? 1U : 0U;
        std::copy(key.begin(), key.end(), node.begin() + 4U);
        std::copy(group.decision.begin(), group.decision.end(), node.begin() + 20U);
        return node;
    }
    static std::size_t Side(const CommitGroupId& key, std::uint8_t bit) {
        return (key[bit / 8U] >> (7U - bit % 8U)) & 1U;
    }
    static std::size_t ChildSlot(std::size_t side) { return 4U + side * sizeof(std::uint64_t); }
    static std::uint64_t Offset(std::uint64_t slot) { return (slot - 1U) * Node{}.size(); }

    Node Read(std::uint64_t slot) const {
        if (slot == 0U || slot > slots_) Fail("invalid recovery scratch index reference");
        Node node{};
        scratch_.read(Offset(slot), node);
        if (!FinalChecksum(node) || node[0] > kLeaf || node[1] > 1U) Fail("invalid recovery scratch index node");
        return node;
    }
    void Write(std::uint64_t slot, Node node) const {
        Store(node, node.size() - 4U, Crc32(node.data(), node.size() - 4U));
        scratch_.write(Offset(slot), node);
    }
    std::uint64_t Append(const Node& node) {
        if (slots_ >= static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) / node.size())
            Fail("recovery scratch index exceeds file position limit");
        Write(++slots_, node);
        return slots_;
    }
    Link Find(const CommitGroupId& key, std::uint8_t before) const {
        Link at{root_, 0U};
        unsigned minimum = 0U;
        for (;;) {
            const auto node = Read(at.slot);
            const auto bit = node[0];
            if (bit < minimum) Fail("invalid recovery scratch index order");
            if (bit >= before) return at;
            at = {Stored<std::uint64_t>(node, ChildSlot(Side(key, bit))), at.slot};
            minimum = static_cast<unsigned>(bit) + 1U;
        }
    }

    const CommitJournalScratch& scratch_;
    std::uint64_t root_ = 0U;
    std::uint64_t slots_ = 0U;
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
    const CommitJournalScratch* scratch) {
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
        if (declared.record_bytes > remaining) {
            if (declared.kind == CommitRecordKind::kDecision) {
                const auto extent = RecoverCommitDecisionExtent(header, remaining,
                    [&](std::uint64_t at, std::span<std::uint8_t> bytes) { read(offset + at, bytes); });
                if (extent) RequireNoLaterFraming(read, offset, offset + *extent, measured);
            }
            break;
        }
        const auto record = ReadRecord(read, offset, header, declared.record_bytes);
        if (!FinalChecksum(record)) {
            RequireNoLaterFraming(read, offset, offset + record.size(), measured);
            break;
        }
        const auto admitted = admit(record, offset, false);
        if (!scratch) scan.uncertified.push_back(admitted);
        offset += record.size();
        scan.complete_bytes = offset;
    }
    return scan;
}

}  // namespace chunkdb
