#include "fuzz_common.hpp"
#include "range_change.hpp"
#include "range_records.hpp"

#include <limits>
#include <optional>
#include <span>
#include <stdexcept>

namespace {
// Not one of the exceptions that Rejectable accepts, so libFuzzer reports it.
void Require(bool condition, const char* detail) {
    if (!condition) throw std::logic_error(detail);
}

void FileInput(const chunkdb::fuzz::Bytes& input) {
    using namespace chunkdb;
    std::optional<RangeFile> file;
    fuzz::Rejectable([&] { file = DecodeRangeFile(input); });
    if (!file) return;
    // Digests compare these bytes between members, so there is one encoding.
    Require(EncodeRangeFile(*file) == input, "a range file has two encodings");
    for (const auto& [name, record] : file->records.maps) {
        // Building the largest maps again takes too long for one input.
        if (record.map.size() > 512U) continue;
        const auto parts = record.map.Parts();
        Require(parts.size() == record.map.size(), "a map loses a range");
        Require(RangeMap::FromParts(record.map.dims(), parts).size() == parts.size(), "a map cannot be built from its ranges");
    }
    if (file->records.cluster && file->records.cluster->version == std::numeric_limits<std::uint64_t>::max()) return;
    // Every plan that the records hold can end either way.
    std::size_t left = 8U;
    for (const auto& [change, plan] : file->records.changes) {
        // Each case copies the whole file.
        if (left-- == 0U) break;
        for (const auto kind : {RangeAnswer::Kind::kMoved, RangeAnswer::Kind::kCancelled}) {
            RangeAnswer answer;
            answer.kind = kind;
            if (kind == RangeAnswer::Kind::kMoved) answer.successors = plan.targets;
            std::optional<RangeRecords> closed;
            // Several open splits together can pass the limit of a map.
            fuzz::Rejectable([&] { closed = CloseChange(file->records, change, answer); });
            if (closed) CheckRangeRecords(*closed);
        }
    }
}

void EntryInput(std::span<const std::uint8_t> input) {
    using namespace chunkdb;
    std::optional<RangeEntry> entry;
    fuzz::Rejectable([&] { entry = DecodeRangeEntry(input); });
    if (entry) {
        Require(DecodeRangeEntry(EncodeRangeEntry(*entry)) == *entry, "a range entry changed in a round trip");
        // Without the digests in the way of the records.
        entry->before = RangeRecordsDigest({});
        fuzz::Rejectable([&] { (void)ApplyRangeEntry({}, *entry); });
    }
    std::optional<RangeImportEntry> piece;
    fuzz::Rejectable([&] { piece = DecodeRangeImportEntry(input); });
    if (piece) Require(DecodeRangeImportEntry(EncodeRangeImportEntry(*piece)) == *piece, "a copied piece changed in a round trip");
}
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > chunkdb::fuzz::kMaxInput) return 0;
    chunkdb::fuzz::Bytes input(data, data + size);
    EntryInput(input);
    FileInput(input);
    chunkdb::fuzz::RepairTrailingCrc(input);
    FileInput(input);
    return 0;
}
