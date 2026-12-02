#include "fuzz_common.hpp"
#include "populated_index_format.hpp"

#include <sstream>
#include <string>

namespace {
using chunkdb::fuzz::Bytes;
using chunkdb::fuzz::IndexLogHeaderBytes;
using chunkdb::fuzz::IndexLogRecordBytes;

void Parse(const Bytes& bytes, unsigned model) {
    const auto& geometry = chunkdb::fuzz::IndexModel(model);
    const auto coord = chunkdb::fuzz::IndexCoord(model);
    const auto large = geometry.ChunkToLarge(coord);
    const std::string text(bytes.begin(), bytes.end());
    const auto read = [&](auto&& parse) {
        chunkdb::fuzz::Rejectable([&] {
            std::istringstream input(text, std::ios::binary);
            parse(input);
        });
    };
    // A shard log: whole, cut after its first record, and cut where the
    // input selects, aligned to a record or not.
    read([&](std::istream& input) {
        (void)chunkdb::ReadChunkIndexLog(input, text.size(), geometry, chunkdb::fuzz::kId, large);
    });
    read([&](std::istream& input) {
        (void)chunkdb::ReadChunkIndexLog(input, text.size(), geometry, chunkdb::fuzz::kId, large,
            IndexLogHeaderBytes(geometry) + IndexLogRecordBytes(geometry), [](const chunkdb::ChunkIndexRecord&) {});
    });
    read([&](std::istream& input) {
        (void)chunkdb::ReadChunkIndexLog(input, text.size(), geometry, chunkdb::fuzz::kId, large,
            chunkdb::fuzz::IndexLogCut(geometry, model), [](const chunkdb::ChunkIndexRecord&) {});
    });
    read([&](std::istream& input) {
        (void)chunkdb::ReadIndexInventoryHeader(input, text.size(), geometry, chunkdb::fuzz::kId);
    });
    read([&](std::istream& input) {
        (void)chunkdb::ReadIndexInventory(input, text.size(), geometry, chunkdb::fuzz::kId,
            [](const chunkdb::IndexInventoryEntry&) {});
    });
    read([&](std::istream& input) {
        (void)chunkdb::ReadChunkCountRecord(input, geometry, chunkdb::fuzz::kId, coord);
    });
}
void RepairChecksums(Bytes& bytes, unsigned model) {
    const auto& geometry = chunkdb::fuzz::IndexModel(model);
    if (chunkdb::fuzz::HasMagic(bytes, "CKII")) {
        chunkdb::fuzz::RepairCrcAt(bytes, 56U);
        chunkdb::fuzz::RepairTrailingCrc(bytes); // It also covers the fixed header.
        return;
    }
    // A log or a count file: the header, then whole records.
    const auto header = IndexLogHeaderBytes(geometry);
    const auto record = IndexLogRecordBytes(geometry);
    if (bytes.size() < header) return;
    chunkdb::fuzz::RepairCrcAt(bytes, header - 4U);
    for (auto end = header + record; end <= bytes.size(); end += record) {
        chunkdb::fuzz::Put32(bytes, end - 4U, chunkdb::Crc32(bytes.data() + end - record, record - 4U));
    }
}
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0U || size > chunkdb::fuzz::kMaxInput) return 0;
    const unsigned model = data[0];
    Bytes bytes(data + 1U, data + size);
    Parse(bytes, model);
    RepairChecksums(bytes, model);
    Parse(bytes, model);
    return 0;
}
