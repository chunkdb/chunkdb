#include "fuzz_common.hpp"
#include "crypto.hpp"
#include "wal_archive.hpp"

#include <span>

namespace {
using chunkdb::fuzz::Bytes;
void Parse(const Bytes& bytes) {
    // A file size beyond the stream limit is refused with std::length_error.
    chunkdb::fuzz::RejectableSized([&] { (void)chunkdb::ParseWalArchiveRecord(bytes); });
    chunkdb::fuzz::Rejectable([&] {
        std::uint64_t floor = 0U;
        (void)chunkdb::ParseWalArchiveChain(bytes, chunkdb::fuzz::kId, &floor);
    });
}
// A record of format 4 or later ends with the SHA-256 of the bytes before
// it, then the CRC.
void RepairCoverage(Bytes& bytes) {
    constexpr std::size_t kDigest = 32U, kCrc = 4U;
    if (!chunkdb::fuzz::HasMagic(bytes, "CKAS") || bytes.size() < 8U + kDigest + kCrc || bytes[4] < 4U) return;
    const auto covered = bytes.size() - kDigest - kCrc;
    const auto digest = chunkdb::crypto::Sha256Of(std::span(bytes).first(covered));
    std::copy(digest.begin(), digest.end(), bytes.begin() + static_cast<std::ptrdiff_t>(covered));
}
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > chunkdb::fuzz::kMaxInput) return 0;
    Bytes bytes(data, data + size);
    Parse(bytes);
    chunkdb::fuzz::RepairTrailingCrc(bytes);
    Parse(bytes); // Table and file entries behind the CRC.
    RepairCoverage(bytes);
    chunkdb::fuzz::RepairTrailingCrc(bytes);
    Parse(bytes); // The same behind the coverage digest.
    return 0;
}
