#include "fuzz_common.hpp"
#include "replication_push.hpp"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > chunkdb::fuzz::kMaxInput) return 0;
    const auto text = chunkdb::fuzz::Text(data, size);
    chunkdb::fuzz::Rejectable([&] {
        // APPLY decodes the frame, reads its epoch, then the whole push for the table.
        const auto value = chunkdb::DecodeReplicationValue(text);
        (void)chunkdb::ReadReplicationPushHeader(value);
        for (const std::uint8_t dims : {std::uint8_t{2}, std::uint8_t{3}})
            chunkdb::fuzz::Rejectable([&] { (void)chunkdb::ReadReplicationPush(value, dims, "default"); });
    });
    return 0;
}
