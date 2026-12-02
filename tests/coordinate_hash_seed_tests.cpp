#include <bit>
#include <cassert>
#include <cstdint>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "chunkdb/types.hpp"
#include "crypto.hpp"

namespace {
bool fail = false;
unsigned calls = 0U;

std::size_t FullCoordinateMix(chunkdb::ChunkCoord key, const chunkdb::detail::CoordinateHashSalts& salts) {
    using chunkdb::detail::MixCoordinateWord;
    const auto x = MixCoordinateWord(static_cast<std::uint64_t>(key.x) + salts.x);
    const auto y = MixCoordinateWord(static_cast<std::uint64_t>(key.y) + salts.y);
    const auto z = MixCoordinateWord(static_cast<std::uint64_t>(key.z) + salts.z);
    const auto mixed = x ^ std::rotl(y, 21) ^ std::rotl(z, 42);
    return static_cast<std::size_t>(sizeof(std::size_t) < sizeof(mixed) ? mixed ^ (mixed >> 32U) : mixed);
}
}
namespace chunkdb::crypto {
// A standalone link substitute: no operating-system random source is needed
// to prove that seed failure propagates rather than selecting a fixed salt.
std::vector<std::uint8_t> RandomBytes(std::size_t bytes) {
    assert(bytes == 8U);
    ++calls;
    if (fail) throw std::runtime_error("random source unavailable");
    return std::vector<std::uint8_t>(bytes, 0xA5U);
}
}

int main(int argc, char** argv) {
    fail = argc == 2 && std::string_view(argv[1]) == "--failure";
    constexpr auto seed = UINT64_C(0xa5a5a5a5a5a5a5a5);
    const auto expected = chunkdb::ChunkCoordHash{seed}({1, 2, 3});
    assert(chunkdb::LargeChunkCoordHash{seed}({1, 2, 3}) == expected && calls == 0U);
    if (fail) {
        bool failed = false;
        try { (void)chunkdb::ChunkCoordHash{}; }
        catch (const std::runtime_error&) { failed = true; }
        assert(failed && calls == 1U);
        return 0;
    }
    assert(argc == 1);
    const chunkdb::ChunkCoordHash first;
    const chunkdb::LargeChunkCoordHash second;
    const auto& salts = chunkdb::detail::DefaultCoordinateHashSalts();
    const auto expected_salts = chunkdb::detail::MakeCoordinateHashSalts(seed);
    assert(salts.x == expected_salts.x && salts.y == expected_salts.y && salts.z == expected_salts.z);
    assert(salts.zero_z == std::rotl(chunkdb::detail::MixCoordinateWord(salts.z), 42));
    assert(&salts == &chunkdb::detail::DefaultCoordinateHashSalts());
    assert(first({1, 2, 3}) == expected && second({1, 2, 3}) == expected);
    for (const auto z : {std::int64_t{0}, std::int64_t{-5}}) {
        const auto full = FullCoordinateMix({9, -4, z}, salts);
        assert(first({9, -4, z}) == full && second({9, -4, z}) == full);
        assert(chunkdb::ChunkCoordHash{seed}({9, -4, z}) == full);
        assert(chunkdb::LargeChunkCoordHash{seed}({9, -4, z}) == full);
    }
    assert(first({1, 2, 3}) == first({1, 2, 3}) && calls == 1U);
}
