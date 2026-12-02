#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>

namespace chunkdb {

struct ChunkCoord {
    std::int64_t x = 0;
    std::int64_t y = 0;
    std::int64_t z = 0;

    bool operator==(const ChunkCoord& other) const noexcept {
        return x == other.x && y == other.y && z == other.z;
    }

    bool operator<(const ChunkCoord& other) const noexcept {
        if (x != other.x) return x < other.x;
        if (y != other.y) return y < other.y;
        return z < other.z;
    }
};

struct LargeChunkCoord {
    std::int64_t x = 0;
    std::int64_t y = 0;
    std::int64_t z = 0;

    bool operator==(const LargeChunkCoord& other) const noexcept {
        return x == other.x && y == other.y && z == other.z;
    }

    bool operator<(const LargeChunkCoord& other) const noexcept {
        if (x != other.x) return x < other.x;
        if (y != other.y) return y < other.y;
        return z < other.z;
    }
};

namespace detail {
[[nodiscard]] std::uint64_t CoordinateHashSeed();

[[nodiscard]] constexpr std::uint64_t MixCoordinateWord(std::uint64_t value) noexcept {
    value = (value ^ (value >> 30U)) * UINT64_C(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27U)) * UINT64_C(0x94d049bb133111eb);
    return value ^ (value >> 31U);
}

struct CoordinateHashSalts {
    std::uint64_t x = 0;
    std::uint64_t y = 0;
    std::uint64_t z = 0;
    std::uint64_t zero_z = std::rotl(MixCoordinateWord(z), 42);
};

[[nodiscard]] const CoordinateHashSalts& DefaultCoordinateHashSalts();

[[nodiscard]] constexpr CoordinateHashSalts MakeCoordinateHashSalts(std::uint64_t seed) noexcept {
    return {MixCoordinateWord(seed), MixCoordinateWord(seed ^ UINT64_C(0x9e3779b97f4a7c15)),
        MixCoordinateWord(seed ^ UINT64_C(0xd1b54a32d192ed03))};
}

[[nodiscard]] constexpr std::size_t HashCoordinates(
    std::int64_t x, std::int64_t y, std::int64_t z, const CoordinateHashSalts& salts) noexcept {
    // The bucket probe waits for this result. Mix the axes independently so
    // only one finalizer is on that dependency chain. Distinct secret salts
    // and rotations keep equal or swapped axes from cancelling by symmetry.
    const auto hx = MixCoordinateWord(static_cast<std::uint64_t>(x) + salts.x);
    const auto hy = MixCoordinateWord(static_cast<std::uint64_t>(y) + salts.y);
    const auto hz = z == 0 ? salts.zero_z : std::rotl(MixCoordinateWord(static_cast<std::uint64_t>(z) + salts.z), 42);
    const auto mixed = hx ^ std::rotl(hy, 21) ^ hz;
    if constexpr (sizeof(std::size_t) < sizeof(mixed)) return static_cast<std::size_t>(mixed ^ (mixed >> 32U));
    return static_cast<std::size_t>(mixed);
}
}  // namespace detail

struct ChunkCoordHash {
    ChunkCoordHash() : salts_(detail::DefaultCoordinateHashSalts()) {}
    explicit constexpr ChunkCoordHash(std::uint64_t seed) noexcept : salts_(detail::MakeCoordinateHashSalts(seed)) {}

    [[nodiscard]] std::size_t operator()(const ChunkCoord& c) const noexcept {
        return detail::HashCoordinates(c.x, c.y, c.z, salts_);
    }

  private:
    detail::CoordinateHashSalts salts_{};
};

struct LargeChunkCoordHash {
    LargeChunkCoordHash() : salts_(detail::DefaultCoordinateHashSalts()) {}
    explicit constexpr LargeChunkCoordHash(std::uint64_t seed) noexcept
        : salts_(detail::MakeCoordinateHashSalts(seed)) {}

    [[nodiscard]] std::size_t operator()(const LargeChunkCoord& c) const noexcept {
        return detail::HashCoordinates(c.x, c.y, c.z, salts_);
    }

  private:
    detail::CoordinateHashSalts salts_{};
};

}  // namespace chunkdb
