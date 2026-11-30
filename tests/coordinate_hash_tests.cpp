#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <limits>
#include <memory>
#include <unordered_set>
#include <vector>

#include "chunkdb/detail/flat_chunk_registry.hpp"
#include "chunkdb/types.hpp"
#include "txn_block_allocation_guard.hpp"

namespace {
template <typename Keys>
void CheckBuckets(const Keys& keys, std::size_t count) {
    // Count each bucket by key: bucket_size's local iterators copy the stateful hash, which
    // GCC 15 at -O2 falsely reports as maybe-uninitialized.
    std::vector<std::size_t> buckets(keys.bucket_count());
    for (const auto& key : keys) ++buckets[keys.bucket(key)];
    const std::size_t maximum = *std::max_element(buckets.begin(), buckets.end());
    assert(keys.size() == count && maximum <= 16U);
}

template <typename Coord, typename Hash>
void CheckFlatFamily(const std::unordered_set<Coord, Hash>& keys, const Hash& hash) {
    chunkdb::detail::FlatChunkRegistry<Coord, Coord, Hash> registry(hash);
    for (const auto& key : keys) assert(registry.emplace(key, std::make_shared<Coord>(key)).second);
    assert(registry.size() == keys.size());
    std::size_t overflow = 0U;
    for (const auto& key : keys) {
        const auto found = registry.find(key);
        assert(found != registry.end() && *found->second == key);
        if (!registry.probe_distance(key)) ++overflow;
    }
    assert(overflow <= keys.size() / 16U);
}

template <typename Coord, typename Hash>
void Distribution(std::uint64_t seed, bool three_axes) {
    constexpr std::size_t count = 8192U;
    const Hash hash(seed);
    std::unordered_set<Coord, Hash> keys(0U, hash);
    keys.reserve(count);
    for (std::int64_t i = 0; i < static_cast<std::int64_t>(count); ++i) {
        const auto z = three_axes ? (i * 17 + 3) : 0;
        // All these keys shared one old XOR/shift hash bucket.
        const Coord coord{(i << 1U) ^ (z << 2U), i, z};
        assert(keys.insert(coord).second);
    }
    CheckBuckets(keys, count);
    CheckFlatFamily(keys, hash);
    assert(hash(Coord{2, 0}) != hash(Coord{0, 1}));
    chunkdb::detail::FlatChunkRegistry<Coord, Coord, Hash> extremes(hash);
    for (const auto x : {std::numeric_limits<std::int64_t>::min(), std::int64_t{-1}, std::int64_t{0},
                        std::numeric_limits<std::int64_t>::max()}) {
        const Coord coord{x, x, three_axes ? x : 0};
        assert(hash(coord) == hash(coord));
        assert(hash(coord) != hash(Coord{x, x, three_axes ? x ^ 1 : 1}));
        assert(hash(coord) != Hash(seed ^ UINT64_C(0x9e3779b97f4a7c15))(coord));
        const auto owner = std::make_shared<Coord>(coord);
        assert(extremes.emplace(coord, owner).second);
        assert(extremes.find(coord)->second == owner);
        assert(extremes.find(Coord{x, x, three_axes ? x ^ 1 : 1}) == extremes.end());
    }
}

template <typename Coord, typename Hash>
void AxisSymmetry(std::uint64_t seed) {
    constexpr std::size_t count = 8192U;
    const Hash hash(seed);
    for (const bool three_axes : {false, true}) {
        std::unordered_set<Coord, Hash> keys(0U, hash);
        keys.reserve(count);
        for (std::int64_t i = -static_cast<std::int64_t>(count / 2U);
             i < static_cast<std::int64_t>(count / 2U); ++i) {
            // A symmetric XOR of identically salted axes would cancel x and y.
            assert(keys.insert(Coord{i, i, three_axes ? i + 1 : 0}).second);
        }
        CheckBuckets(keys, count);
        CheckFlatFamily(keys, hash);
    }
    const auto xyz = hash(Coord{-17, 2, 31});
    assert(xyz != hash(Coord{2, -17, 31}));
    assert(xyz != hash(Coord{31, 2, -17}));
    assert(xyz != hash(Coord{-17, 31, 2}));
}

struct ConstantHash {
    std::size_t code = 0U;
    std::size_t operator()(const chunkdb::ChunkCoord&) const noexcept { return code; }
};

void FlatFullHashCollisions(std::size_t code) {
    using chunkdb::ChunkCoord;
    using Registry = chunkdb::detail::FlatChunkRegistry<ChunkCoord, std::int64_t, ConstantHash>;
    Registry registry(ConstantHash{code});
    constexpr auto count = 3U * Registry::kMaxProbes;
    assert(registry.find({}) == registry.end() && registry.begin() == registry.end());
    for (std::size_t i = 0; i < count; ++i) {
        const auto x = static_cast<std::int64_t>(i);
        const auto [it, inserted] = registry.emplace({x, 0}, std::make_shared<std::int64_t>(x));
        assert(inserted && it->first.x == x && *it->second == x);
    }
    std::size_t primary = 0U;
    for (std::size_t i = 0; i < count; ++i) {
        const auto x = static_cast<std::int64_t>(i);
        if (registry.probe_distance({x, 0})) ++primary;
        const auto [it, inserted] = registry.emplace({x, 0}, std::make_shared<std::int64_t>(-1));
        assert(!inserted && *it->second == x);
    }
    assert(primary == Registry::kMaxProbes);
    assert(registry.find({-1, 0}) == registry.end());

    std::array<bool, count> visited{};
    for (auto it = registry.begin(); it != registry.end();) {
        const auto i = static_cast<std::size_t>(it->first.x);
        assert(i < count && !visited[i]);
        visited[i] = true;
        if (i % 2U == 0U) it = registry.erase(it);
        else ++it;
    }
    for (std::size_t i = 0; i < count; ++i) {
        const auto x = static_cast<std::int64_t>(i);
        assert(visited[i]);
        const auto it = registry.find({x, 0});
        if (i % 2U == 0U) assert(it == registry.end());
        else assert(it != registry.end() && *it->second == x);
    }
    assert(registry.size() == count / 2U);
    for (std::size_t i = 0; i < count; i += 2U) {
        const auto x = static_cast<std::int64_t>(i);
        const auto [it, inserted] = registry.emplace({x, 0}, std::make_shared<std::int64_t>(x));
        assert(inserted);
        // The admission rollback erases the exact insertion via its iterator.
        registry.erase_at(it);
        assert(registry.erase(ChunkCoord{x, 0}) == 0U);
    }
    for (auto it = registry.begin(); it != registry.end();) it = registry.erase(it);
    assert(registry.empty() && registry.begin() == registry.end());
}

void FlatEraseAcrossAnotherHome() {
    using chunkdb::ChunkCoord;
    const auto hash = [](const ChunkCoord& key) noexcept { return static_cast<std::size_t>(key.y); };
    chunkdb::detail::FlatChunkRegistry<ChunkCoord, int, decltype(hash)> registry(hash);
    assert(registry.emplace({0, 0}, std::make_shared<int>(0)).second);
    assert(registry.emplace({1, 1}, std::make_shared<int>(1)).second);
    assert(registry.emplace({2, 0}, std::make_shared<int>(2)).second);
    assert(registry.probe_distance({2, 0}) == 2U);
    assert(registry.erase(ChunkCoord{0, 0}) == 1U);
    assert(registry.probe_distance({1, 1}) == 0U && registry.probe_distance({2, 0}) == 2U);
    assert(registry.find({0, 0}) == registry.end());
}

using chunkdb::ChunkCoord;

struct HomeHash {
    std::size_t operator()(const ChunkCoord& key) const noexcept { return static_cast<std::size_t>(key.y); }
};

using HomeRegistry = chunkdb::detail::FlatChunkRegistry<ChunkCoord, int, HomeHash>;

void GrowAndDrain(HomeRegistry& registry) {
    constexpr std::int64_t peak = 1024;
    auto owner = std::make_shared<int>(7);
    for (std::int64_t i = 0; i < peak; ++i) assert(registry.emplace({i, i}, owner).second);
    const auto allocation = registry.allocation_bytes();
    for (std::int64_t i = 0; i < peak - 1; ++i) assert(registry.erase(ChunkCoord{i, i}) == 1U);
    assert(registry.size() == 1U && registry.allocation_bytes() == allocation);
    auto last = registry.begin();
    assert((last != registry.end() && last->first == ChunkCoord{peak - 1, peak - 1}));
    assert(++last == registry.end());
    assert(registry.erase(registry.begin()) == registry.end());
    assert(registry.empty() && registry.begin() == registry.end());
}

void FlatEraseLongDisplacedRun() {
    HomeRegistry registry;
    GrowAndDrain(registry);
    constexpr std::int64_t run = 256;
    auto owner = std::make_shared<int>(7);
    assert(registry.emplace({0, 0}, owner).second);
    for (std::int64_t i = 1; i <= run; ++i) {
        assert(registry.emplace({i, i - 1}, owner).second);
        assert(registry.probe_distance({i, i - 1}) == 1U);
    }
    const auto first = registry.find({1, 0}).operator->();
    const auto last = registry.find({run, run - 1}).operator->();
    registry.erase_at(registry.find({0, 0}));
    assert(registry.find({0, 0}) == registry.end());
    assert(registry.find({1, 0}).operator->() == first && registry.find({run, run - 1}).operator->() == last);
    for (std::int64_t i = 1; i <= run; ++i) assert(registry.probe_distance({i, i - 1}) == 1U);
    assert(registry.emplace({-1, 0}, owner).second && registry.probe_distance({-1, 0}) == 0U);
    assert(registry.probe_distance({1, 0}) == 1U);
}

void CheckFailedInsert(HomeRegistry& registry, const std::vector<HomeRegistry::value_type>& prior,
    const ChunkCoord& key, std::size_t allocation_limit = 0U) {
    const auto owner = std::make_shared<int>(-1);
    const auto allocation = registry.allocation_bytes();
    const auto buckets = registry.bucket_count();
    bool rejected = false;
    {
        const txn_block_allocation::Guard deny_allocation(allocation_limit);
        try { registry.emplace(key, owner); }
        catch (const std::bad_alloc&) { rejected = true; }
    }
    assert(rejected && registry.size() == prior.size() && registry.find(key) == registry.end());
    assert(registry.allocation_bytes() == allocation && registry.bucket_count() == buckets);
    for (const auto& [old_key, old_owner] : prior) {
        const auto found = registry.find(old_key);
        assert(found != registry.end() && found->second == old_owner);
    }
    const auto [found, inserted] = registry.emplace(key, owner);
    assert(inserted && found->second == owner && registry.size() == prior.size() + 1U);
    for (const auto& [old_key, old_owner] : prior) {
        const auto resident = registry.find(old_key);
        assert(resident != registry.end() && resident->second == old_owner);
    }
}

void FlatAllocationFailures() {
    {
        HomeRegistry registry;
        std::vector<HomeRegistry::value_type> prior;
        for (int i = 0; i < 32; ++i) {
            prior.emplace_back(ChunkCoord{i, i}, std::make_shared<int>(i));
            assert(registry.emplace(prior.back().first, prior.back().second).second);
        }
        assert(registry.bucket_count() == 2U * prior.size());
        CheckFailedInsert(registry, prior, {32, 32});
        assert(registry.bucket_count() == 4U * prior.size());

        // Allow the next primary array but deny its larger tail reserve.
        // With 32 colliders this fails after the replacement copied some
        // residents, since only 16 fit the home bucket's primary window.
        HomeRegistry colliding;
        for (auto& entry : prior) {
            entry.first.y = 0;
            assert(colliding.emplace(entry.first, entry.second).second);
        }
        CheckFailedInsert(colliding, prior, {32, 0}, registry.allocation_bytes());
        assert(colliding.bucket_count() == registry.bucket_count());
    }
    {
        HomeRegistry registry;
        GrowAndDrain(registry);
        std::vector<HomeRegistry::value_type> prior;
        for (int i = 16; i < 80; ++i) {
            prior.emplace_back(ChunkCoord{i, i}, std::make_shared<int>(i));
            assert(registry.emplace(prior.back().first, prior.back().second).second);
        }
        for (int i = 0; i < 16; ++i) {
            prior.emplace_back(ChunkCoord{i, 0}, std::make_shared<int>(i));
            assert(registry.emplace(prior.back().first, prior.back().second).second);
        }
        const auto buckets = registry.bucket_count();
        CheckFailedInsert(registry, prior, {-1, 0});
        assert(registry.bucket_count() == buckets && !registry.probe_distance({-1, 0}));
        const auto expanded = registry.allocation_bytes();
        for (int i = 16; i < 48; ++i) {
            assert(registry.emplace({i, 0}, std::make_shared<int>(i)).second);
            assert(registry.allocation_bytes() == expanded);
        }
    }
}

struct CountedKey {
    int x = 0;
    static inline std::size_t moves = 0U;
    explicit CountedKey(int value) noexcept : x(value) {}
    CountedKey() = default;
    CountedKey(const CountedKey&) = default;
    CountedKey(CountedKey&&) = default;
    CountedKey& operator=(const CountedKey&) = default;
    CountedKey& operator=(CountedKey&& other) noexcept {
        ++moves;
        x = other.x;
        return *this;
    }
    bool operator==(const CountedKey&) const noexcept = default;
    bool operator<(const CountedKey& other) const noexcept { return x < other.x; }
};

void FlatErasePackedTail() {
    const auto hash = [](const CountedKey&) noexcept { return std::size_t{0}; };
    chunkdb::detail::FlatChunkRegistry<CountedKey, int, decltype(hash)> registry(hash);
    constexpr int count = 512;
    for (int i = 0; i < count; ++i) assert(registry.emplace(CountedKey{i}, std::make_shared<int>(i)).second);
    for (int i = 16; i < count; i += 2) {
        const CountedKey key{i};
        const auto victim = registry.find(key);
        assert(victim != registry.end() && !registry.probe_distance(key));
        CountedKey::moves = 0U;
        registry.erase_at(victim);
        assert(CountedKey::moves <= 1U && registry.find(key) == registry.end());
    }
    for (int i = 0; i < count; ++i) {
        const auto found = registry.find(CountedKey{i});
        if (i >= 16 && i % 2 == 0) assert(found == registry.end());
        else assert(found != registry.end() && *found->second == i);
    }
}
}

int main() {
    for (const auto seed : {UINT64_C(0), UINT64_C(1), UINT64_C(0x123456789abcdef0), UINT64_MAX}) {
        for (const bool three_axes : {false, true}) {
            Distribution<chunkdb::ChunkCoord, chunkdb::ChunkCoordHash>(seed, three_axes);
            Distribution<chunkdb::LargeChunkCoord, chunkdb::LargeChunkCoordHash>(seed, three_axes);
        }
        AxisSymmetry<chunkdb::ChunkCoord, chunkdb::ChunkCoordHash>(seed);
        AxisSymmetry<chunkdb::LargeChunkCoord, chunkdb::LargeChunkCoordHash>(seed);
    }
    assert(chunkdb::ChunkCoordHash{}({-1, 2, 3}) == chunkdb::ChunkCoordHash{}({-1, 2, 3}));
    assert(chunkdb::ChunkCoordHash{}({-1, 2, 3}) == chunkdb::LargeChunkCoordHash{}({-1, 2, 3}));
    FlatFullHashCollisions(0U);
    FlatFullHashCollisions(std::numeric_limits<std::size_t>::max());
    FlatEraseAcrossAnotherHome();
    FlatEraseLongDisplacedRun();
    FlatAllocationFailures();
    FlatErasePackedTail();
}
