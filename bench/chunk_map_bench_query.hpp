#pragma once

#include <cstddef>
#include <vector>

namespace chunkdb::chunk_map_bench {

template <typename Coord, bool Precomputed>
struct HashQuery {
    const Coord& coord;
    const volatile std::size_t* hash = nullptr;

    friend bool operator==(const HashQuery& query, const Coord& key) noexcept { return query.coord == key; }
};

template <typename Hash>
struct QueryHasher : Hash {
    using is_transparent = void;
    using Hash::operator();

    explicit QueryHasher(const Hash& hash) : Hash(hash) {}

    template <typename Coord, bool Precomputed>
    [[nodiscard]] std::size_t operator()(const HashQuery<Coord, Precomputed>& query) const noexcept {
        if constexpr (Precomputed) {
            return *query.hash;
        } else {
            return Hash::operator()(query.coord);
        }
    }
};

struct QueryTimingSamples {
    std::vector<double> live{};
    std::vector<double> precomputed{};
    std::vector<double> paired_savings{};

    // Record the differences before reducing across runs.
    void RecordGap(double live_gap, double precomputed_gap) {
        live.push_back(live_gap);
        precomputed.push_back(precomputed_gap);
        paired_savings.push_back(live_gap - precomputed_gap);
    }
};

}  // namespace chunkdb::chunk_map_bench
