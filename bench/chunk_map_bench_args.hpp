// Options and data directories of chunkdb_chunk_map_bench.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "bench_args.hpp"

namespace chunkdb::chunk_map_bench {

inline constexpr std::size_t kSegmentOps = 1024;

struct Args {
    std::size_t chunks = 16384;
    std::size_t ops = 200 * kSegmentOps;
    std::size_t runs = 15;
    std::filesystem::path data_dir;
    bool keep_data = false;
    bool help = false;
    bool mixed_3d = false;
    bool lookup_breakdown = false;
    bool lookup_query_hash = false;
    std::optional<std::uint64_t> replica_hash_seed{};
    std::vector<std::uint64_t> lookup_seeds{};
};

inline constexpr char kUsage[] =
    "Usage: chunkdb_chunk_map_bench [options]\n"
    "  --chunks N       loaded chunks the many side spreads over, at least 2 (default 16384)\n"
    "  --ops N          operations per timed window, a multiple of 1024 (default 204800)\n"
    "  --runs N         runs per seed in lookup-only mode, or fresh stores otherwise (default 15)\n"
    "  --data-dir PATH  parent of a new benchmark workspace (default: temp dir)\n"
    "  --keep-data      keep the benchmark workspace\n"
    "  --mixed-3d       run the warm windows with 8x3x4 large chunks and nonzero z\n"
    "  --lookup-breakdown     time one-chunk read stages, map hits and coordinate hashers\n"
    "  --lookup-query-hash    time query hashes and bucket probes with --lookup-breakdown\n"
    "  --replica-hash-seed N  replay a replica map seed with --lookup-breakdown\n"
    "  --lookup-seed N       compare in-memory registry layouts on this seed (repeat for a fixed list)\n";

inline Args ParseArgs(int argc, const char* const* argv) {
    Args args;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        auto require_value = [&](const char* name) {
            if (i + 1 >= argc) {
                throw std::invalid_argument(std::string("missing value for ") + name);
            }
            ++i;
            return std::string(argv[i]);
        };
        if (arg == "--chunks") {
            args.chunks = bench::ParseSize(require_value("--chunks"), "--chunks");
            if (args.chunks < 2 || args.chunks > (std::size_t{1} << 24)) {
                throw std::invalid_argument("--chunks must be between 2 and 16777216");
            }
        } else if (arg == "--ops") {
            args.ops = bench::ParseSize(require_value("--ops"), "--ops");
            if (args.ops % kSegmentOps != 0) {
                throw std::invalid_argument("--ops must be a multiple of 1024");
            }
        } else if (arg == "--runs") {
            args.runs = bench::ParseSize(require_value("--runs"), "--runs");
        } else if (arg == "--data-dir") {
            args.data_dir = require_value("--data-dir");
            if (args.data_dir.empty()) {
                throw std::invalid_argument("--data-dir must not be empty");
            }
        } else if (arg == "--keep-data") {
            args.keep_data = true;
        } else if (arg == "--mixed-3d") {
            args.mixed_3d = true;
        } else if (arg == "--lookup-breakdown") {
            args.lookup_breakdown = true;
        } else if (arg == "--lookup-query-hash") {
            args.lookup_query_hash = true;
        } else if (arg == "--replica-hash-seed") {
            args.replica_hash_seed = bench::ParseSize<std::uint64_t>(
                require_value("--replica-hash-seed"), "--replica-hash-seed", 0U);
        } else if (arg == "--lookup-seed") {
            const auto seed = bench::ParseSize<std::uint64_t>(require_value("--lookup-seed"), "--lookup-seed", 0U);
            if (std::find(args.lookup_seeds.begin(), args.lookup_seeds.end(), seed) != args.lookup_seeds.end()) {
                throw std::invalid_argument("--lookup-seed values must be distinct");
            }
            args.lookup_seeds.push_back(seed);
        } else if (arg == "--help" || arg == "-h") {
            args.help = true;
        } else {
            throw std::invalid_argument("unknown argument: " + std::string(arg));
        }
    }
    if (args.mixed_3d && (args.lookup_breakdown || args.lookup_query_hash || args.replica_hash_seed ||
        !args.lookup_seeds.empty())) {
        throw std::invalid_argument("--mixed-3d runs separately from lookup diagnostics");
    }
    if (!args.lookup_seeds.empty() && (args.lookup_breakdown || args.lookup_query_hash || args.replica_hash_seed)) {
        throw std::invalid_argument("--lookup-seed runs lookup windows separately from --lookup-breakdown");
    }
    if (args.replica_hash_seed && !args.lookup_breakdown) {
        throw std::invalid_argument("--replica-hash-seed requires --lookup-breakdown");
    }
    if (args.lookup_query_hash && !args.lookup_breakdown) {
        throw std::invalid_argument("--lookup-query-hash requires --lookup-breakdown");
    }
    return args;
}

}  // namespace chunkdb::chunk_map_bench
