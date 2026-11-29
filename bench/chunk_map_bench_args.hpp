// Options and data directories of chunkdb_chunk_map_bench.
#pragma once

#include <cstddef>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <string_view>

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
    bool lookup_breakdown = false;
};

inline constexpr char kUsage[] =
    "Usage: chunkdb_chunk_map_bench [options]\n"
    "  --chunks N       loaded chunks the many side spreads over, at least 2 (default 16384)\n"
    "  --ops N          operations per timed window, a multiple of 1024 (default 204800)\n"
    "  --runs N         runs, each on a fresh store (default 15)\n"
    "  --data-dir PATH  parent of a new benchmark workspace (default: temp dir)\n"
    "  --keep-data      keep the benchmark workspace\n"
    "  --lookup-breakdown  time each map lookup and the hash for the one-chunk key\n";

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
        } else if (arg == "--lookup-breakdown") {
            args.lookup_breakdown = true;
        } else if (arg == "--help" || arg == "-h") {
            args.help = true;
        } else {
            throw std::invalid_argument("unknown argument: " + std::string(arg));
        }
    }
    return args;
}

}  // namespace chunkdb::chunk_map_bench
