// Large-world sparse-write benchmark.
//
// Purpose: produce ONE reproducible number for the sparse (new-chunk) write
// path instead of the several non-comparable throughput figures that used to
// live in docs/. The figure that does not depend on the "cache size / number
// of fresh chunks" ratio is the steady-state cost of a single eviction
// (`s_per_eviction`), so that is what this benchmark reports, together with
// the eviction counters it is derived from.
//
// Three deliberate differences from the ad-hoc harnesses that produced the
// historical numbers:
//
//   1. The warm-up phase (exactly `max_loaded_chunks` fresh chunks, which cost
//      no eviction because the cache is still filling) is NOT part of the
//      measured window. Mixing it in is what produced averages such as
//      "355 ops/s" where only ~25% of the operations actually evicted.
//   2. Memory is reported from the CURRENT resident set size
//      (`mach_task_basic_info` on macOS, /proc/self/statm on Linux,
//      GetProcessMemoryInfo on Windows), not from `getrusage(ru_maxrss)`.
//      `ru_maxrss` is a high-water mark that also captures transient peaks and
//      therefore overstates the per-resident-chunk cost.
//   3. The output always carries `evictions`, `eviction_forced_wal_flushes`,
//      `wal_batch_flushes` and the derived `s_per_eviction`, so a reader can
//      tell how diluted an averaged throughput number is.
//
// The store configuration is pinned (geometry, checkpoint thresholds, group
// commit, background maintenance) so that runs on different hosts and dates
// stay comparable. The recorded sparse-write profile varies `--cache`,
// `--chunks`, `--threads` and `--durability`. Memory comparisons can also
// override the WAL stream cap.
//
// A second scenario (`--scenario chunkscan`) measures full `CHUNKSCAN`
// enumeration of a large world, once against a cold cache and once against a
// warm one, because the interesting regression there is the ratio: before the
// cache merge became large-chunk-scoped, a warm cache made every page slower
// than a cold one (issue #26).
//
// `--scenario scan-pages` times each SCAN CHUNKS page instead of the whole
// walk: the current chunks, the chunks changed SINCE a position after about
// one chunk in `--changed-every` was rewritten (`--changed-layout` spread or
// clustered), the chunks WITH DATA, and the chunks as of a READ ONLY snapshot
// taken before the rewrites. Run it at two world sizes; a page's cost
// follows the page when the per-page and per-entry figures stay flat.
//
// A third scenario (`--scenario evict-load`) measures cold loads of chunks
// while background maintenance evicts and checkpoints other chunks of the
// same large chunks, and reports the load latency percentiles (issue #143).
//
// A fourth scenario (`--scenario flush`) prices the durability barrier on a
// world with `--chunks` dirty chunks: one FLUSH WAL (`WalBarrier`) over them,
// then, after dirtying them again, one clean close of the store. Both make
// every chunk's pending WAL batch durable (issue #141).
//
// Each repeat closes its store outside the measured window before deleting
// its files. In sparse-writes, `--close-store` also reports the close time.

#include "bench_args.hpp"
#include "bench_data_dir.hpp"
#include "bench_statistics.hpp"
#include "bench_workers.hpp"
#include "server_bench_system.hpp"
#include "warmup_heap_profile.hpp"

#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
#include "heap_accounting.hpp"
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#if defined(_WIN32)
#include <windows.h>
#include <psapi.h>
#else
#include <fcntl.h>
#include <sys/mount.h>
#include <sys/param.h>
#include <unistd.h>
#endif

#if defined(__APPLE__)
#include <mach/mach.h>
#include <sys/mount.h>
#endif

#if defined(__linux__)
#include <sys/statfs.h>
#if defined(__GLIBC__)
#include <malloc.h>
#endif

// Optional entry points from a preloaded gperftools libtcmalloc.
extern "C" {
int IsHeapProfilerRunning() __attribute__((weak));
char* GetHeapProfile() __attribute__((weak));
}
#endif

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/logging.hpp"

namespace {

using Clock = std::chrono::steady_clock;

double Secs(Clock::time_point a, Clock::time_point b) {
    return std::chrono::duration<double>(b - a).count();
}

std::string WarmupHeapProfilePrefix() {
#if defined(__linux__)
    const char* prefix = std::getenv("HEAPPROFILE");
    if (prefix != nullptr && *prefix != '\0' && IsHeapProfilerRunning != nullptr &&
        GetHeapProfile != nullptr && IsHeapProfilerRunning()) {
        return prefix;
    }
    throw std::invalid_argument("--profile-warmup requires preloaded gperftools libtcmalloc with HEAPPROFILE set");
#else
    throw std::invalid_argument("--profile-warmup is supported on Linux");
#endif
}

void SaveWarmupHeapProfile([[maybe_unused]] const std::string& path) {
#if defined(__linux__)
    const auto free_profile = [](char* bytes) noexcept { std::free(bytes); };
    const std::unique_ptr<char, decltype(free_profile)> profile(GetHeapProfile(), free_profile);
    chunkdb::bench::WriteWarmupHeapProfile(path, profile ? std::string_view(profile.get()) : std::string_view{});
#endif
}

void ReportWarmupRss([[maybe_unused]] std::size_t run, [[maybe_unused]] const char* phase) {
#if defined(__linux__)
    const auto close = [](std::FILE* file) noexcept { (void)std::fclose(file); };
    const std::unique_ptr<std::FILE, decltype(close)> status(std::fopen("/proc/self/status", "r"), close);
    if (!status) throw std::runtime_error("cannot open /proc/self/status for warm-up RSS");
    char line[256];
    unsigned long long anon_kib = 0;
    unsigned long long file_kib = 0;
    unsigned long long shmem_kib = 0;
    unsigned matches = 0;
    while (matches < 3U && std::fgets(line, sizeof(line), status.get())) {
        if (std::sscanf(line, "RssAnon: %llu kB", &anon_kib) == 1 ||
            std::sscanf(line, "RssFile: %llu kB", &file_kib) == 1 ||
            std::sscanf(line, "RssShmem: %llu kB", &shmem_kib) == 1) {
            ++matches;
        }
    }
    if (matches != 3U) throw std::runtime_error("missing RSS fields in /proc/self/status");
    std::cerr << "warmup_memory run=" << run << " phase=" << phase
              << " rss_anon_bytes=" << anon_kib * 1024U
              << " rss_file_bytes=" << file_kib * 1024U
              << " rss_shmem_bytes=" << shmem_kib * 1024U << '\n';
#endif
}

// ---------------------------------------------------------------------------
// Current (not peak) resident set size.
// ---------------------------------------------------------------------------

std::uint64_t CurrentRssBytes() {
#if defined(__APPLE__)
    mach_task_basic_info info{};
    mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
    if (task_info(
            mach_task_self(),
            MACH_TASK_BASIC_INFO,
            reinterpret_cast<task_info_t>(&info),
            &count) != KERN_SUCCESS) {
        return 0;
    }
    return static_cast<std::uint64_t>(info.resident_size);
#elif defined(__linux__)
    std::FILE* file = std::fopen("/proc/self/statm", "r");
    if (file == nullptr) {
        return 0;
    }
    unsigned long long total_pages = 0;
    unsigned long long resident_pages = 0;
    const int scanned = std::fscanf(file, "%llu %llu", &total_pages, &resident_pages);
    std::fclose(file);
    if (scanned != 2) {
        return 0;
    }
    const long page_size = ::sysconf(_SC_PAGESIZE);
    if (page_size <= 0) {
        return 0;
    }
    return static_cast<std::uint64_t>(resident_pages) * static_cast<std::uint64_t>(page_size);
#elif defined(_WIN32)
    PROCESS_MEMORY_COUNTERS mem{};
    mem.cb = sizeof(mem);
    if (GetProcessMemoryInfo(GetCurrentProcess(), &mem, sizeof(mem)) == 0) {
        return 0;
    }
    return static_cast<std::uint64_t>(mem.WorkingSetSize);
#else
    return 0;
#endif
}

// ---------------------------------------------------------------------------
// Host facts that the numbers are only reproducible together with: the
// filesystem backing the data directory, and whether a full barrier sync
// (`F_FULLFSYNC` on macOS) is actually honored there.
//
// src/durability_io.cpp falls back to plain fsync when F_FULLFSYNC reports
// EINVAL/ENOTSUP/ENOTTY, and a run that silently took the fallback is not
// comparable with one that did not.
// ---------------------------------------------------------------------------

std::string FilesystemName(const std::filesystem::path& dir) {
#if defined(__APPLE__) || defined(BSD)
    struct statfs info {};
    if (::statfs(dir.string().c_str(), &info) != 0) {
        return "unknown";
    }
    return std::string(info.f_fstypename);
#elif defined(__linux__)
    struct statfs info {};
    if (::statfs(dir.string().c_str(), &info) != 0) {
        return "unknown";
    }
    switch (static_cast<unsigned long>(info.f_type)) {
        case 0xEF53UL: return "ext2/3/4";
        case 0x58465342UL: return "xfs";
        case 0x9123683EUL: return "btrfs";
        case 0x01021994UL: return "tmpfs";
        case 0x2FC12FC1UL: return "zfs";
        case 0x65735546UL: return "fuse";
        default: {
            char buffer[32];
            std::snprintf(
                buffer,
                sizeof(buffer),
                "0x%lx",
                static_cast<unsigned long>(info.f_type));
            return std::string(buffer);
        }
    }
#else
    (void)dir;
    return "unknown";
#endif
}

struct SyncProbe {
    // "fullfsync", "fullfsync-fallback-fsync", "fdatasync", "unknown".
    std::string kind = "unknown";
    double median_us = 0.0;
};

// Times the same durable-sync primitive the write path uses, on the same
// filesystem, so that `s_per_eviction` can be compared against the number of
// syncs one eviction performs.
SyncProbe ProbeDurableSync(const std::filesystem::path& dir) {
    SyncProbe probe;
#if defined(_WIN32)
    (void)dir;
    return probe;
#else
    std::error_code ec;
    const std::filesystem::path probe_path = dir / "chunkdb-sync-probe.tmp";

    const int fd = ::open(probe_path.string().c_str(), O_CREAT | O_EXCL | O_WRONLY, 0644);
    if (fd < 0) {
        return probe;
    }

    std::vector<double> samples;
    samples.reserve(9);
    bool fell_back = false;
    for (int i = 0; i < 9; ++i) {
        const char byte = static_cast<char>('a' + i);
        if (::write(fd, &byte, 1) != 1) {
            break;
        }
        const auto started = Clock::now();
#if defined(__APPLE__)
        if (::fcntl(fd, F_FULLFSYNC, 0) != 0) {
            fell_back = true;
            if (::fsync(fd) != 0) {
                break;
            }
        }
#else
        if (::fdatasync(fd) != 0) {
            break;
        }
#endif
        samples.push_back(
            std::chrono::duration<double, std::micro>(Clock::now() - started).count());
    }
    ::close(fd);
    std::filesystem::remove(probe_path, ec);

    if (samples.empty()) {
        return probe;
    }
    std::sort(samples.begin(), samples.end());
    probe.median_us = chunkdb::bench::PercentileFromSorted(samples, 50.0);
#if defined(__APPLE__)
    probe.kind = fell_back ? "fullfsync-fallback-fsync" : "fullfsync";
#else
    (void)fell_back;
    probe.kind = "fdatasync";
#endif
    return probe;
#endif
}

// ---------------------------------------------------------------------------
// Arguments.
// ---------------------------------------------------------------------------

enum class Scenario { kSparseWrites, kChunkScan, kScanPages, kEvictLoad, kFlush };

// Leave room to add warm and measured counts and to convert chunk indices
// to signed block coordinates.
constexpr auto kMaxChunkCount = static_cast<std::size_t>(std::min<std::uint64_t>(
    std::numeric_limits<std::size_t>::max() / 2, std::numeric_limits<std::int64_t>::max() / 32));
constexpr unsigned kMaxSystemStatsWriters = 1024U;

struct Args {
    Scenario scenario = Scenario::kSparseWrites;
    std::string scenario_name = "sparse-writes";
    std::size_t scan_limit = 1024;
    std::size_t changed_every = 64;
    bool changed_clustered = false;
    std::int64_t grid_width = 1024;
    std::size_t chunks = 5000;
    std::size_t cache = 16384;
    unsigned threads = 1;
    std::size_t repeats = 5;
    std::filesystem::path data_dir;
    chunkdb::DurabilityMode durability = chunkdb::DurabilityMode::kRelaxed;
    std::string durability_name = "relaxed";
    bool csv = false;
    bool close_store = false;
    bool keep_data = false;
    bool system_stats = false;
    bool heap_accounting = false;
    std::string heap_profile_prefix{};
    bool warmup_memory_details = false;
    bool trim_warmup = false;
    std::optional<std::size_t> max_open_wal_streams = std::nullopt;
    chunkdb::LogLevel log_level = chunkdb::LogLevel::kWarn;
};

constexpr char kUsage[] =
    "Usage: chunkdb_large_world_bench [options]\n"
    "  --scenario S     sparse-writes | chunkscan | scan-pages | evict-load | flush\n"
    "                   (default sparse-writes)\n"
    "  --chunks N       sparse-writes: fresh chunks written inside the measured window\n"
    "                   chunkscan, scan-pages: chunks the scanned world holds\n"
    "                   (default 5000)\n"
    "                   evict-load: chunks the world holds, rounded up to whole\n"
    "                   large chunks; half are evicted, half are loaded\n"
    "                   flush: dirty chunks the barrier and the close sync; keep\n"
    "                   --cache at least N so they stay resident\n"
    "  --scan-limit N   chunkscan, scan-pages: page size, 1..1024 (default 1024)\n"
    "  --changed-every N scan-pages: rewrite about one chunk in N before the\n"
    "                   SINCE pass (default 64)\n"
    "  --changed-layout L scan-pages: spread (hashed over the world) or clustered\n"
    "                   (the lowest cx columns, in scan order) (default spread)\n"
    "  --grid-width N   chunks per world row; use a value <= large_chunk_width_chunks\n"
    "                   (8) to measure a world that is one large-chunk column wide\n"
    "                   (default 1024)\n"
    "  --cache N        max_loaded_chunks; also the size of the unmeasured warm-up (default 16384)\n"
    "  --threads N      concurrent writers in the measured window (default 1)\n"
    "                   evict-load: concurrent loaders of sibling chunks\n"
    "  --repeats N      independent repeats, each on a fresh store (default 5)\n"
    "  --data-dir PATH  parent of a new benchmark workspace; use device-backed\n"
    "                   storage (default: temp dir)\n"
    "  --durability M   relaxed | fsync-wal | fsync-checkpoint (default relaxed)\n"
    "  --output MODE    human | csv (default human)\n"
    "  --close-store    report the store close time for sparse-writes\n"
    "  --system-stats   report warm-up and measured sparse-writes counters on stderr\n"
    "  --max-open-wal-streams N  override the stream cap for sparse-writes\n"
    "  --heap-accounting  emit sparse warm-up and checkpoint heap samples as JSON\n"
    "                     (chunkdb_large_world_heap_bench only)\n"
    "                     incompatible with --chunks, --threads and --trim-warmup\n"
    "  --profile-warmup dump baseline and warm heap profiles for sparse-writes\n"
    "                   (Linux with gperftools libtcmalloc and HEAPPROFILE)\n"
    "  --warmup-memory-details  report anonymous, file and shared RSS at warm-up boundaries (Linux)\n"
    "  --trim-warmup    also report RSS after releasing free heap pages (Linux with stock glibc)\n"
    "  --log-level M    info | warn | error (default warn; CSV logs go to stderr)\n"
    "  --keep-data      do not delete the data directories afterwards\n";

Args ParseArgs(int argc, char** argv) {
    Args args;
    bool profile_warmup = false;
    bool output_set = false;
    std::string_view heap_incompatible_option;

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        auto require_value = [&](const char* name) {
            if (i + 1 >= argc) {
                throw std::invalid_argument(std::string("missing value for ") + name);
            }
            ++i;
            return std::string(argv[i]);
        };
        if (arg == "--scenario") {
            const auto value = require_value("--scenario");
            if (value == "sparse-writes") {
                args.scenario = Scenario::kSparseWrites;
            } else if (value == "chunkscan") {
                args.scenario = Scenario::kChunkScan;
            } else if (value == "scan-pages") {
                args.scenario = Scenario::kScanPages;
            } else if (value == "evict-load") {
                args.scenario = Scenario::kEvictLoad;
            } else if (value == "flush") {
                args.scenario = Scenario::kFlush;
            } else {
                throw std::invalid_argument("invalid --scenario value: " + value);
            }
            args.scenario_name = value;
        } else if (arg == "--scan-limit") {
            args.scan_limit = chunkdb::bench::ParseSize<std::size_t>(
                require_value("--scan-limit"), "--scan-limit", 1, 1024);
        } else if (arg == "--changed-every") {
            args.changed_every = chunkdb::bench::ParseSize(require_value("--changed-every"), "--changed-every");
        } else if (arg == "--changed-layout") {
            const auto value = require_value("--changed-layout");
            if (value != "spread" && value != "clustered") {
                throw std::invalid_argument("invalid --changed-layout value: " + value);
            }
            args.changed_clustered = value == "clustered";
        } else if (arg == "--grid-width") {
            args.grid_width =
                static_cast<std::int64_t>(chunkdb::bench::ParseSize<std::uint64_t>(
                    require_value("--grid-width"), "--grid-width", 1, std::numeric_limits<std::int64_t>::max() / 16));
        } else if (arg == "--chunks") {
            args.chunks = chunkdb::bench::ParseSize<std::size_t>(require_value("--chunks"), "--chunks", 1, kMaxChunkCount);
            heap_incompatible_option = arg;
        } else if (arg == "--cache") {
            args.cache = chunkdb::bench::ParseSize<std::size_t>(require_value("--cache"), "--cache", 1, kMaxChunkCount);
        } else if (arg == "--threads") {
            args.threads = chunkdb::bench::ParseSize<unsigned>(
                require_value("--threads"), "--threads", 1U, std::numeric_limits<unsigned>::max() - 1U);
            heap_incompatible_option = arg;
        } else if (arg == "--repeats") {
            args.repeats = chunkdb::bench::ParseSize<std::size_t>(
                require_value("--repeats"), "--repeats", 1, std::numeric_limits<std::size_t>::max() - 1);
        } else if (arg == "--data-dir") {
            args.data_dir = require_value("--data-dir");
            if (args.data_dir.empty()) throw std::invalid_argument("--data-dir must not be empty");
        } else if (arg == "--durability") {
            const auto value = require_value("--durability");
            if (value == "relaxed") {
                args.durability = chunkdb::DurabilityMode::kRelaxed;
            } else if (value == "fsync-wal") {
                args.durability = chunkdb::DurabilityMode::kFsyncWal;
            } else if (value == "fsync-checkpoint") {
                args.durability = chunkdb::DurabilityMode::kFsyncCheckpoint;
            } else {
                throw std::invalid_argument("invalid --durability value: " + value);
            }
            args.durability_name = value;
        } else if (arg == "--output") {
            const auto value = require_value("--output");
            output_set = true;
            if (value == "csv") {
                args.csv = true;
            } else if (value == "human") {
                args.csv = false;
            } else {
                throw std::invalid_argument("invalid --output value: " + value);
            }
        } else if (arg == "--log-level") {
            args.log_level = chunkdb::ParseLogLevel(require_value("--log-level"));
        } else if (arg == "--close-store") {
            args.close_store = true;
        } else if (arg == "--keep-data") {
            args.keep_data = true;
        } else if (arg == "--system-stats") {
            args.system_stats = true;
        } else if (arg == "--max-open-wal-streams") {
            args.max_open_wal_streams = chunkdb::bench::ParseSize(
                require_value("--max-open-wal-streams"), "--max-open-wal-streams");
        } else if (arg == "--heap-accounting") {
            args.heap_accounting = true;
        } else if (arg == "--profile-warmup") {
            profile_warmup = true;
        } else if (arg == "--warmup-memory-details") {
            args.warmup_memory_details = true;
        } else if (arg == "--trim-warmup") {
            args.warmup_memory_details = true;
            args.trim_warmup = true;
            heap_incompatible_option = arg;
        } else if (arg == "--help" || arg == "-h") {
            std::cout << kUsage;
            std::exit(0);
        } else {
            throw std::invalid_argument("unknown argument: " + std::string(arg));
        }
    }

#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
    if (!args.heap_accounting) {
        throw std::invalid_argument("chunkdb_large_world_heap_bench requires --heap-accounting");
    }
#else
    if (args.heap_accounting) {
        throw std::invalid_argument("--heap-accounting requires chunkdb_large_world_heap_bench");
    }
#endif
    if (args.heap_accounting) {
        if (args.scenario != Scenario::kSparseWrites) {
            throw std::invalid_argument("--heap-accounting requires the sparse-writes scenario");
        }
        if (!heap_incompatible_option.empty()) {
            throw std::invalid_argument("--heap-accounting cannot be combined with " +
                std::string(heap_incompatible_option));
        }
        if (output_set || args.system_stats || args.close_store || profile_warmup || args.warmup_memory_details) {
            throw std::invalid_argument("--heap-accounting supplies its own JSON output and warm-up diagnostics");
        }
    }

    if (args.system_stats) {
        if (args.scenario != Scenario::kSparseWrites) {
            throw std::invalid_argument("--system-stats requires the sparse-writes scenario");
        }
        if (args.threads > kMaxSystemStatsWriters) {
            throw std::invalid_argument("--system-stats supports at most " +
                std::to_string(kMaxSystemStatsWriters) + " writers");
        }
    }
    if (args.scenario != Scenario::kSparseWrites &&
        (args.max_open_wal_streams || profile_warmup || args.warmup_memory_details)) {
        throw std::invalid_argument("WAL stream cap and warm-up diagnostics require --scenario sparse-writes");
    }
    if (profile_warmup) args.heap_profile_prefix = WarmupHeapProfilePrefix();
    if (args.trim_warmup) {
#if defined(__linux__) && defined(__GLIBC__)
        if (IsHeapProfilerRunning != nullptr) {
            throw std::invalid_argument("--trim-warmup requires the stock glibc allocator");
        }
#else
        throw std::invalid_argument("--trim-warmup requires Linux with glibc");
#endif
    }
#if !defined(__linux__)
    if (args.warmup_memory_details) throw std::invalid_argument("--warmup-memory-details requires Linux");
#endif
    return args;
}

// ---------------------------------------------------------------------------
// Pinned store configuration. Keep in sync with the profile recorded in
// bench/artifacts/manual-runs/*-metadata.txt; changing any of these values
// invalidates comparisons with the committed artifacts.
// ---------------------------------------------------------------------------

chunkdb::StoreConfig BuildStoreConfig(
    const std::filesystem::path& data_dir,
    std::size_t cache,
    chunkdb::DurabilityMode durability) {
    return chunkdb::StoreConfig{
        .geometry = {
            .large_chunk_width_chunks = 8,
            .large_chunk_height_chunks = 8,
            .chunk_width_blocks = 16,
            .chunk_height_blocks = 16,
            .block_bits = 16,
        },
        .data_dir = data_dir,
        .durability_mode = durability,
        .checkpoint_update_interval = 256,
        .checkpoint_wal_bytes = 1024 * 1024,
        .wal_group_commit_updates = 8,
        .max_loaded_chunks = cache,
        .allow_multiple_processes = false,
        .background_maintenance = false,
    };
}

// Row-major chunk grid, matching the historical harnesses so the numbers stay
// comparable with the 2026-09-03 measurements.
constexpr std::int64_t kGridWidth = 1024;

std::pair<std::int64_t, std::int64_t> ChunkOf(std::size_t index, std::int64_t width = kGridWidth) {
    const auto linear = static_cast<std::int64_t>(index);
    return {linear % width, linear / width};
}

void WarmSparseChunks(chunkdb::ChunkStore& store, std::size_t count, const std::string& bits) {
    for (std::size_t i = 0; i < count; ++i) {
        const auto [cx, cy] = ChunkOf(i);
        store.SetBlockBits(cx * 16, cy * 16, bits);
    }
}

struct RepeatResult {
    std::size_t run = 0;
    double seconds = 0.0;
    double ops_per_sec = 0.0;
    std::uint64_t evictions = 0;
    std::uint64_t eviction_forced_wal_flushes = 0;
    std::uint64_t wal_batch_flushes = 0;
    std::uint64_t checkpoints = 0;
    double s_per_eviction = 0.0;
    std::size_t loaded_chunks = 0;
    std::uint64_t rss_baseline_bytes = 0;
    std::uint64_t rss_current_bytes = 0;
    double rss_bytes_per_resident_chunk = 0.0;
    std::uint64_t rss_after_warmup_bytes = 0;
    std::size_t loaded_after_warmup = 0;
    double rss_bytes_per_warm_chunk = 0.0;
    double warmup_seconds = 0.0;
    double close_seconds = 0.0;
    std::uint64_t cache_charge_before_bytes = 0U;
    std::uint64_t cache_charge_after_bytes = 0U;
    std::uint64_t wal_streams_after_warmup = 0U;
};

using WriterTiming = std::optional<chunkdb::server_bench::WriterThreadTiming>;

template <typename Work>
WriterTiming MeasureWriter(Work work) {
    using chunkdb::server_bench::ReadCurrentThreadTiming;
    const auto before = ReadCurrentThreadTiming();
    work();
    if (!before) return std::nullopt;
    const auto after = ReadCurrentThreadTiming();
    if (!after) return std::nullopt;
    return chunkdb::server_bench::WriterTimingBetween(*before, *after);
}

void ReportSparseStats(std::size_t run, std::string_view phase, chunkdb::server_bench::SystemWindow& window,
    std::span<const WriterTiming> writers, const chunkdb::StoreRuntimeStats& before,
    const chunkdb::StoreRuntimeStats& after) {
    const auto stats = window.Finish();
    std::ostringstream out;
    out << "sparse_system run=" << run << " phase=" << phase;
    for (const auto& [name, value] : stats) out << ' ' << name << '=' << value;
    out << " eviction_probes=" << after.eviction_probes - before.eviction_probes
        << " eviction_recency_skips=" << after.eviction_recency_skips - before.eviction_recency_skips
        << " eviction_snapshot_builds=" << after.eviction_snapshot_builds - before.eviction_snapshot_builds
        << " eviction_no_progress_cycles=" << after.eviction_no_progress_cycles - before.eviction_no_progress_cycles;

    struct CounterTotal {
        double seconds = 0.0;
        bool complete = true;

        void Add(const std::optional<double>& sample) {
            seconds += sample.value_or(0.0);
            complete = complete && sample.has_value();
        }
    };
    std::size_t sampled = 0;
    double cpu_s = 0.0;
    double sampling_skew_ms = 0.0;
    CounterTotal runqueue, off_cpu, blkio;
    for (const auto& writer : writers) {
        if (!writer) continue;
        ++sampled;
        cpu_s += writer->cpu_s;
        sampling_skew_ms = std::max(sampling_skew_ms, writer->sampling_skew_ms);
        runqueue.Add(writer->runqueue_s);
        off_cpu.Add(writer->off_cpu_s);
        blkio.Add(writer->blkio_s);
    }
    out << " writers_measured=" << sampled;
    if (sampled != 0U) {
        out << std::fixed << std::setprecision(6)
            << " writer_cpu_s=" << cpu_s << " writer_sampling_skew_ms=" << sampling_skew_ms;
        if (runqueue.complete) out << " writer_runqueue_s=" << runqueue.seconds;
        if (off_cpu.complete) out << " writer_off_cpu_s=" << off_cpu.seconds;
        if (blkio.complete) out << " writer_blkio_s=" << blkio.seconds;
    }
    std::cerr << out.str() << '\n';
}

RepeatResult RunRepeat(const Args& args, std::size_t run_index) {
    const chunkdb::bench::OwnedDataDir run_dir(
        args.data_dir / ("run-" + std::to_string(run_index) + "-t" + std::to_string(args.threads)), args.keep_data);
    const auto& dir = run_dir.path();

    RepeatResult result;
    result.run = run_index;
    const bool profile_warmup = !args.heap_profile_prefix.empty();
    std::string baseline_profile;
    std::string warm_profile;
    if (profile_warmup) {
        baseline_profile = chunkdb::bench::WarmupHeapProfilePath(args.heap_profile_prefix, run_index, "baseline");
        warm_profile = chunkdb::bench::WarmupHeapProfilePath(args.heap_profile_prefix, run_index, "warm");
    }
    result.rss_baseline_bytes = CurrentRssBytes();
    if (args.warmup_memory_details) ReportWarmupRss(run_index, "baseline");
    if (profile_warmup) SaveWarmupHeapProfile(baseline_profile);

    auto config = BuildStoreConfig(dir, args.cache, args.durability);
    if (args.max_open_wal_streams) config.max_open_wal_streams = *args.max_open_wal_streams;
    auto store = std::make_unique<chunkdb::ChunkStore>(std::move(config));

    const std::string bits = "1111000011110000";
    std::optional<chunkdb::server_bench::SystemWindow> system_window;
    const auto engine_stats = [&] { return store->RuntimeStats(); };

    // ---- warm-up: fill the cache to exactly `cache` resident chunks -------
    // Not measured. These writes hit no eviction, so including them is what
    // dilutes an averaged sparse throughput number.
    const auto warm = [&] { WarmSparseChunks(*store, args.cache, bits); };
    chunkdb::StoreRuntimeStats warmup_before;
    if (args.system_stats) {
        warmup_before = store->RuntimeStats();
        system_window.emplace(engine_stats);
    }
    WriterTiming warmup_timing;
    const auto warmup_started = Clock::now();
    if (system_window) warmup_timing = MeasureWriter(warm);
    else warm();
    result.warmup_seconds = Secs(warmup_started, Clock::now());
    if (system_window) {
        // Finish writer sampling before the optional heap dump or trim.
        ReportSparseStats(run_index, "warmup", *system_window, std::span(&warmup_timing, 1),
            warmup_before, store->RuntimeStats());
        system_window.reset();
    }

    // Cache is now exactly full and no chunk has been evicted yet: this is the
    // cleanest point to price a resident chunk, before eviction churn adds
    // freed-but-still-mapped heap to the resident set.
    result.loaded_after_warmup = store->ApproxLoadedChunkCount();
    result.rss_after_warmup_bytes = CurrentRssBytes();
    if (args.warmup_memory_details) ReportWarmupRss(run_index, "warm");
    if (profile_warmup) SaveWarmupHeapProfile(warm_profile);
#if defined(__linux__) && defined(__GLIBC__)
    if (args.trim_warmup) {
        const int released = ::malloc_trim(0);
        ReportWarmupRss(run_index, "post-trim");
        std::cerr << "warmup_trim run=" << run_index << " released=" << released << '\n';
    }
#endif
    if (result.loaded_after_warmup != 0 &&
        result.rss_after_warmup_bytes > result.rss_baseline_bytes) {
        result.rss_bytes_per_warm_chunk =
            static_cast<double>(result.rss_after_warmup_bytes - result.rss_baseline_bytes) /
            static_cast<double>(result.loaded_after_warmup);
    }

    // ---- measured window: fresh chunks trigger batched inline eviction ---
    const chunkdb::StoreRuntimeStats before = store->RuntimeStats();
    result.wal_streams_after_warmup = before.open_wal_streams;
    result.cache_charge_before_bytes = store->LoadedChunkBytes();
    std::atomic<std::size_t> next_index{args.cache};
    const std::size_t end_index = args.cache + args.chunks;
    std::vector<WriterTiming> write_timings;
    if (args.system_stats) {
        write_timings.resize(args.threads);
        system_window.emplace(engine_stats);
    }

    const auto started = Clock::now();
    {
        chunkdb::bench::WorkerPool pool(args.threads);
        for (unsigned t = 0; t < args.threads; ++t) {
            pool.Start([&, t](std::stop_token stop) {
                const auto write = [&] {
                    while (!stop.stop_requested()) {
                        const std::size_t i = next_index.fetch_add(1, std::memory_order_relaxed);
                        if (i >= end_index) {
                            return;
                        }
                        const auto [cx, cy] = ChunkOf(i);
                        store->SetBlockBits(cx * 16, cy * 16, bits);
                    }
                };
                if (args.system_stats) write_timings[t] = MeasureWriter(write);
                else write();
            });
        }
        pool.Wait();
    }
    result.seconds = Secs(started, Clock::now());
    result.cache_charge_after_bytes = store->LoadedChunkBytes();

    const chunkdb::StoreRuntimeStats after = store->RuntimeStats();
    if (system_window) {
        ReportSparseStats(run_index, "write", *system_window, write_timings, before, after);
        system_window.reset();
    }
    result.evictions = after.evictions - before.evictions;
    result.eviction_forced_wal_flushes =
        after.eviction_forced_wal_flushes - before.eviction_forced_wal_flushes;
    result.wal_batch_flushes = after.wal_batch_flushes - before.wal_batch_flushes;
    result.checkpoints = after.checkpoints - before.checkpoints;
    result.ops_per_sec =
        result.seconds == 0.0 ? 0.0 : static_cast<double>(args.chunks) / result.seconds;
    result.s_per_eviction =
        result.evictions == 0 ? 0.0 : result.seconds / static_cast<double>(result.evictions);

    result.loaded_chunks = store->ApproxLoadedChunkCount();
    result.rss_current_bytes = CurrentRssBytes();
    if (result.loaded_chunks != 0 && result.rss_current_bytes > result.rss_baseline_bytes) {
        result.rss_bytes_per_resident_chunk =
            static_cast<double>(result.rss_current_bytes - result.rss_baseline_bytes) /
            static_cast<double>(result.loaded_chunks);
    }

    if (args.close_store) {
        const auto close_started = Clock::now();
        store.reset();
        result.close_seconds = Secs(close_started, Clock::now());
    }

    return result;
}

#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
struct HeapSample {
    chunkdb::bench::HeapSnapshot heap{};
    std::size_t loaded_chunks = 0;
    std::uint64_t open_wal_streams = 0;
    std::uint64_t checkpoints = 0;
};

HeapSample SampleHeap(const chunkdb::ChunkStore& store) {
    const auto stats = store.RuntimeStats();
    return {
        .heap = chunkdb::bench::ReadHeapSnapshot(),
        .loaded_chunks = store.ApproxLoadedChunkCount(),
        .open_wal_streams = stats.open_wal_streams,
        .checkpoints = stats.checkpoints,
    };
}

void PrintHeapBytesPerChunk(std::uint64_t bytes, std::uint64_t baseline_bytes, std::size_t chunks) {
    if (chunks == 0) {
        std::cout << "null";
    } else {
        const double growth = bytes >= baseline_bytes ? static_cast<double>(bytes - baseline_bytes)
                                                      : -static_cast<double>(baseline_bytes - bytes);
        std::cout << growth / static_cast<double>(chunks);
    }
}

void PrintHeapSample(const HeapSample& sample, const HeapSample& baseline) {
    const auto& total = sample.heap.total;
    std::cout << "{\"loaded_chunks\":" << sample.loaded_chunks
              << ",\"open_wal_streams\":" << sample.open_wal_streams
              << ",\"checkpoints\":" << sample.checkpoints
              << ",\"live_heap_bytes\":" << total.live_bytes
              << ",\"live_allocations\":" << total.live_allocations
              << ",\"total_allocations\":" << total.total_allocations
              << ",\"live_heap_bytes_per_chunk\":";
    PrintHeapBytesPerChunk(total.live_bytes, baseline.heap.total.live_bytes, sample.loaded_chunks);
    std::cout << ",\"by_tag\":{";
    for (std::size_t i = 0; i < chunkdb::bench::kHeapTagNames.size(); ++i) {
        if (i != 0) std::cout << ',';
        const auto& counters = sample.heap.by_tag[i];
        std::cout << '"' << chunkdb::bench::kHeapTagNames[i] << "\":{\"live_heap_bytes\":" << counters.live_bytes
                  << ",\"live_allocations\":" << counters.live_allocations
                  << ",\"total_allocations\":" << counters.total_allocations
                  << ",\"live_heap_bytes_per_chunk\":";
        PrintHeapBytesPerChunk(counters.live_bytes, baseline.heap.by_tag[i].live_bytes, sample.loaded_chunks);
        std::cout << '}';
    }
    std::cout << "}}";
}

void RunHeapRepeat(const Args& args, std::size_t run) {
    const chunkdb::bench::OwnedDataDir run_dir(args.data_dir / ("heap-" + std::to_string(run)), args.keep_data);
    auto config = BuildStoreConfig(run_dir.path(), args.cache, args.durability);
    if (args.max_open_wal_streams) config.max_open_wal_streams = *args.max_open_wal_streams;
    chunkdb::ChunkStore store(std::move(config));
    const std::string bits = "1111000011110000";

    const HeapSample baseline = SampleHeap(store);
    WarmSparseChunks(store, args.cache, bits);
    const HeapSample loaded = SampleHeap(store);
    if (baseline.loaded_chunks != 0 || loaded.loaded_chunks != args.cache ||
        loaded.checkpoints != baseline.checkpoints) {
        throw std::runtime_error("heap warm-up did not fill the cache without checkpointing");
    }

    // Use the normal checkpoint path without a second write to each chunk.
    for (std::size_t i = 0; i < args.cache; ++i) {
        const auto [cx, cy] = ChunkOf(i);
        store.CheckpointForTests(cx, cy);
    }
    const HeapSample checkpointed = SampleHeap(store);
    if (checkpointed.loaded_chunks != args.cache || checkpointed.checkpoints - loaded.checkpoints != args.cache) {
        throw std::runtime_error("heap checkpoint pass did not checkpoint every loaded chunk");
    }

    std::cout << std::setprecision(std::numeric_limits<double>::max_digits10)
              << "{\"run\":" << run << ",\"durability\":\"" << args.durability_name << "\",\"baseline\":";
    PrintHeapSample(baseline, baseline);
    std::cout << ",\"after_load\":";
    PrintHeapSample(loaded, baseline);
    std::cout << ",\"after_checkpoint\":";
    PrintHeapSample(checkpointed, baseline);
    std::cout << "}\n";
}
#endif


// ---------------------------------------------------------------------------
// Scenario 2: full CHUNKSCAN enumeration, cold cache vs warm cache.
// ---------------------------------------------------------------------------

struct ScanWalk {
    double seconds = 0.0;
    std::size_t pages = 0;
    std::size_t coords = 0;
};

// Walks every page of the world with the cursor contract, exactly as a client
// paging through CHUNKSCAN would.
ScanWalk FullScan(chunkdb::ChunkStore& store, std::size_t limit) {
    ScanWalk walk;
    bool has_cursor = false;
    chunkdb::ChunkCoord cursor{};
    const auto started = Clock::now();
    for (;;) {
        const auto page = store.ScanPopulatedChunks(has_cursor, cursor, limit);
        ++walk.pages;
        walk.coords += page.coords.size();
        if (!page.has_more) {
            break;
        }
        has_cursor = true;
        cursor = page.coords.back();
    }
    walk.seconds = Secs(started, Clock::now());
    return walk;
}

struct ScanRepeatResult {
    std::size_t run = 0;
    double populate_seconds = 0.0;
    ScanWalk cold;
    ScanWalk warm;
    std::size_t resident_chunks = 0;
    double warm_over_cold = 0.0;
};

// Builds the world and puts all of it on disk, so a measurement after
// reopening really starts from an empty cache. Populating is setup, not a
// measured quantity: it runs on `--threads` writers and writes
// `wal_group_commit_updates` blocks per chunk so each chunk's WAL batch is
// flushed while the writers can still share one snapshot-generation
// bracket. Doing it single-threaded with one block per chunk pays a
// separate ~12 ms bracket per chunk at the closing barrier (issue #18) and
// makes a large world take hours to build.
double PopulateWorld(const Args& args, const chunkdb::StoreConfig& config) {
    const std::string bits = "1111000011110000";
    chunkdb::ChunkStore store(config);
    const auto populate_started = Clock::now();
    std::atomic<std::size_t> next_index{0};
    {
        const unsigned writers = args.threads == 0 ? 1U : args.threads;
        chunkdb::bench::WorkerPool pool(writers);
        for (unsigned t = 0; t < writers; ++t) {
            pool.Start([&](std::stop_token stop) {
                while (!stop.stop_requested()) {
                    const std::size_t i = next_index.fetch_add(1, std::memory_order_relaxed);
                    if (i >= args.chunks) {
                        return;
                    }
                    const auto [cx, cy] = ChunkOf(i, args.grid_width);
                    for (std::int64_t block = 0; block < 8; ++block) {
                        store.SetBlockBits(cx * 16 + block, cy * 16, bits);
                    }
                }
            });
        }
        pool.Wait();
    }
    store.WalBarrier();
    return Secs(populate_started, Clock::now());
}

ScanRepeatResult RunScanRepeat(const Args& args, std::size_t run_index) {
    const chunkdb::bench::OwnedDataDir run_dir(args.data_dir / ("scan-" + std::to_string(run_index)), args.keep_data);
    const auto& dir = run_dir.path();

    ScanRepeatResult result;
    result.run = run_index;

    const auto config = BuildStoreConfig(dir, args.cache, args.durability);

    result.populate_seconds = PopulateWorld(args, config);

    chunkdb::ChunkStore store(config);
    // CHUNKSCAN never inserts chunks into the cache, so this stays cold.
    result.cold = FullScan(store, args.scan_limit);

    // Warm the cache to its configured size, then repeat the identical walk.
    const std::size_t warm_chunks = std::min(args.chunks, args.cache);
    for (std::size_t i = 0; i < warm_chunks; ++i) {
        const auto [cx, cy] = ChunkOf(i, args.grid_width);
        (void)store.GetChunkVersion(cx, cy);
    }
    result.resident_chunks = store.ApproxLoadedChunkCount();
    result.warm = FullScan(store, args.scan_limit);

    result.warm_over_cold =
        result.cold.seconds == 0.0 ? 0.0 : result.warm.seconds / result.cold.seconds;

    return result;
}

// ---------------------------------------------------------------------------
// Scenario 3: cold loads of sibling chunks during eviction checkpoints.
// ---------------------------------------------------------------------------

// The first half of every large chunk's chunks are victims: their WAL is past
// the measured store's checkpoint threshold, so evicting one checkpoints it.
// The second half are siblings, written once, whose WAL stays under it.
constexpr std::size_t kChunksPerLargeChunk = 64;
constexpr std::size_t kVictimsPerLargeChunk = 32;
constexpr std::size_t kVictimWalFrames = 16;
constexpr std::size_t kEvictLoadCheckpointWalBytes = 4096;
// How long a loader waits before it looks at the cache count again.
constexpr auto kEvictLoadPause = std::chrono::microseconds(100);

std::pair<std::int64_t, std::int64_t> EvictLoadChunkOf(std::size_t large_index, std::size_t local) {
    return {
        static_cast<std::int64_t>(large_index * 8 + local % 8),
        static_cast<std::int64_t>(local / 8),
    };
}

// ---------------------------------------------------------------------------
// Scenario: the latency of each SCAN CHUNKS page (issue #26). A page's cost
// should follow the page, not the world: the per-page and per-entry figures
// stay flat from a small world to a large one.
// ---------------------------------------------------------------------------

struct PagePass {
    std::string name;
    std::size_t pages = 0;
    std::size_t entries = 0;
    double seconds = 0.0;
    double first_ms = 0.0;
    double p50_ms = 0.0;
    double p99_ms = 0.0;
    double max_ms = 0.0;
    double us_per_entry = 0.0;
};

// Walks every page with the cursor contract (`after`), timing each call.
template <class NextPage>
PagePass TimePages(std::string name, NextPage&& next_page) {
    PagePass pass;
    pass.name = std::move(name);
    std::vector<double> page_ms;
    bool has_cursor = false;
    chunkdb::ChunkCoord cursor{};
    for (;;) {
        const auto started = Clock::now();
        const chunkdb::ChunkIdentityScanPage page = next_page(has_cursor, cursor);
        page_ms.push_back(Secs(started, Clock::now()) * 1000.0);
        pass.entries += page.entries.size();
        if (!page.has_more) {
            break;
        }
        has_cursor = true;
        cursor = *page.after;
    }
    pass.pages = page_ms.size();
    pass.seconds = std::accumulate(page_ms.begin(), page_ms.end(), 0.0) / 1000.0;
    pass.first_ms = page_ms.front();
    std::sort(page_ms.begin(), page_ms.end());
    pass.p50_ms = chunkdb::bench::PercentileFromSorted(page_ms, 50.0);
    pass.p99_ms = chunkdb::bench::PercentileFromSorted(page_ms, 99.0);
    pass.max_ms = page_ms.back();
    pass.us_per_entry = pass.entries == 0 ? 0.0 : pass.seconds * 1e6 / static_cast<double>(pass.entries);
    return pass;
}

struct ScanPagesResult {
    std::size_t run = 0;
    double populate_seconds = 0.0;
    std::size_t changed = 0;
    std::vector<PagePass> passes;
};

// Passes, in order on one store reopened after populating:
//   current   the populated chunks, cold cache;
//   since     after rewriting about one chunk in --changed-every, spread over
//             the world or clustered in the lowest cx columns: only those
//             (SINCE the position before the rewrites);
//   with-data the populated chunks with their data;
//   snapshot  the populated chunks as of a READ ONLY snapshot taken before
//             the rewrites, so the rewritten chunks are read from history.
ScanPagesResult RunScanPagesRepeat(const Args& args, std::size_t run_index) {
    const chunkdb::bench::OwnedDataDir run_dir(args.data_dir / ("scan-pages-" + std::to_string(run_index)), args.keep_data);
    const auto& dir = run_dir.path();

    ScanPagesResult result;
    result.run = run_index;
    const auto config = BuildStoreConfig(dir, args.cache, args.durability);
    result.populate_seconds = PopulateWorld(args, config);

    chunkdb::ChunkStore store(config);
    const auto limit = args.scan_limit;
    result.passes.push_back(TimePages("current", [&](bool has_cursor, chunkdb::ChunkCoord cursor) {
        return store.ScanChunkIdentities(has_cursor, cursor, limit);
    }));

    const auto position = store.ScanChunkIdentities(false, {}, 1).position;
    if (!position) {
        throw std::runtime_error("scan returned no position");
    }
    const auto snapshot = store.BeginTxnSnapshot(std::chrono::hours(1));
    const std::string bits = "0000111100001111";
    const auto clustered_columns =
        std::max<std::int64_t>(1, args.grid_width / static_cast<std::int64_t>(args.changed_every));
    for (std::size_t i = 0; i < args.chunks; ++i) {
        const auto [cx, cy] = ChunkOf(i, args.grid_width);
        const bool changed = args.changed_clustered ? cx < clustered_columns
                                                    : chunkdb::detail::MixCoordinateWord(i) % args.changed_every == 0;
        if (!changed) {
            continue;
        }
        store.SetBlockBits(cx * 16 + 8, cy * 16, bits);
        ++result.changed;
    }
    result.passes.push_back(TimePages("since", [&](bool has_cursor, chunkdb::ChunkCoord cursor) {
        return store.ScanChunkIdentities(has_cursor, cursor, limit, *position);
    }));
    result.passes.push_back(TimePages("with-data", [&](bool has_cursor, chunkdb::ChunkCoord cursor) {
        return store.ScanChunkIdentities(has_cursor, cursor, limit, std::nullopt, true);
    }));
    result.passes.push_back(TimePages("snapshot", [&](bool has_cursor, chunkdb::ChunkCoord cursor) {
        return store.ScanChunkIdentitiesAt(*snapshot, has_cursor, cursor, limit);
    }));
    store.EndTxnSnapshot(*snapshot);

    return result;
}

struct EvictLoadResult {
    std::size_t run = 0;
    double populate_seconds = 0.0;
    double seconds = 0.0;
    std::size_t cold_loads = 0;
    // The share of cold loads that started and ended while the next eviction
    // checkpoint to finish was of a victim in the loaded chunk's large
    // chunk; a load that waits out those checkpoints ends past them.
    double overlap = 0.0;
    double p50_us = 0.0;
    double p90_us = 0.0;
    double p99_us = 0.0;
    double p999_us = 0.0;
    double max_us = 0.0;
    std::uint64_t evictions = 0;
    std::uint64_t checkpoints = 0;
    std::uint64_t cache_charge_before_bytes = 0U;
    std::uint64_t cache_charge_after_bytes = 0U;
};

EvictLoadResult RunEvictLoadRepeat(const Args& args, std::size_t run_index) {
    const chunkdb::bench::OwnedDataDir run_dir(args.data_dir / ("evict-load-" + std::to_string(run_index)), args.keep_data);
    const auto& dir = run_dir.path();

    EvictLoadResult result;
    result.run = run_index;

    const std::size_t large_chunks = (args.chunks + kChunksPerLargeChunk - 1) / kChunksPerLargeChunk;
    std::vector<std::pair<std::int64_t, std::int64_t>> victims;
    std::vector<std::vector<std::pair<std::int64_t, std::int64_t>>> siblings(large_chunks);
    for (std::size_t large = 0; large < large_chunks; ++large) {
        for (std::size_t local = 0; local < kChunksPerLargeChunk; ++local) {
            (local < kVictimsPerLargeChunk ? victims : siblings[large]).push_back(EvictLoadChunkOf(large, local));
        }
    }
    if (args.cache >= victims.size()) {
        throw std::invalid_argument(
            "evict-load needs --cache below the number of victim chunks (" +
            std::to_string(victims.size()) + ")");
    }

    // Setup, not measured: relaxed writes without checkpoints leave every
    // victim a WAL of kVictimWalFrames whole-chunk frames.
    {
        auto config = BuildStoreConfig(dir, large_chunks * kChunksPerLargeChunk, chunkdb::DurabilityMode::kRelaxed);
        config.checkpoint_update_interval = std::size_t{1} << 30U;
        config.checkpoint_wal_bytes = std::size_t{1} << 30U;
        chunkdb::ChunkStore store(config);
        const auto populate_started = Clock::now();
        std::vector<std::uint8_t> payload(store.geometry().ChunkPayloadBytes());
        for (const auto& [cx, cy] : victims) {
            for (std::size_t frame = 0; frame < kVictimWalFrames; ++frame) {
                std::fill(payload.begin(), payload.end(), static_cast<std::uint8_t>(frame + 1U));
                (void)store.SetChunkPayloadBytes(cx, cy, payload);
            }
        }
        for (const auto& large_siblings : siblings) {
            for (const auto& [cx, cy] : large_siblings) {
                store.SetBlockBits(cx * 16, cy * 16, "1111000011110000");
            }
        }
        store.WalBarrier();
        result.populate_seconds = Secs(populate_started, Clock::now());
    }

    auto config = BuildStoreConfig(dir, args.cache, args.durability);
    config.checkpoint_update_interval = std::size_t{1} << 30U;
    config.checkpoint_wal_bytes = kEvictLoadCheckpointWalBytes;
    config.background_maintenance = true;
    chunkdb::ChunkStore store(config);

    // Fill the cache with victims; they are the coldest and go first.
    std::size_t next_victim = 0;
    for (; next_victim < args.cache; ++next_victim) {
        (void)store.GetChunkVersion(victims[next_victim].first, victims[next_victim].second);
    }

    // The shared count drops only when an eviction pass ends. The victim
    // loader adds a chunk only when the count is at the cache size, which
    // starts the next pass. Sibling loads are measured only while the count
    // is above the cache size, that is while a pass evicts and checkpoints
    // victims, and stay below the bound past which a loading thread evicts
    // inline, so a measured load is only a load.
    const std::size_t hysteresis = std::max<std::size_t>(256, args.cache / 16);
    const std::size_t load_bound = args.cache + hysteresis / 2;
    const auto loaded = [&store] { return store.resources()->LoadedChunkCount(); };

    const chunkdb::StoreRuntimeStats before = store.RuntimeStats();
    result.cache_charge_before_bytes = store.LoadedChunkBytes();
    std::atomic<bool> evictor_done{false};
    // Victims are loaded in order and each one is checkpointed once, least
    // recently used first, so the k-th checkpoint of the window is of
    // victims[k]: a loader aims at the large chunk of the next one.
    std::vector<std::atomic<std::size_t>> next_sibling(large_chunks);
    std::atomic<std::size_t> overlapping{0};
    std::vector<std::vector<double>> samples(args.threads);
    const auto started = Clock::now();
    {
        chunkdb::bench::WorkerPool pool(args.threads + 1U);
        pool.Start([&](std::stop_token stop) {
            for (; next_victim < victims.size(); ++next_victim) {
                while (!stop.stop_requested() && loaded() > args.cache) {
                    std::this_thread::sleep_for(kEvictLoadPause);
                }
                if (stop.stop_requested()) return;
                (void)store.GetChunkVersion(victims[next_victim].first, victims[next_victim].second);
            }
            evictor_done.store(true, std::memory_order_release);
        });
        for (unsigned t = 0; t < args.threads; ++t) {
            pool.Start([&, t](std::stop_token stop) {
                while (!stop.stop_requested() && !evictor_done.load(std::memory_order_acquire)) {
                    std::this_thread::sleep_for(kEvictLoadPause);
                    const auto count = loaded();
                    if (count <= args.cache || count >= load_bound) {
                        continue;
                    }
                    const auto checkpoints = [&] { return store.RuntimeStats().checkpoints - before.checkpoints; };
                    const std::size_t large = checkpoints() / kVictimsPerLargeChunk;
                    if (large >= large_chunks) {
                        continue;
                    }
                    const auto& candidates = siblings[large];
                    const auto [cx, cy] =
                        candidates[next_sibling[large].fetch_add(1, std::memory_order_relaxed) % candidates.size()];
                    // Only cold loads are measured; a resident sibling is
                    // skipped until an eviction has removed it again.
                    if (store.IsChunkLoadedForTests(cx, cy)) {
                        continue;
                    }
                    const auto load_started = Clock::now();
                    (void)store.GetChunkVersion(cx, cy);
                    samples[t].push_back(
                        std::chrono::duration<double, std::micro>(Clock::now() - load_started).count());
                    if (checkpoints() / kVictimsPerLargeChunk == large) {
                        overlapping.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
        pool.Wait();
    }
    result.seconds = Secs(started, Clock::now());
    result.cache_charge_after_bytes = store.LoadedChunkBytes();

    const chunkdb::StoreRuntimeStats after = store.RuntimeStats();
    result.evictions = after.evictions - before.evictions;
    result.checkpoints = after.checkpoints - before.checkpoints;

    std::vector<double> all;
    for (const auto& thread_samples : samples) {
        all.insert(all.end(), thread_samples.begin(), thread_samples.end());
    }
    std::sort(all.begin(), all.end());
    result.cold_loads = all.size();
    result.overlap = all.empty() ? 0.0 : static_cast<double>(overlapping.load()) / static_cast<double>(all.size());
    result.p50_us = chunkdb::bench::PercentileFromSorted(all, 50.0);
    result.p90_us = chunkdb::bench::PercentileFromSorted(all, 90.0);
    result.p99_us = chunkdb::bench::PercentileFromSorted(all, 99.0);
    result.p999_us = chunkdb::bench::PercentileFromSorted(all, 99.9);
    result.max_us = all.empty() ? 0.0 : all.back();

    return result;
}

// ---------------------------------------------------------------------------
// Scenario 3: FLUSH WAL and clean close over N dirty chunks.
// ---------------------------------------------------------------------------

struct FlushRepeatResult {
    std::size_t run = 0;
    double write_seconds = 0.0;
    double flush_seconds = 0.0;
    double close_seconds = 0.0;
    std::size_t loaded_chunks = 0;
    std::size_t tracked_before_flush = 0;
    std::size_t swept_dirs_before_flush = 0;
    bool overflow_before_flush = false;
    std::uint64_t full_syncs = 0;
};

// Writes one block in each of `chunks` chunks on `threads` writers. With the
// pinned group commit of 8 updates, every chunk is left with a pending WAL
// batch, which is what a barrier or a close has to make durable.
void DirtyChunks(chunkdb::ChunkStore& store, const Args& args, const std::string& bits) {
    std::atomic<std::size_t> next_index{0};
    const unsigned writers = args.threads == 0 ? 1U : args.threads;
    chunkdb::bench::WorkerPool pool(writers);
    for (unsigned t = 0; t < writers; ++t) {
        pool.Start([&](std::stop_token stop) {
            while (!stop.stop_requested()) {
                const std::size_t i = next_index.fetch_add(1, std::memory_order_relaxed);
                if (i >= args.chunks) {
                    return;
                }
                const auto [cx, cy] = ChunkOf(i, args.grid_width);
                store.SetBlockBits(cx * 16, cy * 16, bits);
            }
        });
    }
    pool.Wait();
}

FlushRepeatResult RunFlushRepeat(const Args& args, std::size_t run_index) {
    const chunkdb::bench::OwnedDataDir run_dir(args.data_dir / ("flush-" + std::to_string(run_index)), args.keep_data);
    const auto& dir = run_dir.path();

    FlushRepeatResult result;
    result.run = run_index;

    auto store = std::make_unique<chunkdb::ChunkStore>(
        BuildStoreConfig(dir, args.cache, args.durability));
    const auto before = store->RuntimeStats();

    const auto write_started = Clock::now();
    DirtyChunks(*store, args, "1111000011110000");
    result.write_seconds = Secs(write_started, Clock::now());
    result.loaded_chunks = store->ApproxLoadedChunkCount();
    // Chunks evicted while writing already wrote their WAL without a sync.
    result.tracked_before_flush = store->UnsyncedTrackedCountForTests();
    result.swept_dirs_before_flush = store->UnsyncedSweptDirCountForTests();
    result.overflow_before_flush = store->UnsyncedOverflowFlagForTests();

    const auto flush_started = Clock::now();
    store->WalBarrier();
    result.flush_seconds = Secs(flush_started, Clock::now());

    // Dirty the same chunks again; the close makes them durable.
    DirtyChunks(*store, args, "0000111100001111");
    const auto after_flush = store->RuntimeStats();
    result.full_syncs = after_flush.wal_barrier_full_syncs - before.wal_barrier_full_syncs;
    const auto close_started = Clock::now();
    store.reset();
    result.close_seconds = Secs(close_started, Clock::now());

    return result;
}

double Mean(const std::vector<double>& values) {
    if (values.empty()) {
        return 0.0;
    }
    return std::accumulate(values.begin(), values.end(), 0.0) / static_cast<double>(values.size());
}

double StdDev(const std::vector<double>& values) {
    if (values.size() < 2) {
        return 0.0;
    }
    const double mean = Mean(values);
    double sum = 0.0;
    for (const double value : values) {
        sum += (value - mean) * (value - mean);
    }
    return std::sqrt(sum / static_cast<double>(values.size() - 1));
}

}  // namespace

int main(int argc, char** argv) {
    try {
#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING_TESTS
        if (argc == 2 && std::string_view(argv[1]) == "--check-heap-accounting") {
            chunkdb::bench::CheckHeapAccounting();
            return 0;
        }
#endif
        Args args = ParseArgs(argc, argv);
        chunkdb::SetLogLevel(args.log_level);
        if (args.csv || args.heap_accounting) {
            chunkdb::SetLogSink([](const std::string& line) { std::cerr << line << '\n'; });
        }

        const chunkdb::bench::OwnedDataDir workspace(
            chunkdb::bench::WorkspacePath(args.data_dir, "chunkdb-large-world-bench"), args.keep_data,
            chunkdb::bench::DataDirCleanup::kEmpty);
        args.data_dir = workspace.path();
        if (args.keep_data) std::cerr << "benchmark data kept in " << workspace.path() << '\n';

#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
        if (args.heap_accounting) {
            const chunkdb::bench::HeapAccountingScope accounting;
            for (std::size_t run = 1; run <= args.repeats; ++run) {
                RunHeapRepeat(args, run);
            }
            return 0;
        }
#endif

        const std::string fs_name = FilesystemName(args.data_dir);
        const SyncProbe sync_probe = ProbeDurableSync(args.data_dir);

        if (args.scenario == Scenario::kEvictLoad) {
            if (!args.csv) {
                std::cout << "profile scenario=evict-load"
                          << " geometry=8x8x16x16x16"
                          << " durability=" << args.durability_name
                          << " max_loaded_chunks=" << args.cache
                          << " world_chunks="
                          << (args.chunks + kChunksPerLargeChunk - 1) / kChunksPerLargeChunk *
                                 kChunksPerLargeChunk
                          << " victims_per_large_chunk=" << kVictimsPerLargeChunk
                          << " victim_wal_frames=" << kVictimWalFrames
                          << " checkpoint_wal_bytes=" << kEvictLoadCheckpointWalBytes
                          << " background_maintenance=on"
                          << " loader_threads=" << args.threads
                          << " repeats=" << args.repeats
                          << '\n'
                          << "host data_dir=" << args.data_dir
                          << " fs=" << fs_name
                          << " durable_sync=" << sync_probe.kind
                          << " durable_sync_median_us=" << std::fixed << std::setprecision(1)
                          << sync_probe.median_us
                          << '\n' << std::flush;
            } else {
                std::cout << "run,scenario,durability,cache,world_chunks,threads,populate_s,window_s,"
                             "cold_loads,overlap,p50_us,p90_us,p99_us,p999_us,max_us,evictions,checkpoints,"
                             "fs,durable_sync,durable_sync_median_us,cache_charge_before_bytes,cache_charge_after_bytes\n"
                          << std::flush;
            }

            std::vector<double> p99_values;
            std::vector<double> p999_values;
            double max_us = 0.0;
            for (std::size_t run = 1; run <= args.repeats; ++run) {
                const EvictLoadResult r = RunEvictLoadRepeat(args, run);
                p99_values.push_back(r.p99_us);
                p999_values.push_back(r.p999_us);
                max_us = std::max(max_us, r.max_us);
                if (args.csv) {
                    std::cout << r.run
                              << ',' << args.scenario_name
                              << ',' << args.durability_name
                              << ',' << args.cache
                              << ',' << args.chunks
                              << ',' << args.threads
                              << ',' << std::fixed << std::setprecision(3) << r.populate_seconds
                              << ',' << std::setprecision(3) << r.seconds
                              << ',' << r.cold_loads
                              << ',' << std::setprecision(3) << r.overlap
                              << ',' << std::setprecision(1) << r.p50_us
                              << ',' << r.p90_us
                              << ',' << r.p99_us
                              << ',' << r.p999_us
                              << ',' << r.max_us
                              << ',' << r.evictions
                              << ',' << r.checkpoints
                              << ',' << fs_name
                              << ',' << sync_probe.kind
                              << ',' << sync_probe.median_us
                              << ',' << r.cache_charge_before_bytes
                              << ',' << r.cache_charge_after_bytes
                              << '\n' << std::flush;
                } else {
                    std::cout << "run=" << r.run
                              << " populate_s=" << std::fixed << std::setprecision(2) << r.populate_seconds
                              << " window_s=" << std::setprecision(3) << r.seconds
                              << " cold_loads=" << r.cold_loads
                              << " overlap=" << std::setprecision(3) << r.overlap
                              << " p50_us=" << std::setprecision(1) << r.p50_us
                              << " p90_us=" << r.p90_us
                              << " p99_us=" << r.p99_us
                              << " p999_us=" << r.p999_us
                              << " max_us=" << r.max_us
                              << " evictions=" << r.evictions
                              << " checkpoints=" << r.checkpoints
                              << " cache_charge_before_bytes=" << r.cache_charge_before_bytes
                              << " cache_charge_after_bytes=" << r.cache_charge_after_bytes
                              << '\n' << std::flush;
                }
            }
            if (!args.csv) {
                std::cout << "summary scenario=evict-load"
                          << " runs=" << args.repeats
                          << " avg_p99_us=" << std::fixed << std::setprecision(1) << Mean(p99_values)
                          << " stddev_p99_us=" << StdDev(p99_values)
                          << " avg_p999_us=" << Mean(p999_values)
                          << " max_us=" << max_us
                          << '\n' << std::flush;
            }
            return 0;
        }

        if (args.scenario == Scenario::kFlush) {
            if (!args.csv) {
                std::cout << "profile scenario=flush"
                          << " geometry=8x8x16x16x16"
                          << " durability=" << args.durability_name
                          << " max_loaded_chunks=" << args.cache
                          << " dirty_chunks=" << args.chunks
                          << " grid_width=" << args.grid_width
                          << " threads=" << args.threads
                          << " wal_group_commit_updates=8"
                          << " repeats=" << args.repeats
                          << '\n'
                          << "host data_dir=" << args.data_dir
                          << " fs=" << fs_name
                          << " durable_sync=" << sync_probe.kind
                          << " durable_sync_median_us=" << std::fixed << std::setprecision(1)
                          << sync_probe.median_us
                          << '\n' << std::flush;
            } else {
                std::cout
                    << "run,scenario,durability,cache,dirty_chunks,grid_width,threads,write_s,"
                       "flush_s,close_s,loaded_chunks,tracked_before_flush,"
                       "swept_dirs_before_flush,overflow_before_flush,full_syncs,fs,durable_sync,"
                       "durable_sync_median_us\n"
                    << std::flush;
            }

            std::vector<double> flush_values;
            std::vector<double> close_values;
            for (std::size_t run = 1; run <= args.repeats; ++run) {
                const FlushRepeatResult r = RunFlushRepeat(args, run);
                flush_values.push_back(r.flush_seconds);
                close_values.push_back(r.close_seconds);
                if (args.csv) {
                    std::cout << r.run
                              << ',' << args.scenario_name
                              << ',' << args.durability_name
                              << ',' << args.cache
                              << ',' << args.chunks
                              << ',' << args.grid_width
                              << ',' << args.threads
                              << ',' << std::fixed << std::setprecision(3) << r.write_seconds
                              << ',' << std::setprecision(3) << r.flush_seconds
                              << ',' << std::setprecision(3) << r.close_seconds
                              << ',' << r.loaded_chunks
                              << ',' << r.tracked_before_flush
                              << ',' << r.swept_dirs_before_flush
                              << ',' << (r.overflow_before_flush ? 1 : 0)
                              << ',' << r.full_syncs
                              << ',' << fs_name
                              << ',' << sync_probe.kind
                              << ',' << std::setprecision(1) << sync_probe.median_us
                              << '\n' << std::flush;
                } else {
                    std::cout << "run=" << r.run
                              << " write_s=" << std::fixed << std::setprecision(2) << r.write_seconds
                              << " flush_s=" << std::setprecision(3) << r.flush_seconds
                              << " close_s=" << std::setprecision(3) << r.close_seconds
                              << " loaded=" << r.loaded_chunks
                              << " tracked_before_flush=" << r.tracked_before_flush
                              << " swept_dirs_before_flush=" << r.swept_dirs_before_flush
                              << " overflow_before_flush=" << (r.overflow_before_flush ? 1 : 0)
                              << " full_syncs=" << r.full_syncs
                              << '\n' << std::flush;
                }
            }
            if (!args.csv) {
                std::cout << "summary scenario=flush"
                          << " runs=" << args.repeats
                          << " dirty_chunks=" << args.chunks
                          << " avg_flush_s=" << std::fixed << std::setprecision(3) << Mean(flush_values)
                          << " stddev_flush_s=" << std::setprecision(3) << StdDev(flush_values)
                          << " avg_close_s=" << std::setprecision(3) << Mean(close_values)
                          << " stddev_close_s=" << std::setprecision(3) << StdDev(close_values)
                          << '\n' << std::flush;
            }
            return 0;
        }

        if (args.scenario == Scenario::kScanPages) {
            if (!args.csv) {
                std::cout << "profile scenario=scan-pages"
                          << " geometry=8x8x16x16x16"
                          << " durability=" << args.durability_name
                          << " max_loaded_chunks=" << args.cache
                          << " world_chunks=" << args.chunks
                          << " grid_width=" << args.grid_width
                          << " scan_limit=" << args.scan_limit
                          << " changed_every=" << args.changed_every
                          << " changed_layout=" << (args.changed_clustered ? "clustered" : "spread")
                          << " repeats=" << args.repeats
                          << '\n'
                          << "host data_dir=" << args.data_dir
                          << " fs=" << fs_name
                          << " durable_sync=" << sync_probe.kind
                          << '\n' << std::flush;
            } else {
                std::cout << "run,scenario,world_chunks,scan_limit,changed,pass,pages,entries,total_s,"
                             "first_page_ms,p50_page_ms,p99_page_ms,max_page_ms,us_per_entry,fs\n"
                          << std::flush;
            }
            std::vector<std::string> names;
            std::vector<std::vector<double>> p50s, p99s, per_entry;
            for (std::size_t run = 1; run <= args.repeats; ++run) {
                const ScanPagesResult r = RunScanPagesRepeat(args, run);
                if (!args.csv) {
                    std::cout << "run=" << r.run << " populate_s=" << std::fixed << std::setprecision(2)
                              << r.populate_seconds << " changed=" << r.changed << '\n';
                }
                for (std::size_t at = 0; at < r.passes.size(); ++at) {
                    const auto& pass = r.passes[at];
                    if (names.size() <= at) {
                        names.push_back(pass.name);
                        p50s.emplace_back();
                        p99s.emplace_back();
                        per_entry.emplace_back();
                    }
                    p50s[at].push_back(pass.p50_ms);
                    p99s[at].push_back(pass.p99_ms);
                    per_entry[at].push_back(pass.us_per_entry);
                    if (args.csv) {
                        std::cout << r.run << ',' << args.scenario_name << ',' << args.chunks << ','
                                  << args.scan_limit << ',' << r.changed << ',' << pass.name << ','
                                  << pass.pages << ',' << pass.entries << ',' << std::fixed
                                  << std::setprecision(4) << pass.seconds << ',' << std::setprecision(3)
                                  << pass.first_ms << ',' << pass.p50_ms << ',' << pass.p99_ms << ','
                                  << pass.max_ms << ',' << pass.us_per_entry << ',' << fs_name << '\n';
                    } else {
                        std::cout << "  pass=" << pass.name << " pages=" << pass.pages
                                  << " entries=" << pass.entries << " total_s=" << std::fixed
                                  << std::setprecision(3) << pass.seconds << " first_page_ms="
                                  << pass.first_ms << " p50_page_ms=" << pass.p50_ms
                                  << " p99_page_ms=" << pass.p99_ms << " max_page_ms=" << pass.max_ms
                                  << " us_per_entry=" << pass.us_per_entry << '\n';
                    }
                }
                std::cout << std::flush;
            }
            if (!args.csv) {
                for (std::size_t at = 0; at < names.size(); ++at) {
                    std::cout << "summary scenario=scan-pages pass=" << names[at] << " runs=" << args.repeats
                              << " avg_p50_page_ms=" << std::fixed << std::setprecision(3) << Mean(p50s[at])
                              << " avg_p99_page_ms=" << Mean(p99s[at])
                              << " avg_us_per_entry=" << Mean(per_entry[at]) << '\n';
                }
                std::cout << std::flush;
            }
            return 0;
        }

        if (args.scenario == Scenario::kChunkScan) {
            if (!args.csv) {
                std::cout << "profile scenario=chunkscan"
                          << " geometry=8x8x16x16x16"
                          << " durability=" << args.durability_name
                          << " max_loaded_chunks=" << args.cache
                          << " world_chunks=" << args.chunks
                          << " grid_width=" << args.grid_width
                          << " scan_limit=" << args.scan_limit
                          << " repeats=" << args.repeats
                          << '\n'
                          << "host data_dir=" << args.data_dir
                          << " fs=" << fs_name
                          << " durable_sync=" << sync_probe.kind
                          << '\n' << std::flush;
            } else {
                std::cout
                    << "run,scenario,cache,world_chunks,grid_width,scan_limit,populate_s,"
                       "cold_s,warm_s,warm_over_cold,cold_pages,warm_pages,cold_coords,"
                       "warm_coords,resident_chunks,fs\n"
                    << std::flush;
            }

            std::vector<double> cold_values;
            std::vector<double> warm_values;
            for (std::size_t run = 1; run <= args.repeats; ++run) {
                const ScanRepeatResult r = RunScanRepeat(args, run);
                cold_values.push_back(r.cold.seconds);
                warm_values.push_back(r.warm.seconds);
                if (args.csv) {
                    std::cout << r.run
                              << ',' << args.scenario_name
                              << ',' << args.cache
                              << ',' << args.chunks
                              << ',' << args.grid_width
                              << ',' << args.scan_limit
                              << ',' << std::fixed << std::setprecision(3) << r.populate_seconds
                              << ',' << std::setprecision(4) << r.cold.seconds
                              << ',' << std::setprecision(4) << r.warm.seconds
                              << ',' << std::setprecision(3) << r.warm_over_cold
                              << ',' << r.cold.pages
                              << ',' << r.warm.pages
                              << ',' << r.cold.coords
                              << ',' << r.warm.coords
                              << ',' << r.resident_chunks
                              << ',' << fs_name
                              << '\n' << std::flush;
                } else {
                    std::cout << "run=" << r.run
                              << " populate_s=" << std::fixed << std::setprecision(2)
                              << r.populate_seconds
                              << " cold_s=" << std::setprecision(3) << r.cold.seconds
                              << " warm_s=" << std::setprecision(3) << r.warm.seconds
                              << " warm_over_cold=" << std::setprecision(2) << r.warm_over_cold
                              << " pages=" << r.cold.pages << '/' << r.warm.pages
                              << " coords=" << r.cold.coords << '/' << r.warm.coords
                              << " resident=" << r.resident_chunks
                              << '\n' << std::flush;
                }
            }
            if (!args.csv) {
                const double cold_mean = Mean(cold_values);
                const double warm_mean = Mean(warm_values);
                std::cout << "summary scenario=chunkscan"
                          << " runs=" << args.repeats
                          << " avg_cold_s=" << std::fixed << std::setprecision(3) << cold_mean
                          << " stddev_cold_s=" << std::setprecision(3) << StdDev(cold_values)
                          << " avg_warm_s=" << std::setprecision(3) << warm_mean
                          << " stddev_warm_s=" << std::setprecision(3) << StdDev(warm_values)
                          << " avg_warm_over_cold=" << std::setprecision(2)
                          << (cold_mean == 0.0 ? 0.0 : warm_mean / cold_mean)
                          << '\n' << std::flush;
            }
            return 0;
        }

        if (!args.csv) {
            std::cout << "profile"
                      << " geometry=8x8x16x16x16"
                      << " durability=" << args.durability_name
                      << " max_loaded_chunks=" << args.cache
                      << " wal_group_commit_updates=8"
                      << " checkpoint_update_interval=256"
                      << " checkpoint_wal_bytes=1048576"
                      << " background_maintenance=off"
                      << " threads=" << args.threads
                      << " measured_chunks=" << args.chunks
                      << " repeats=" << args.repeats
                      << " close_store=" << (args.close_store ? 1 : 0)
                      << '\n'
                      << "host data_dir=" << args.data_dir
                      << " fs=" << fs_name
                      << " durable_sync=" << sync_probe.kind
                      << " durable_sync_median_us=" << std::fixed << std::setprecision(1)
                      << sync_probe.median_us
                      << '\n' << std::flush;
        } else {
            std::cout
                << "run,threads,cache,measured_chunks,durability,total_s,ops_s,evictions,"
                   "eviction_forced_wal_flushes,wal_batch_flushes,checkpoints,s_per_eviction,"
                   "ms_per_eviction,loaded_chunks,rss_baseline_bytes,rss_current_bytes,"
                   "rss_bytes_per_resident_chunk,loaded_after_warmup,rss_after_warmup_bytes,"
                   "rss_bytes_per_warm_chunk,warmup_s,close_s,fs,durable_sync,"
                   "durable_sync_median_us,cache_charge_before_bytes,cache_charge_after_bytes,"
                   "wal_streams_after_warmup\n"
                << std::flush;
        }

        std::vector<double> ops_s_values;
        std::vector<double> s_per_eviction_values;
        std::vector<double> rss_per_chunk_values;
        std::vector<double> rss_per_warm_chunk_values;
        ops_s_values.reserve(args.repeats);
        s_per_eviction_values.reserve(args.repeats);
        rss_per_chunk_values.reserve(args.repeats);
        rss_per_warm_chunk_values.reserve(args.repeats);

        for (std::size_t run = 1; run <= args.repeats; ++run) {
            const RepeatResult r = RunRepeat(args, run);
            ops_s_values.push_back(r.ops_per_sec);
            s_per_eviction_values.push_back(r.s_per_eviction);
            rss_per_chunk_values.push_back(r.rss_bytes_per_resident_chunk);
            rss_per_warm_chunk_values.push_back(r.rss_bytes_per_warm_chunk);

            if (args.csv) {
                std::cout << r.run
                          << ',' << args.threads
                          << ',' << args.cache
                          << ',' << args.chunks
                          << ',' << args.durability_name
                          << ',' << std::fixed << std::setprecision(4) << r.seconds
                          << ',' << std::setprecision(2) << r.ops_per_sec
                          << ',' << r.evictions
                          << ',' << r.eviction_forced_wal_flushes
                          << ',' << r.wal_batch_flushes
                          << ',' << r.checkpoints
                          << ',' << std::setprecision(6) << r.s_per_eviction
                          << ',' << std::setprecision(3) << (r.s_per_eviction * 1000.0)
                          << ',' << r.loaded_chunks
                          << ',' << r.rss_baseline_bytes
                          << ',' << r.rss_current_bytes
                          << ',' << std::setprecision(1) << r.rss_bytes_per_resident_chunk
                          << ',' << r.loaded_after_warmup
                          << ',' << r.rss_after_warmup_bytes
                          << ',' << std::setprecision(1) << r.rss_bytes_per_warm_chunk
                          << ',' << std::setprecision(3) << r.warmup_seconds
                          << ',' << std::setprecision(3) << r.close_seconds
                          << ',' << fs_name
                          << ',' << sync_probe.kind
                          << ',' << std::setprecision(1) << sync_probe.median_us
                          << ',' << r.cache_charge_before_bytes
                          << ',' << r.cache_charge_after_bytes
                          << ',' << r.wal_streams_after_warmup
                          << '\n' << std::flush;
            } else {
                std::cout << "run=" << r.run
                          << " threads=" << args.threads
                          << " total_s=" << std::fixed << std::setprecision(2) << r.seconds
                          << " ops_s=" << std::setprecision(1) << r.ops_per_sec
                          << " evictions=" << r.evictions
                          << " eviction_forced_wal_flushes=" << r.eviction_forced_wal_flushes
                          << " wal_batch_flushes=" << r.wal_batch_flushes
                          << " checkpoints=" << r.checkpoints
                          << " ms_per_eviction=" << std::setprecision(3)
                          << (r.s_per_eviction * 1000.0)
                          << " loaded=" << r.loaded_chunks
                          << " cache_charge_before_bytes=" << r.cache_charge_before_bytes
                          << " cache_charge_after_bytes=" << r.cache_charge_after_bytes
                          << " rss_mb=" << std::setprecision(1)
                          << static_cast<double>(r.rss_current_bytes) / (1024.0 * 1024.0)
                          << " rss_b_per_chunk=" << std::setprecision(0)
                          << r.rss_bytes_per_resident_chunk
                          << " rss_b_per_warm_chunk=" << std::setprecision(0)
                          << r.rss_bytes_per_warm_chunk
                          << " wal_streams_after_warmup=" << r.wal_streams_after_warmup
                          << " warmup_s=" << std::setprecision(2) << r.warmup_seconds
                          << " close_s=" << std::setprecision(2) << r.close_seconds
                          << '\n' << std::flush;
            }
        }

        if (!args.csv) {
            std::cout << "summary"
                      << " runs=" << args.repeats
                      << " threads=" << args.threads
                      << " avg_ops_s=" << std::fixed << std::setprecision(1) << Mean(ops_s_values)
                      << " stddev_ops_s=" << std::setprecision(1) << StdDev(ops_s_values)
                      << " avg_ms_per_eviction=" << std::setprecision(3)
                      << (Mean(s_per_eviction_values) * 1000.0)
                      << " stddev_ms_per_eviction=" << std::setprecision(3)
                      << (StdDev(s_per_eviction_values) * 1000.0)
                      << " avg_rss_b_per_chunk=" << std::setprecision(0)
                      << Mean(rss_per_chunk_values)
                      << " avg_rss_b_per_warm_chunk=" << std::setprecision(0)
                      << Mean(rss_per_warm_chunk_values)
                      << '\n' << std::flush;
        }

        return 0;
    } catch (const std::exception& error) {
        std::cerr << "large_world_bench error: " << error.what() << '\n' << kUsage;
        return 1;
    }
}
