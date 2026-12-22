#include <cassert>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "../src/checkpoint.hpp"

#ifndef _WIN32
#include <sys/resource.h>
#include <unistd.h>
#else
#include <windows.h>
#endif

namespace {

std::uint64_t CurrentPid() {
#ifdef _WIN32
    return static_cast<std::uint64_t>(::GetCurrentProcessId());
#else
    return static_cast<std::uint64_t>(::getpid());
#endif
}

std::filesystem::path TempDataDir(const std::string& suffix) {
    const auto base = std::filesystem::temp_directory_path();
    const auto tick = static_cast<long long>(
        std::filesystem::file_time_type::clock::now().time_since_epoch().count());
    static std::atomic<std::uint64_t> counter{0};
    const std::uint64_t seq = counter.fetch_add(1, std::memory_order_relaxed);
    return base / (
        "chunkdb-wal-group-commit-" + suffix + "-" + std::to_string(tick) + "-" +
        std::to_string(CurrentPid()) + "-" + std::to_string(seq));
}

void RemoveAllWithRetry(const std::filesystem::path& path) {
    constexpr int kAttempts = 80;
    constexpr auto kSleep = std::chrono::milliseconds(25);

    for (int attempt = 0; attempt < kAttempts; ++attempt) {
        std::error_code remove_ec;
        std::filesystem::remove_all(path, remove_ec);
        std::error_code exists_ec;
        if (!std::filesystem::exists(path, exists_ec) && !exists_ec) {
            return;
        }
        std::this_thread::sleep_for(kSleep);
    }

    std::error_code remove_ec;
    std::filesystem::remove_all(path, remove_ec);
    std::error_code exists_ec;
    if (std::filesystem::exists(path, exists_ec) || exists_ec) {
        throw std::runtime_error("failed to remove temp dir: " + path.string());
    }
}

chunkdb::StoreConfig BaseConfig(const std::filesystem::path& data_dir) {
    return chunkdb::StoreConfig{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 8,
        },
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 10'000,
        .checkpoint_wal_bytes = 10'000'000,
        .wal_group_commit_updates = 4,
        .max_loaded_chunks = 128,
        .allow_multiple_processes = false,
    };
}

std::string MakeBits(std::uint32_t v) {
    std::string bits(8, '0');
    for (int i = 0; i < 8; ++i) {
        bits[i] = ((v >> i) & 1U) != 0U ? '1' : '0';
    }
    return bits;
}

class ScopedLogCapture {
  public:
    explicit ScopedLogCapture(chunkdb::LogLevel level)
        : previous_level_(chunkdb::GetLogLevel()) {
        chunkdb::SetLogLevel(level);
        chunkdb::SetLogSinkForTests([this](const std::string& line) {
            std::lock_guard lock(mutex_);
            lines_.push_back(line);
        });
    }

    ~ScopedLogCapture() {
        chunkdb::ResetLogSinkForTests();
        chunkdb::SetLogLevel(previous_level_);
    }

    [[nodiscard]] bool Contains(std::string_view needle) const {
        std::lock_guard lock(mutex_);
        for (const auto& line : lines_) {
            if (line.find(needle) != std::string::npos) {
                return true;
            }
        }
        return false;
    }

  private:
    chunkdb::LogLevel previous_level_;
    mutable std::mutex mutex_;
    std::vector<std::string> lines_;
};

void TestRelaxedGroupCommitThreshold() {
    const auto data_dir = TempDataDir("threshold");
    auto config = BaseConfig(data_dir);
    // Group commit counts mutations: the first write to an unset block
    // appends two records (payload and presence) and still counts once, so
    // three writes stay buffered under a threshold of 4.
    config.wal_group_commit_updates = 4;

    chunkdb::ChunkCoord coord;
    chunkdb::Geometry geometry(config.geometry);

    {
        chunkdb::ChunkStore store(config);
        coord = store.geometry().BlockToChunk(0, 0);
        geometry = store.geometry();

        const auto wal_path = chunkdb::ChunkWalPath(data_dir, geometry, coord);

        store.SetBlockBits(0, 0, MakeBits(1));
        store.SetBlockBits(0, 0, MakeBits(2));
        store.SetBlockBits(0, 0, MakeBits(3));

        // Before threshold flush, relaxed-mode group commit should keep WAL unsynced in memory.
        assert(!std::filesystem::exists(wal_path));

        store.SetBlockBits(0, 0, MakeBits(4));
        assert(std::filesystem::exists(wal_path));
        assert(std::filesystem::file_size(wal_path) > 0);
        const auto stats = store.RuntimeStats();
        assert(stats.wal_batch_flushes == 1U);
        assert(stats.wal_batch_syncs == 0U && stats.wal_batch_synced_updates == 0U);
    }

    RemoveAllWithRetry(data_dir);
}

// A conditional batch flushes what is pending before its own frame, and
// that frame then counts once, however many records it has.
void TestRelaxedGroupCommitCountsBatchesOnce() {
    const auto data_dir = TempDataDir("batch-threshold");
    auto config = BaseConfig(data_dir);
    config.wal_group_commit_updates = 3;
    {
        chunkdb::ChunkStore store(config);
        const auto wal_path =
            chunkdb::ChunkWalPath(data_dir, store.geometry(), store.geometry().BlockToChunk(0, 0));
        std::vector<chunkdb::ChunkBatchOp> ops;
        for (std::int64_t x = 0; x < 3; ++x) {
            ops.push_back(chunkdb::ChunkBatchOp{.set = true, .x = x, .y = 0, .bits = MakeBits(1U + static_cast<std::uint32_t>(x))});
        }
        assert(store.ApplyChunkBatch(0, 0, false, 0, ops).ok);
        const auto wal_size = [&] {
            return std::filesystem::exists(wal_path) ? std::filesystem::file_size(wal_path) : 0U;
        };
        // The batch frame (payload and presence records) and one more write
        // are two mutations, under the threshold of 3.
        const auto after_batch = wal_size();
        store.SetBlockBits(0, 0, MakeBits(9));
        assert(wal_size() == after_batch);
        store.SetBlockBits(1, 0, MakeBits(9));
        assert(wal_size() > after_batch);
    }
    RemoveAllWithRetry(data_dir);
}

void TestGroupCommitFlushOnCleanShutdown() {
    const auto data_dir = TempDataDir("shutdown");
    auto config = BaseConfig(data_dir);
    config.wal_group_commit_updates = 64;

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101010");
        store.SetBlockBits(1, 0, "01010101");
    }

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "10101010");
        assert(recovered.GetBlockBits(1, 0) == "01010101");
    }

    RemoveAllWithRetry(data_dir);
}

void TestWalFlushReusesAppendHandle() {
    const auto data_dir = TempDataDir("reuse-append-handle");
    auto config = BaseConfig(data_dir);
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.wal_group_commit_updates = 1;
    config.checkpoint_update_interval = 10'000;
    config.checkpoint_wal_bytes = 10'000'000;

    {
        chunkdb::ChunkStore store(config);
        for (std::uint32_t i = 0; i < 12; ++i) {
            store.SetBlockBits(0, 0, MakeBits(i));
        }

        // With a persistent WAL append stream for the loaded chunk, repeated flushes
        // should not reopen the file every time.
        assert(store.WalOpenCountForTests() == 1);
    }

    RemoveAllWithRetry(data_dir);
}

void TestWalOpenHandleCap() {
    const auto data_dir = TempDataDir("open-handle-cap");
    auto config = BaseConfig(data_dir);
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.wal_group_commit_updates = 1;
    config.max_loaded_chunks = 512;
    config.max_open_wal_streams = 8;
    config.checkpoint_update_interval = 10'000;
    config.checkpoint_wal_bytes = 10'000'000;

    {
        chunkdb::ChunkStore store(config);
        for (int i = 0; i < 128; ++i) {
            const int x = i * 4;
            store.SetBlockBits(x, 0, MakeBits(static_cast<std::uint32_t>(i)));
            assert(store.OpenWalStreamCountForTests() <= config.max_open_wal_streams);
        }
    }

    RemoveAllWithRetry(data_dir);
}

// At the cap, opening a stream closes the least recently used one, not
// one that was just written: chunks A, B, C open three streams, A is
// written again, and D's open closes B, so A writes on without reopening.
void TestWalStreamPoolClosesLeastRecentlyUsed() {
    const auto data_dir = TempDataDir("open-handle-lru");
    auto config = BaseConfig(data_dir);
    config.wal_group_commit_updates = 1;
    config.max_open_wal_streams = 3;

    {
        chunkdb::ChunkStore store(config);
        const auto chunk_x = [&](int chunk) {
            return static_cast<std::int64_t>(chunk) * config.geometry.chunk_width_blocks;
        };
        store.SetBlockBits(chunk_x(0), 0, MakeBits(1));  // A
        store.SetBlockBits(chunk_x(1), 0, MakeBits(2));  // B
        store.SetBlockBits(chunk_x(2), 0, MakeBits(3));  // C
        const auto wal_b = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), {1, 0});
        const auto first_size = std::filesystem::file_size(wal_b);
        assert(store.OpenWalStreamCountForTests() == 3);
        const auto opens = store.WalOpenCountForTests();
        store.SetBlockBits(chunk_x(0), 0, MakeBits(4));  // A again: no open
        assert(store.WalOpenCountForTests() == opens);

        store.SetBlockBits(chunk_x(3), 0, MakeBits(5));  // D closes B
        assert(store.WalOpenCountForTests() == opens + 1U);
        assert(store.OpenWalStreamCountForTests() == 3);
        store.SetBlockBits(chunk_x(0), 0, MakeBits(6));  // A is still open
        store.SetBlockBits(chunk_x(2), 0, MakeBits(7));  // and C
        assert(store.WalOpenCountForTests() == opens + 1U);
        store.SetBlockBits(chunk_x(1) + 1, 0, MakeBits(8));  // B reopens
        assert(store.WalOpenCountForTests() == opens + 2U);
        assert(store.OpenWalStreamCountForTests() == 3);

        assert(std::filesystem::file_size(wal_b) > first_size);
        store.CheckpointForTests(1, 0);
        assert(!std::filesystem::exists(wal_b));
        assert(store.OpenWalStreamCountForTests() == 2);
        store.SetBlockBits(chunk_x(1) + 2, 0, MakeBits(9));
        assert(store.WalOpenCountForTests() == opens + 3U);
        assert(std::filesystem::exists(wal_b));
    }
    {
        chunkdb::ChunkStore recovered(config);
        const auto x = static_cast<std::int64_t>(config.geometry.chunk_width_blocks);
        assert(recovered.GetBlockBits(x, 0) == MakeBits(2));
        assert(recovered.GetBlockBits(x + 1, 0) == MakeBits(8));
        assert(recovered.GetBlockBits(x + 2, 0) == MakeBits(9));
    }

    RemoveAllWithRetry(data_dir);
}

// Opening one chunk's WAL stream holds no lock other chunks need: with
// that open paused inside, writes that open, and at the cap close, streams
// of other chunks complete.
void TestWalOpenDoesNotBlockOtherChunks() {
    const auto data_dir = TempDataDir("open-no-convoy");
    auto config = BaseConfig(data_dir);
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.wal_group_commit_updates = 1;
    config.max_open_wal_streams = 3;

    {
        chunkdb::ChunkStore store(config);
        const auto chunk_x = [&](int chunk) {
            return static_cast<std::int64_t>(chunk) * config.geometry.chunk_width_blocks;
        };
        store.SetBlockBits(chunk_x(1), 0, MakeBits(1));  // a WAL that exists, reopened below
        store.ArmWalOpenPauseForTests(store.geometry().BlockToChunk(chunk_x(0), 0));
        std::thread paused([&] { store.SetBlockBits(chunk_x(0), 0, MakeBits(9)); });
        assert(store.WaitForWalOpenPauseForTests());
        assert(store.OpenWalStreamCountForTests() == 2);  // chunk 1 and the paused place

        // Two free places would do for chunks 1 to 2; chunks 3 to 6 and the
        // second round need streams closed to make room.
        auto others = std::async(std::launch::async, [&] {
            for (std::uint32_t round = 0; round < 2; ++round) {
                for (int chunk = 1; chunk <= 6; ++chunk) {
                    store.SetBlockBits(chunk_x(chunk), 0, MakeBits(round * 16U + static_cast<std::uint32_t>(chunk)));
                    assert(store.OpenWalStreamCountForTests() <= config.max_open_wal_streams);
                }
            }
        });
        const bool completed = others.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
        store.ResumeWalOpenForTests();
        others.get();
        paused.join();
        assert(completed);

        assert(store.GetBlockBits(chunk_x(0), 0) == MakeBits(9));
        for (int chunk = 1; chunk <= 6; ++chunk) {
            assert(store.GetBlockBits(chunk_x(chunk), 0) == MakeBits(16U + static_cast<std::uint32_t>(chunk)));
        }
        assert(store.OpenWalStreamCountForTests() <= config.max_open_wal_streams);
    }

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == MakeBits(9));
        assert(recovered.GetBlockBits(
                   static_cast<std::int64_t>(6) * config.geometry.chunk_width_blocks, 0) == MakeBits(22));
    }

    RemoveAllWithRetry(data_dir);
}

void SetFailpoint(const char* name) {
#ifdef _WIN32
    _putenv_s(name, "1");
#else
    setenv(name, "1", 1);
#endif
}

// Runs `write` and reports whether it threw the capacity timeout.
template <typename Write>
bool TimedOutOnCapacity(Write&& write) {
    try {
        write();
    } catch (const std::runtime_error& e) {
        if (std::string(e.what()).find("timed out waiting for WAL stream capacity") != std::string::npos) {
            return true;
        }
        throw;
    }
    return false;
}

// A relaxed flush takes the WAL's size, its rollback boundary, from the
// chunk's open append stream: only the flush that opens the stream looks the
// WAL up by path. A failed flush still cuts the WAL back to that size.
void TestRelaxedFlushesTakeTheWalSizeFromTheStream() {
    const auto data_dir = TempDataDir("flush-size-from-stream");
    auto config = BaseConfig(data_dir);
    config.wal_group_commit_updates = 1;

    {
        chunkdb::ChunkStore store(config);
        const auto wal_path =
            chunkdb::ChunkWalPath(data_dir, store.geometry(), store.geometry().BlockToChunk(0, 0));
        store.SetBlockBits(0, 0, MakeBits(1));
        const auto probes = store.ChunkFileProbeCountForTests();
        const auto opens = store.WalOpenCountForTests();
        for (std::uint32_t i = 2; i <= 16; ++i) {
            store.SetBlockBits(0, 0, MakeBits(i));
        }
        assert(store.WalOpenCountForTests() == opens);
        assert(store.ChunkFileProbeCountForTests() == probes);

        const auto size_before = std::filesystem::file_size(wal_path);
        SetFailpoint("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE");
        bool failed = false;
        try {
            store.SetBlockBits(0, 0, MakeBits(99));
        } catch (const std::runtime_error& e) {
            failed = std::string(e.what()).find("injected WAL batch sync failure") != std::string::npos;
        }
        assert(failed);
        assert(std::filesystem::file_size(wal_path) == size_before);
        assert(store.GetBlockBits(0, 0) == MakeBits(16));
        store.SetBlockBits(0, 0, MakeBits(17));
    }
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == MakeBits(17));
    }

    RemoveAllWithRetry(data_dir);
}

void TestFailedWalReopenPreservesAcknowledgedPrefix() {
    const auto data_dir = TempDataDir("failed-reopen-prefix");
    auto config = BaseConfig(data_dir);
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.max_open_wal_streams = 1;
    const auto other_chunk = static_cast<std::int64_t>(config.geometry.chunk_width_blocks);

    {
        chunkdb::ChunkStore store(config);
        const auto wal = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), {-1, 0});
        const auto read_wal = [&] {
            std::ifstream input(wal, std::ios::binary);
            assert(input.is_open());
            return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
        };
        store.SetBlockBits(-1, 0, MakeBits(1));
        const auto prefix = read_wal();
        assert(!prefix.empty());
        store.SetBlockBits(other_chunk, 0, MakeBits(2));  // Retires the negative chunk's stream.
        const auto opens = store.WalOpenCountForTests();
        SetFailpoint("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE");
        bool rejected = false;
        try {
            store.SetBlockBits(-2, 0, MakeBits(3));
        } catch (const std::system_error& error) {
            rejected = error.code() == std::errc::no_space_on_device;
        }
        assert(rejected);
        assert(store.WalOpenCountForTests() == opens + 1U);
        assert(read_wal() == prefix);
    }
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(-1, 0) == MakeBits(1));
        assert(!recovered.GetBlock(-2, 0).has_value());
        assert(recovered.GetBlockBits(other_chunk, 0) == MakeBits(2));
    }

    RemoveAllWithRetry(data_dir);
}

// A stream that fails before the file is opened, after it is opened, or
// while its header is written closes what it opened and gives its place
// back: with a cap of one, the next chunk opens without a capacity timeout,
// and the failed chunk's WAL stays readable.
void TestFailedWalOpenReleasesItsPlace() {
    struct Failure {
        const char* failpoint;
        const char* message;
        bool reopen;  // fail when reopening a WAL that already has records
    };
    for (const Failure& failure : {
             Failure{"CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "injected WAL open failure", false},
             Failure{"CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE", "injected WAL failure after open", false},
             Failure{"CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE", "injected WAL failure after open", true},
             Failure{"CHUNKDB_FAILPOINT_WAL_HEADER_WRITE_FAIL_ONCE", "failed to append WAL header", false},
         }) {
        const auto data_dir = TempDataDir("open-failure-place");
        auto config = BaseConfig(data_dir);
        config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
        config.wal_group_commit_updates = 1;
        config.max_open_wal_streams = 1;
        const auto chunk_b = static_cast<std::int64_t>(config.geometry.chunk_width_blocks);

        {
            chunkdb::ChunkStore store(config);
            if (failure.reopen) {
                store.SetBlockBits(0, 0, MakeBits(1));
                store.SetBlockBits(chunk_b, 0, MakeBits(2));  // closes chunk a's stream
            }
            SetFailpoint(failure.failpoint);
            bool failed = false;
            try {
                store.SetBlockBits(0, 0, MakeBits(3));
            } catch (const std::runtime_error& e) {
                failed = std::string(e.what()).find(failure.message) != std::string::npos;
            }
            assert(failed);
            assert(store.OpenWalStreamCountForTests() <= 1U);
            assert(chunkdb::WalAppendStream::OpenCountForTests() <= 1U);

            assert(!TimedOutOnCapacity([&] { store.SetBlockBits(chunk_b, 0, MakeBits(4)); }));
            assert(!TimedOutOnCapacity([&] { store.SetBlockBits(0, 0, MakeBits(5)); }));
            assert(store.OpenWalStreamCountForTests() == 1U);
            assert(chunkdb::WalAppendStream::OpenCountForTests() == 1U);
            assert(store.GetBlockBits(0, 0) == MakeBits(5));
            assert(store.GetBlockBits(chunk_b, 0) == MakeBits(4));
        }
        assert(chunkdb::WalAppendStream::OpenCountForTests() == 0U);

        {
            chunkdb::ChunkStore recovered(config);
            assert(recovered.GetBlockBits(0, 0) == MakeBits(5));
            assert(recovered.GetBlockBits(chunk_b, 0) == MakeBits(4));
        }

        RemoveAllWithRetry(data_dir);
    }
}

// Many threads opening streams of many chunks never hold more WAL files
// open than the shared cap: the peak of the files actually open counts,
// including the moment a victim is closed and the next file opened. In
// fsync-wal mode writers hold their chunk through each fsync, so most
// streams are busy when a place is needed.
// Every thread writes every chunk: 7 is coprime to kChunks.
void TestConcurrentWalOpensKeepTheCap(chunkdb::DurabilityMode mode, int writes_per_thread) {
    const auto data_dir = TempDataDir("open-concurrent-cap");
    auto config = BaseConfig(data_dir);
    config.durability_mode = mode;
    config.wal_group_commit_updates = 1;
    config.max_loaded_chunks = 512;
    config.max_open_wal_streams = 4;

    {
        chunkdb::ChunkStore store(config);
        assert(chunkdb::WalAppendStream::OpenCountForTests() == 0U);
        chunkdb::WalAppendStream::ResetPeakOpenCountForTests();
        constexpr int kThreads = 8;
        constexpr int kChunks = 32;
        std::atomic<bool> timed_out{false};
        std::vector<std::thread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&, t] {
                for (int i = 0; i < writes_per_thread; ++i) {
                    const int chunk = (i * 7 + t * 5) % kChunks;
                    if (TimedOutOnCapacity([&] {
                            store.SetBlockBits(
                                static_cast<std::int64_t>(chunk) * config.geometry.chunk_width_blocks,
                                t % 4,
                                MakeBits(static_cast<std::uint32_t>(chunk)));
                        })) {
                        timed_out.store(true);
                    }
                }
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }
        assert(!timed_out.load());
        assert(chunkdb::WalAppendStream::PeakOpenCountForTests() == config.max_open_wal_streams);
        for (int chunk = 0; chunk < kChunks; ++chunk) {
            for (int row = 0; row < 4; ++row) {
                assert(store.GetBlockBits(
                           static_cast<std::int64_t>(chunk) * config.geometry.chunk_width_blocks, row) ==
                       MakeBits(static_cast<std::uint32_t>(chunk)));
            }
        }
    }

    RemoveAllWithRetry(data_dir);
}

// Openers wait in arrival order, and a wait times out only when the pool
// stops moving: with every stream held by a slow writer, openers far more
// numerous than the places all get one, although the last of them wait
// longer than the capacity timeout in total.
void TestCapacityWaitersAreServedWhileThePoolMoves() {
    const auto data_dir = TempDataDir("open-capacity-fair");
    auto config = BaseConfig(data_dir);
    config.wal_group_commit_updates = 1;
    config.max_open_wal_streams = 2;

    {
        chunkdb::ChunkStore store(config);
        store.SetWalAppendHoldForTests(std::chrono::milliseconds(250));
        constexpr int kOpeners = 12;
        std::atomic<int> timed_out{0};
        std::atomic<bool> go{false};
        std::vector<std::thread> threads;
        for (int i = 0; i < kOpeners; ++i) {
            threads.emplace_back([&, i] {
                while (!go.load()) {
                    std::this_thread::yield();
                }
                if (TimedOutOnCapacity([&] {
                        store.SetBlockBits(
                            static_cast<std::int64_t>(i) * config.geometry.chunk_width_blocks,
                            0,
                            MakeBits(static_cast<std::uint32_t>(i)));
                    })) {
                    timed_out.fetch_add(1);
                }
            });
        }
        const auto started = std::chrono::steady_clock::now();
        go.store(true);
        for (auto& thread : threads) {
            thread.join();
        }
        const auto elapsed = std::chrono::steady_clock::now() - started;
        store.SetWalAppendHoldForTests(std::chrono::milliseconds(0));
        assert(timed_out.load() == 0);
        // Six rounds of two 250 ms holds: longer than the 1 s timeout.
        assert(elapsed > std::chrono::milliseconds(1250));
        for (int i = 0; i < kOpeners; ++i) {
            assert(store.GetBlockBits(static_cast<std::int64_t>(i) * config.geometry.chunk_width_blocks, 0) ==
                   MakeBits(static_cast<std::uint32_t>(i)));
        }
    }

    RemoveAllWithRetry(data_dir);
}

// Two chunks of one large chunk share a WAL directory. While the first
// prepares it, the second waits for that preparation instead of taking the
// directory, which may exist before its entry is durable, as prepared.
void TestWalDirectoryPreparationIsWaitedFor() {
    const auto data_dir = TempDataDir("open-dir-prepare-wait");
    auto config = BaseConfig(data_dir);
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.wal_group_commit_updates = 1;

    {
        chunkdb::ChunkStore store(config);
        const auto chunk_b = static_cast<std::int64_t>(config.geometry.chunk_width_blocks);
        assert(store.geometry().ChunkToLarge(store.geometry().BlockToChunk(0, 0)) ==
               store.geometry().ChunkToLarge(store.geometry().BlockToChunk(chunk_b, 0)));
        store.ArmWalDirPreparePauseForTests();
        std::thread first([&] { store.SetBlockBits(0, 0, MakeBits(1)); });
        assert(store.WaitForWalDirPreparePauseForTests());

        std::atomic<bool> second_done{false};
        std::thread second([&] {
            store.SetBlockBits(chunk_b, 0, MakeBits(2));
            second_done.store(true);
        });
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (store.WalDirPrepareWaitersForTests() == 0U && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        const bool waited = store.WalDirPrepareWaitersForTests() == 1U && !second_done.load();
        store.ResumeWalDirPrepareForTests();
        first.join();
        second.join();
        assert(waited);
        assert(store.WalParentPrepareCountForTests() == 1U);
        assert(store.GetBlockBits(0, 0) == MakeBits(1));
        assert(store.GetBlockBits(chunk_b, 0) == MakeBits(2));
    }

    RemoveAllWithRetry(data_dir);
}

void TestWalOpenHandleCapAutoClampNearRlimit() {
#ifdef _WIN32
    return;
#else
    struct rlimit original {};
    if (getrlimit(RLIMIT_NOFILE, &original) != 0) {
        return;
    }
    if (original.rlim_cur == RLIM_INFINITY) {
        return;
    }

    const rlim_t desired_soft = std::min<rlim_t>(original.rlim_cur, static_cast<rlim_t>(64));
    if (desired_soft < static_cast<rlim_t>(48)) {
        return;
    }

    struct rlimit limited = original;
    limited.rlim_cur = desired_soft;
    if (setrlimit(RLIMIT_NOFILE, &limited) != 0) {
        return;
    }
    struct ScopedRestore {
        struct rlimit previous {};
        ~ScopedRestore() { (void)setrlimit(RLIMIT_NOFILE, &previous); }
    } restore{original};

    const auto data_dir = TempDataDir("open-handle-auto-clamp");
    auto config = BaseConfig(data_dir);
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.wal_group_commit_updates = 1;
    config.max_loaded_chunks = 512;
    config.max_open_wal_streams = static_cast<std::size_t>(desired_soft);
    config.checkpoint_update_interval = 10'000;
    config.checkpoint_wal_bytes = 10'000'000;

    const std::size_t expected_cap =
        desired_soft > static_cast<rlim_t>(32)
            ? static_cast<std::size_t>(desired_soft - static_cast<rlim_t>(32))
            : 1U;

    {
        chunkdb::ChunkStore store(config);
        assert(store.MaxOpenWalStreamsForTests() == expected_cap);
        for (int i = 0; i < 128; ++i) {
            const int x = i * 4;
            store.SetBlockBits(x, 0, MakeBits(static_cast<std::uint32_t>(i)));
            assert(store.OpenWalStreamCountForTests() <= expected_cap);
        }
    }

    RemoveAllWithRetry(data_dir);
#endif
}

void TestWalParentDirectoryPrepareIsCachedPerParent() {
    const auto data_dir = TempDataDir("parent-dir-cache");
    auto config = BaseConfig(data_dir);
    config.geometry.large_chunk_width_chunks = 128;
    config.geometry.large_chunk_height_chunks = 1;
    config.geometry.chunk_width_blocks = 4;
    config.geometry.chunk_height_blocks = 4;
    config.geometry.block_bits = 8;
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.wal_group_commit_updates = 1;
    config.max_loaded_chunks = 1024;
    config.checkpoint_update_interval = 10'000;
    config.checkpoint_wal_bytes = 10'000'000;

    {
        chunkdb::ChunkStore store(config);
        for (int i = 0; i < 32; ++i) {
            const int x = i * static_cast<int>(config.geometry.chunk_width_blocks);
            store.SetBlockBits(x, 0, MakeBits(static_cast<std::uint32_t>(i)));
        }

        // All writes map into different chunks under the same WAL parent directory.
        assert(store.WalParentPrepareCountForTests() == 1);
    }

    RemoveAllWithRetry(data_dir);
}

void TestWalOpenHandleCapTimesOutUnderContention() {
    const auto data_dir = TempDataDir("open-handle-contention-timeout");
    auto config = BaseConfig(data_dir);
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.wal_group_commit_updates = 1;
    config.max_open_wal_streams = 1;
    config.max_loaded_chunks = 128;
    config.checkpoint_update_interval = 10'000;
    config.checkpoint_wal_bytes = 10'000'000;

    {
        chunkdb::ChunkStore store(config);
        const auto wal = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), {0, 0});
        std::mutex mutex;
        std::condition_variable changed;
        bool synced = false, release = false;
        struct ResetObserver {
            ~ResetObserver() { chunkdb::SetFileSyncObserverForTests({}); }
        } reset;
        chunkdb::SetFileSyncObserverForTests([&](const std::filesystem::path& path) {
            if (path != wal) return;
            std::unique_lock lock(mutex);
            synced = true;
            changed.notify_all();
            assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return release; }));
        });
        auto first = std::async(std::launch::async, [&] { store.SetBlockBits(0, 0, MakeBits(1)); });
        {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return synced; }));
        }
        assert(store.OpenWalStreamCountForTests() == 1);
        const auto second_x = static_cast<std::int64_t>(config.geometry.chunk_width_blocks);
        auto second = std::async(std::launch::async, [&] {
            return TimedOutOnCapacity([&] { store.SetBlockBits(second_x, 0, MakeBits(2)); });
        });
        assert(second.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        {
            std::lock_guard lock(mutex);
            release = true;
            changed.notify_all();
        }
        first.get();
        assert(second.get());
        assert(store.GetBlockBits(0, 0) == MakeBits(1));
        assert(store.GetBlockBits(second_x, 0) == MakeBits(0));
    }

    RemoveAllWithRetry(data_dir);
}

void TestShutdownWalFlushFailureIsLogged() {
    const auto data_dir = TempDataDir("shutdown-flush-failure-log");
    auto config = BaseConfig(data_dir);
    config.wal_group_commit_updates = 64;
    config.durability_mode = chunkdb::DurabilityMode::kRelaxed;

    ScopedLogCapture logs(chunkdb::LogLevel::kError);

#ifdef _WIN32
    _putenv_s("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "1");
#else
    setenv("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "1", 1);
#endif

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101010");
        store.SetBlockBits(1, 0, "01010101");
    }

    assert(logs.Contains("ERROR store pid="));
    assert(logs.Contains("shutdown WAL flush failed; durability may be violated"));
    assert(logs.Contains("durability_mode=relaxed"));
    assert(logs.Contains("error=\"injected WAL open failure:"));

    // A one-shot open failure is recoverable by the final WAL barrier.
    {
        chunkdb::ChunkStore store(config);
        assert(store.GetBlockBits(0, 0) == "10101010");
    }
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(8, 0, "11001100");
#ifdef _WIN32
        _putenv_s("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "1");
        _putenv_s("CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE", "1");
#else
        setenv("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "1", 1);
        setenv("CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE", "1", 1);
#endif
    }
    std::uint64_t generation = 0U;
    assert(chunkdb::TryParseSnapshotGenerationRecord(chunkdb::LoadFile(data_dir / "chunkdb.snapshot"), &generation));
    assert((generation & 1U) != 0U);
    RemoveAllWithRetry(data_dir);
}

}  // namespace

int main() {
    TestRelaxedGroupCommitThreshold();
    TestRelaxedGroupCommitCountsBatchesOnce();
    TestGroupCommitFlushOnCleanShutdown();
    TestWalFlushReusesAppendHandle();
    TestWalOpenHandleCap();
    TestWalStreamPoolClosesLeastRecentlyUsed();
    TestWalOpenDoesNotBlockOtherChunks();
    TestRelaxedFlushesTakeTheWalSizeFromTheStream();
    TestFailedWalReopenPreservesAcknowledgedPrefix();
    TestFailedWalOpenReleasesItsPlace();
    TestConcurrentWalOpensKeepTheCap(chunkdb::DurabilityMode::kRelaxed, 128);
    TestConcurrentWalOpensKeepTheCap(chunkdb::DurabilityMode::kFsyncWal, 32);
    TestCapacityWaitersAreServedWhileThePoolMoves();
    TestWalDirectoryPreparationIsWaitedFor();
    TestWalOpenHandleCapAutoClampNearRlimit();
    TestWalParentDirectoryPrepareIsCachedPerParent();
    TestWalOpenHandleCapTimesOutUnderContention();
    TestShutdownWalFlushFailureIsLogged();
    return 0;
}
