#include <cassert>
#include <chrono>
#include <cmath>
#include <filesystem>
#include <latch>
#include <stdexcept>
#include <string_view>
#include <system_error>

#include "bench_data_dir.hpp"
#include "bench_workers.hpp"
#include "chunkdb/chunk_store.hpp"
#include "server_bench_system.hpp"

namespace {

chunkdb::StoreConfig Config(const std::filesystem::path& path) {
    chunkdb::StoreConfig config{};
    config.data_dir = path;
    config.geometry = {.large_chunk_width_chunks = 2, .large_chunk_height_chunks = 2,
                       .chunk_width_blocks = 2, .chunk_height_blocks = 2, .block_bits = 1};
    config.durability_mode = chunkdb::DurabilityMode::kRelaxed;
    config.allow_multiple_processes = false;
    return config;
}

void TestPartialLaunchJoinsBeforeStoreCloses() {
    const auto path = chunkdb::bench::WorkspacePath({}, "chunkdb-bench-workers");
    {
        const chunkdb::bench::OwnedDataDir workspace(path);
        const auto config = Config(workspace.path());
        std::latch started(1), stopped(1);
        bool joined = false;
        bool launch_failed = false;
        try {
            chunkdb::ChunkStore store(config);
            chunkdb::bench::WorkerPool pool(2);
            pool.Start([&](std::stop_token stop) {
                std::stop_callback on_stop(stop, [&] { stopped.count_down(); });
                started.count_down();
                store.SetBlockBits(0, 0, "1");
                stopped.wait();
                joined = true;
            });
            pool.Start([](std::stop_token) {}, [&](auto) -> std::jthread {
                started.wait();
                throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again));
            });
        } catch (const std::system_error& error) {
            launch_failed = error.code() == std::errc::resource_unavailable_try_again;
        }
        assert(launch_failed && joined);
        chunkdb::ChunkStore reopened(config);
        assert(reopened.GetBlockBits(0, 0) == "1");
    }
    assert(!std::filesystem::exists(path));
}

void TestWriteFailureJoinsBeforeStoreCloses() {
    const auto path = chunkdb::bench::WorkspacePath({}, "chunkdb-bench-workers");
    {
        const chunkdb::bench::OwnedDataDir workspace(path);
        const auto config = Config(workspace.path());
        bool write_failed = false;
        try {
            chunkdb::ChunkStore store(config);
            chunkdb::bench::WorkerPool pool(1);
            pool.Start([&](std::stop_token) {
                store.SetBlockBits(0, 0, "1");
                store.SetBlockBits(0, 0, "00");
            });
            pool.Wait();
        } catch (const std::invalid_argument& error) {
            write_failed = std::string_view(error.what()) == "bit string length does not match configured block_bits";
        }
        assert(write_failed);
        chunkdb::ChunkStore reopened(config);
        assert(reopened.GetBlockBits(0, 0) == "1");
    }
    assert(!std::filesystem::exists(path));
}

void TestWriterCpuWithoutSchedulerAccounting() {
    using namespace std::chrono_literals;
    using chunkdb::server_bench::WriterThreadSample;
    const auto base = std::chrono::steady_clock::time_point{} + 1s;
    const WriterThreadSample before{.started = base, .at = base, .cpu_s = 0.25, .runqueue_s = 0.0};
    const WriterThreadSample after{.started = base + 1s, .at = base + 1s, .cpu_s = 1.25, .runqueue_s = 0.0};
    const auto timing = chunkdb::server_bench::WriterTimingBetween(before, after);
    assert(timing.cpu_s == 1.0);
    assert(!timing.runqueue_s && !timing.off_cpu_s && !timing.blkio_s);
}

void TestWriterTimingUsesSampleInterval() {
    using namespace std::chrono_literals;
    using chunkdb::server_bench::WriterThreadSample;
    const auto base = std::chrono::steady_clock::time_point{} + 1s;
    const WriterThreadSample before{.started = base - 2ms, .at = base, .cpu_s = 1.0,
        .scheduler_accounting = true, .runqueue_s = 0.5, .blkio_s = 0.25};
    // The final boundary read takes 100 ms of additional runnable delay.
    // That delay belongs to the counter interval. A loop wall time of 1 s
    // would hide the 50 ms of off-CPU time when subtracting these counters.
    const WriterThreadSample after{.started = base + 1s, .at = base + 1100ms, .cpu_s = 1.75,
        .scheduler_accounting = true, .runqueue_s = 0.8, .blkio_s = 0.28125};
    const auto timing = chunkdb::server_bench::WriterTimingBetween(before, after);
    assert(timing.cpu_s == 0.75);
    assert(timing.runqueue_s && std::abs(*timing.runqueue_s - 0.3) < 1e-9);
    assert(timing.off_cpu_s && std::abs(*timing.off_cpu_s - 0.05) < 1e-9);
    assert(timing.blkio_s == 0.03125);
    assert(std::abs(timing.sampling_skew_ms - 100.0) < 1e-9);
}

}  // namespace

int main() {
    TestPartialLaunchJoinsBeforeStoreCloses();
    TestWriteFailureJoinsBeforeStoreCloses();
    TestWriterCpuWithoutSchedulerAccounting();
    TestWriterTimingUsesSampleInterval();
}
