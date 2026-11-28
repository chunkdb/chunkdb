#include <cassert>
#include <filesystem>
#include <latch>
#include <stdexcept>
#include <string_view>
#include <system_error>

#include "bench_data_dir.hpp"
#include "bench_workers.hpp"
#include "chunkdb/chunk_store.hpp"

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

}  // namespace

int main() {
    TestPartialLaunchJoinsBeforeStoreCloses();
    TestWriteFailureJoinsBeforeStoreCloses();
}
