#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <thread>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/table_catalog.hpp"
#include "catalog_test_utils.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/server.hpp"
#include "chunkdb/server_bench.hpp"
#include "listener_port_test_utils.hpp"
#include "login_helpers.hpp"
#include "secret_file.hpp"
#include "sectioned_chunk_form.hpp"
#include "server_bench_geometry.hpp"
#include "server_bench_system.hpp"
#include "server_bench_cpu.hpp"
#include "server_bench_watch_clock.hpp"
#include "server_bench_watch_delivery.hpp"
#include "request_storage_timing.hpp"
#include "slot_watch.hpp"

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
using SocketHandle = SOCKET;
constexpr SocketHandle kInvalidSocket = INVALID_SOCKET;
#else
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/resource.h>
#include <sys/select.h>
#include <fcntl.h>
#include <unistd.h>
using SocketHandle = int;
constexpr SocketHandle kInvalidSocket = -1;
#endif

#include "tls_test_utils.hpp"

namespace {

void CloseSocket(SocketHandle s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

struct ScopedSocketPlatform {
#ifdef _WIN32
    ScopedSocketPlatform() {
        WSADATA wsa_data;
        const int rc = WSAStartup(MAKEWORD(2, 2), &wsa_data);
        if (rc != 0) {
            throw std::runtime_error("WSAStartup failed");
        }
    }
    ~ScopedSocketPlatform() { WSACleanup(); }
#else
    ScopedSocketPlatform() = default;
    ~ScopedSocketPlatform() = default;
#endif
};

std::filesystem::path TempDataDir(const std::string& suffix) {
    const auto base = std::filesystem::temp_directory_path();
    const auto tick = static_cast<long long>(
        std::chrono::steady_clock::now().time_since_epoch().count());
    return base / ("chunkdb-server-bench-test-" + suffix + "-" + std::to_string(tick));
}

struct ExternalServerHarness {
    std::filesystem::path data_dir;
    std::shared_ptr<chunkdb::TableCatalog> catalog;
    std::shared_ptr<chunkdb::CommandEngine> engine;
    std::unique_ptr<chunkdb::ChunkServer> server;
    std::thread thread;
    std::uint16_t port = 0;

    explicit ExternalServerHarness(
        const std::string& suffix,
        chunkdb::GeometryConfig geometry = {
            .large_chunk_width_chunks = 8,
            .large_chunk_height_chunks = 8,
            .chunk_width_blocks = 16,
            .chunk_height_blocks = 16,
            .block_bits = 16,
        },
        // Not empty: logins need user `bench` with this password.
        const std::string& bench_password = "", bool tls = false) {
        data_dir = TempDataDir(suffix);

        catalog = std::make_shared<chunkdb::TableCatalog>(chunkdb::CatalogConfigFromStoreConfig(chunkdb::StoreConfig{
            .geometry = geometry,
            .data_dir = data_dir,
            .durability_mode = chunkdb::DurabilityMode::kRelaxed,
            .checkpoint_update_interval = 512,
            .checkpoint_wal_bytes = 1024 * 1024,
            .wal_group_commit_updates = 8,
            .max_loaded_chunks = 4096,
            .allow_multiple_processes = false,
        }));
        (void)chunkdb::test::CreateBitsTable(*catalog, geometry);

        engine = std::make_shared<chunkdb::CommandEngine>(
            chunkdb::EngineConfig{
                .require_auth = !bench_password.empty(),
                .users = bench_password.empty() ? nullptr
                                                : chunkdb::test::MakeUsers(data_dir, "bench", bench_password),
                .max_auth_failures = 5,
            },
            catalog);

        // The catalog creates the data directory during initialization.
        const auto cert = data_dir / "server-cert.pem";
        const auto key = data_dir / "server-key.pem";
#ifdef CHUNKDB_WITH_OPENSSL
        if (tls) chunkdb::test::WriteTestTlsFiles(cert, key);
#endif
        server = std::make_unique<chunkdb::ChunkServer>(
            chunkdb::ServerConfig{
                .host = "127.0.0.1",
                .port = 0,
                .max_line_bytes = 65536,
                .worker_threads = 2,
                // Give SCRAM proof work a fixed budget in every build.
                .client_io_timeout_ms = bench_password.empty() ? std::size_t{5000} : std::size_t{30000},
                .max_pending_clients = 1024,
                .tls_enabled = tls,
                .tls_cert_path = tls ? cert.string() : "",
                .tls_key_path = tls ? key.string() : "",
            },
            engine);

        thread = std::thread([this]() {
            try { server->Run(); }
            catch (const std::exception&) { run_error = std::current_exception(); }
        });
        // Run reports its own listener, so a client never reaches another
        // socket on this port; a failed Run ends the wait at once.
        if (!server->WaitListeningForTests(std::chrono::seconds(10))) {
            server->Stop();
            thread.join();
            if (run_error) std::rethrow_exception(run_error);
            throw std::runtime_error("benchmark test server did not start listening in time");
        }
        port = server->port();
    }

    // Set by the server thread, read after it is joined.
    std::exception_ptr run_error;

    ~ExternalServerHarness() {
        if (server != nullptr) {
            server->Stop();
        }
        if (thread.joinable()) {
            thread.join();
        }
        assert(!run_error && "the benchmark test server Run failed after startup");
        server.reset();
        engine.reset();
        catalog.reset();
        std::error_code ec;
        std::filesystem::remove_all(data_dir, ec);
    }
};

void TestParseArgsNewFlags() {
    const auto args = chunkdb::server_bench::ParseArgs({
        "chunkdb_server_bench",
        "--server-mode", "external",
        "--host", "127.0.0.1",
        "--port", "4242",
        "--clients", "12",
        "--pipeline", "4",
        "--requests", "777",
        "--tests", "ping,set,get",
        "--keyspace", "2048",
        "--seed", "99",
        "--io-timeout-ms", "30000",
        "--output", "json",
    });

    assert(args.server_mode == chunkdb::server_bench::ServerMode::kExternal);
    assert(args.host == "127.0.0.1");
    assert(args.port == 4242);
    assert(args.clients == 12);
    assert(args.pipeline == 4);
    assert(args.requests == 777);
    assert(args.keyspace == 2048);
    assert(args.seed == 99);
    assert(args.io_timeout_ms == 30000);
    assert(args.output_mode == chunkdb::server_bench::OutputMode::kJson);
    assert(args.tests.size() == 3);
    assert(args.tests[0] == chunkdb::server_bench::Scenario::kPing);
    assert(args.tests[1] == chunkdb::server_bench::Scenario::kSet);
    assert(args.tests[2] == chunkdb::server_bench::Scenario::kGet);
}

void TestSpawnGeometryFlagValidation() {
    using chunkdb::server_bench::ParseArgs;
    using chunkdb::server_bench::SpawnGeometry;
    const auto geometry = SpawnGeometry(ParseArgs({"bench", "--server-mode", "spawn"}));
    assert(geometry.large_chunk_width_chunks == 8U && geometry.large_chunk_height_chunks == 8U);
    assert(geometry.chunk_width_blocks == 16U && geometry.chunk_height_blocks == 16U && geometry.block_bits == 16U);
    assert(geometry.dims == 2U && geometry.chunk_depth_blocks == 1U && geometry.large_chunk_depth_chunks == 1U);

    for (const char* mode : {"external", "spawn"}) {
        const auto expect_range_error = [mode](const char* flag, const char* value, const char* maximum) {
            const auto expected = std::string("invalid ") + flag + " value: " + value +
                " (expected 1 to " + maximum + ")";
            bool refused = false;
            try {
                (void)ParseArgs({"bench", "--server-mode", mode, flag, value});
            } catch (const std::invalid_argument& error) {
                refused = std::string_view(error.what()) == expected;
            }
            assert(refused);
        };
        expect_range_error("--block-bits", "0", "65535");
        expect_range_error("--block-bits", "abc", "65535");
        expect_range_error("--block-bits", "70000", "65535");
        expect_range_error("--chunk-blocks", "2000", "1024");
    }

    for (const char* flag : {"--chunk-blocks", "--block-bits"}) {
        bool refused = false;
        try {
            (void)ParseArgs({"bench", flag, "16", "--server-mode", "external"});
        } catch (const std::invalid_argument& error) {
            refused = std::string_view(error.what()).find("require --server-mode spawn") != std::string_view::npos;
        }
        assert(refused);
    }

    const auto boundary = ParseArgs({"bench", "--server-mode", "spawn", "--chunk-blocks", "1024", "--block-bits", "512"});
    assert(boundary.chunk_blocks == 1024U && boundary.block_bits == 512U);
    bool refused = false;
    try {
        (void)ParseArgs({"bench", "--server-mode", "spawn", "--chunk-blocks", "1024", "--block-bits", "513"});
    } catch (const std::invalid_argument& error) {
        refused = std::string_view(error.what()).starts_with("chunk payload must be <= ");
    }
    assert(refused);
}

void TestSpawnGeometryWithWideBlockWrites() {
    using chunkdb::server_bench::ParseArgs;
    using chunkdb::server_bench::Run;
    const auto args = ParseArgs({"bench", "--chunk-blocks", "3", "--block-bits", "65535", "--server-mode", "spawn",
        "--port", "0", "--tests", "set,simulation", "--clients", "1", "--pipeline", "2", "--pipeline-burst",
        "--requests", "4", "--keyspace", "3",
        "--log-level", "warn"});
    assert(args.chunk_blocks == 3U && args.block_bits == 65535U);
    const auto report = Run(args);
    assert(report.spawned_server && report.chunk_width_blocks == 3U && report.chunk_height_blocks == 3U);
    assert(report.results.size() == 2U);
    assert(report.results[0].name == "set" && report.results[0].completed_requests == 4U);
    assert(report.results[1].name == "simulation" && report.results[1].completed_requests == 4U);
    assert(report.results[1].completed_blocks == 36U);
    assert(report.results[1].payload_bytes == (9U * 65535U + 7U) / 8U + 2U);
    for (const auto& result : report.results) {
        assert(result.request_bursts == 4U && result.max_in_flight == 1U);
    }
}

void TestPipelineBurst() {
    using namespace chunkdb::server_bench;
    assert(!ParseArgs({"bench"}).pipeline_burst);
    const auto args = ParseArgs({"bench", "--server-mode", "spawn", "--port", "0", "--tests", "ping,simulation",
        "--clients", "1", "--pipeline", "3", "--pipeline-burst", "--requests", "5", "--keyspace", "16",
        "--log-level", "warn"});
    assert(args.pipeline_burst);
    const auto report = Run(args);
    assert(report.pipeline_burst && report.results.size() == 2U);
    for (const auto& result : report.results) {
        assert(result.completed_requests == 5U);
        assert(result.max_in_flight == 3U && result.request_bursts == 2U);
    }
    assert(RenderJsonReport(report).find("\"pipeline_burst\":true,") != std::string::npos);
    assert(RenderJsonReport(report).find("\"request_bursts\":2,") != std::string::npos);

    auto sequential = args;
    sequential.pipeline = 1U;
    sequential.pipeline_burst = false;
    const auto direct = Run(sequential);
    assert(direct.results.size() == report.results.size());
    for (std::size_t i = 0; i < direct.results.size(); ++i) {
        const auto& result = direct.results[i];
        assert(result.completed_requests == report.results[i].completed_requests);
        assert(result.request_mix == report.results[i].request_mix);
        assert(result.completed_blocks == report.results[i].completed_blocks);
        assert(result.max_in_flight == 1U && result.request_bursts == 0U);
    }
}

void TestNestedStorageTiming() {
    using chunkdb::RequestStoragePhase;
    chunkdb::RequestStorageTiming timing;
    const chunkdb::RequestStorageTiming::Clock::time_point start{};
    const auto saved = timing.Enter(RequestStoragePhase::kCheckpointPublish, start);
    const auto publish = timing.Enter(RequestStoragePhase::kSync, start + std::chrono::milliseconds(2));
    timing.Enter(publish, start + std::chrono::milliseconds(9));
    timing.Enter(saved, start + std::chrono::milliseconds(10));
    assert(timing.elapsed[static_cast<std::size_t>(RequestStoragePhase::kCheckpointPublish)] == std::chrono::milliseconds(3));
    assert(timing.elapsed[static_cast<std::size_t>(RequestStoragePhase::kSync)] == std::chrono::milliseconds(7));
}

void TestRequestTiming() {
    using namespace chunkdb::server_bench;
    assert(ParseArgs({"bench"}).request_timing_every == 0U);
    const auto args = ParseArgs({"bench", "--server-mode", "spawn", "--port", "0", "--tests", "set,get,world",
        "--clients", "2", "--server-workers", "2", "--requests", "11", "--keyspace", "16",
        "--request-timing", "2", "--log-level", "warn"});
    assert(args.request_timing_every == 2U);
    const auto report = Run(args);
    assert(report.request_timing_every == 2U && report.results.size() == 3U);
    for (const auto& result : report.results) {
        assert(result.completed_requests == 11U && result.max_in_flight == 1U);
        assert(result.request_stages.size() == 33U);
        assert(result.storage_phase_totals_us.size() == chunkdb::RequestStorageTiming::kPhases);
        double storage_us = 0.0;
        for (const auto& [phase, value] : result.storage_phase_totals_us) {
            assert(!phase.empty() && std::isfinite(value) && value >= 0.0);
            storage_us += value;
        }
        assert(storage_us <= result.request_stages[3].max_us.value() * 5.0 + 1e-6);
        const auto& poll = result.request_stages[0];
        const auto& recv = result.request_stages[1];
        assert(poll.name == "server_poll_ready_to_parsed" && recv.name == "server_recv_return_to_parsed");
        // The first request of client zero is sampled and follows HELLO on IdleIo.
        assert(poll.samples > 0U && poll.samples + recv.samples == 5U);
        for (std::size_t i = 0; i < result.request_stages.size(); ++i) {
            const auto& stage = result.request_stages[i];
            assert(std::isfinite(stage.p50_us) && std::isfinite(stage.p99_us) && stage.p99_us >= stage.p50_us);
            assert(stage.max_us.has_value() == (stage.samples != 0U));
            assert(!stage.max_us || (std::isfinite(*stage.max_us) && *stage.max_us >= stage.p99_us));
            if (stage.name != "server_write_return_to_client_first_byte") assert(stage.p50_us >= 0.0);
            if (i < 15U && stage.name != poll.name && stage.name != recv.name &&
                stage.name != "client_send_to_server_poll_ready" && stage.name != "client_send_to_server_recv_return")
                assert(stage.samples == 5U); // floor(6 / 2) + floor(5 / 2) paired samples.
        }
        assert(result.request_stages[15].samples <= poll.samples);
        assert(result.request_stages[16].samples == result.request_stages[17].samples);
        assert(result.request_stages[21].samples + result.request_stages[22].samples == result.request_stages[23].samples);
        assert(result.request_stages[19].samples == result.request_stages[23].samples);
        assert(result.request_stages[6].samples == poll.samples && result.request_stages[7].samples == recv.samples);
        const auto& first_byte = result.request_stages[5];
        const auto& validation = result.request_stages[9];
        const auto& full = result.request_stages[10];
        assert(validation.name == "client_first_byte_to_validation" && full.name == "client_send_to_validation");
        assert(full.p50_us >= first_byte.p50_us && full.p50_us >= validation.p50_us);
        assert(full.p99_us >= first_byte.p99_us && full.p99_us >= validation.p99_us);
    }
    assert(RenderJsonReport(report).find("\"client_send_to_first_byte\":{\"samples\":5,\"p50_us\":") != std::string::npos);
    assert(RenderJsonReport(report).find("\"max_us\":") != std::string::npos);
    assert(RenderJsonReport(report).find("\"slow_request_storage\":[") != std::string::npos);
    assert(RenderJsonReport(report).find("\"storage_phase_totals_us\":{\"file_write\":") != std::string::npos);
    assert(RenderHumanReport(report).find("server_execution samples=5 p50_us=") != std::string::npos);

    auto single = args;
    single.clients = 1U;
    single.requests = 1U;
    single.request_timing_every = 1U;
    single.tests = {Scenario::kPing};
    auto paired = Run(single);
    const auto& result = paired.results.front();
    const auto& stages = result.request_stages;
    assert(stages[11].name == "client_send_syscalls" && stages[12].name == "client_send_return_to_validation");
    assert(stages[13].name == "server_reply_built_to_first_send" && stages[14].name == "server_successful_send_syscall");
    assert(std::abs(stages[12].p50_us - result.latency_p50_ms * 1000.0) < 1e-6);
    // A server can receive input before the client's send returns. Preserve
    // the sign and operation in the per-request JSON breakdown.
    paired.results.front().slow_request_storage.push_back({
        .client = 0U, .request = 0U, .latency_us = 174080.0, .execution_us = 174000.0,
        .kind = "set_block", .phases = {{"send_return_to_server_input_us", -1.0}, {"file_write_us", 170000.0}},
    });
    const auto slow_json = RenderJsonReport(paired);
    assert(slow_json.find("\"kind\":\"set_block\"") != std::string::npos);
    assert(slow_json.find("\"send_return_to_server_input_us\":-1.000") != std::string::npos);
    assert(std::abs(stages[10].p50_us - stages[11].p50_us - stages[12].p50_us) < 1e-6);
    assert(std::abs(stages[4].p50_us - stages[13].p50_us - stages[14].p50_us) < 1e-6);
    for (std::size_t i = 15U; i < 21U; ++i) assert(stages[i].samples == 1U);
    assert(stages[21].name == "server_direct_dispatch_to_worker_start");
    assert(stages[22].name == "server_fifo_dispatch_to_worker_start");
    assert(stages[21].samples + stages[22].samples == 1U && stages[23].samples == 1U);
    assert(stages[24].name == "server_framing" && stages[24].samples == 1U);
    assert(stages[25].name == "server_payload_credit_wait" && stages[25].samples == 0U);
    assert(stages[27].name == "server_poller_unregister" && stages[27].samples == 1U);
    assert(stages[28].name == "server_dispatch_to_worker_take" && stages[28].samples == 1U);
    assert(stages[29].name == "server_worker_take_to_statement_start" && stages[29].samples == 1U);
    assert(std::abs(stages[21].p50_us + stages[22].p50_us - stages[28].p50_us - stages[29].p50_us) < 1e-6);
    assert(std::abs(stages[0].p50_us - stages[15].p50_us - stages[16].p50_us - stages[17].p50_us) < 1e-6);
    assert(std::abs(stages[2].p50_us - stages[18].p50_us - stages[19].p50_us - stages[20].p50_us -
        stages[21].p50_us - stages[22].p50_us - stages[23].p50_us) < 1e-6);
}

void TestRequestTimingDispatchRoutes() {
    using namespace chunkdb::server_bench;
    struct DispatchSchedule final : chunkdb::FeedDeliveryTestHook {
        void Run(Point point, std::size_t) override {
            std::unique_lock lock(mutex);
            if (point == Point::kBeforePendingWait) parked = true;
            if (point == Point::kAfterStatementQueued) {
                parked = false;
                if (armed) ++queued;
            }
            changed.notify_all();
            if (point == Point::kBeforeStatementStart && armed && !held) {
                held = true;
                changed.notify_all();
                assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return queued == 2U; }));
            }
        }

        void ArmWhenParked() {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return parked; }));
            armed = true;
        }

        void WaitForHeldWorker() {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return held; }));
        }

        std::mutex mutex;
        std::condition_variable changed;
        std::size_t queued = 0U;
        bool parked = false, armed = false, held = false;
    };

    for (const bool fifo : {false, true}) {
        auto argv = std::vector<std::string>{"bench", "--server-mode", "spawn", "--port", "0", "--tests", "ping",
            "--clients", "2", "--server-workers", "1", "--requests", "2", "--request-timing", "1", "--log-level", "error"};
        if (fifo) argv.emplace_back("--request-timing-fifo");
        const auto args = ParseArgs(argv);
        DispatchSchedule hook;
        bool first = true;
        const detail::WorkerLauncher launcher = [&](detail::WorkerGroup group, std::stop_token, std::function<void()> work) {
            assert(group == detail::WorkerGroup::kMeasured);
            if (std::exchange(first, false)) {
                hook.ArmWhenParked();
                return std::jthread(std::move(work));
            }
            return std::jthread([&hook, work = std::move(work)] {
                hook.WaitForHeldWorker();
                work();
            });
        };
        const auto report = detail::RunWithWatchClock(args, [](std::size_t) { return std::chrono::steady_clock::now(); },
            launcher, &hook);
        assert(report.request_timing_fifo == fifo);
        assert((RenderJsonReport(report).find("\"request_timing_fifo\":true") != std::string::npos) == fifo);
        const auto& stages = report.results.front().request_stages;
        assert(stages[21].name == "server_direct_dispatch_to_worker_start" && stages[21].samples == (fifo ? 0U : 1U));
        assert(stages[22].name == "server_fifo_dispatch_to_worker_start" && stages[22].samples == (fifo ? 2U : 1U));
    }
}

void TestReceiveSpinOptions() {
    using namespace chunkdb::server_bench;
    const auto defaults = ParseArgs({"bench"});
    assert(defaults.server_recv_spin_us == 0U && defaults.client_recv_spin_us == 0U);
    for (const auto& flags : {
        std::vector<std::string>{"bench", "--server-recv-spin-us", "80"},
        std::vector<std::string>{"bench", "--client-recv-spin-us", "201"},
        std::vector<std::string>{"bench", "--client-recv-spin-us", "80", "--pipeline", "2"},
    }) {
        bool rejected = false;
        try { (void)ParseArgs(flags); } catch (const std::invalid_argument&) { rejected = true; }
        assert(rejected);
    }
    auto args = ParseArgs({"bench", "--server-mode", "spawn", "--port", "0", "--tests", "ping", "--clients", "1",
        "--requests", "4", "--server-workers", "1", "--client-recv-spin-us", "200", "--log-level", "error"});
#ifndef _WIN32
    args.server_recv_spin_us = 200U;
#endif
    const auto report = Run(args);
    assert(report.report_cpu && report.results.front().completed_requests == 4U);
    const auto& client = report.results.front().client_recv_spin;
    assert(client && client->attempts <= 2U && client->ready + client->yielded <= client->attempts);
    const auto json = RenderJsonReport(report);
    assert(json.find("\"client_recv_spin_us\":200") != std::string::npos);
    assert(json.find("\"client_recv_spin\":{\"attempts\":") != std::string::npos);
#ifndef _WIN32
    assert(report.server_recv_spin && report.server_recv_spin->ready + report.server_recv_spin->yielded <= report.server_recv_spin->attempts);
    assert(json.find("\"server_recv_spin\":{\"attempts\":") != std::string::npos);
#endif
}

void TestRequestTimingOnTimeout() {
    using namespace chunkdb::server_bench;
    struct StallSecondPong final : chunkdb::FeedDeliveryTestHook {
        explicit StallSecondPong(bool send_prefix) : send_prefix(send_prefix) {}

        void Run(Point, std::size_t) override {}

        std::size_t ReplyWriteLimit(std::uint64_t id, std::size_t offset, std::size_t offered) override {
            std::lock_guard lock(mutex);
            if (offset == 0U && offered == std::string_view("+PONG\r\n").size() && ++pongs == 2U) {
                stalled = id;
                if (send_prefix) return 1U;
            }
            return offered;
        }

        std::optional<int> PlainReplySendError(std::uint64_t id, int) override {
            std::unique_lock lock(mutex);
            if (send_prefix || stalled != id) return std::nullopt;
            WaitForClient(lock);
#ifdef _WIN32
            return WSAEWOULDBLOCK;
#else
            return EWOULDBLOCK;
#endif
        }

        bool HoldReplyWrite(std::uint64_t id) override {
            std::unique_lock lock(mutex);
            if (!send_prefix || stalled != id) return false;
            WaitForClient(lock);
            return true;
        }

        void ClientFinished() {
            {
                std::lock_guard lock(mutex);
                finished = true;
            }
            changed.notify_all();
        }

        void WaitForClient(std::unique_lock<std::mutex>& lock) {
            assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return finished; }));
        }

        const bool send_prefix;
        std::mutex mutex;
        std::condition_variable changed;
        std::uint64_t stalled = 0U;
        std::size_t pongs = 0U;
        bool finished = false;
    };

    const auto args = ParseArgs({"bench", "--server-mode", "spawn", "--port", "0", "--tests", "ping",
        "--clients", "1", "--server-workers", "1", "--requests", "2", "--request-timing", "1", "--system-stats",
        "--io-timeout-ms", "1000", "--log-level", "error"});
    for (const bool send_prefix : {false, true}) {
        StallSecondPong hook(send_prefix);
        const detail::WorkerLauncher launcher = [&](detail::WorkerGroup, std::stop_token, std::function<void()> worker) {
            return std::jthread([&hook, worker = std::move(worker)] {
                worker();
                hook.ClientFinished();
            });
        };
        std::string message;
        try {
            (void)detail::RunWithWatchClock(args, [](std::size_t) { return std::chrono::steady_clock::now(); },
                launcher, &hook);
        } catch (const std::runtime_error& error) {
            message = error.what();
        }
        assert(message.starts_with("scenario=ping failed: recv while reading line timed out\nSystem: window_s="));
        assert(message.find("server_execution samples=2 p50_us=") != std::string::npos);
        assert(message.find("client_send_to_validation samples=1 p50_us=") != std::string::npos);
        assert(message.find("client_first_byte_to_validation samples=1 p50_us=") != std::string::npos);
        assert(message.find(send_prefix ? "client_send_to_first_byte samples=2 p50_us="
                                        : "client_send_to_first_byte samples=1 p50_us=") != std::string::npos);
        const auto at = message.find("Incomplete request timing client=0 request=1 client_send_us=0");
        assert(at != std::string::npos);
        const auto incomplete = std::string_view(message).substr(at);
        assert(incomplete.find("server_reply_built_us=") != std::string_view::npos);
        assert((incomplete.find("server_write_return_us=") != std::string_view::npos) == send_prefix);
        assert((incomplete.find("client_first_byte_us=") != std::string_view::npos) == send_prefix);
    }
}

void TestRequestTimingArguments() {
    using chunkdb::server_bench::ParseArgs;
    for (const auto& argv : {
        std::vector<std::string>{"bench", "--request-timing", "2"},
        std::vector<std::string>{"bench", "--server-mode", "spawn", "--request-timing-fifo"},
        std::vector<std::string>{"bench", "--server-mode", "spawn", "--request-timing", "0"},
        std::vector<std::string>{"bench", "--server-mode", "spawn", "--request-timing"},
        std::vector<std::string>{"bench", "--server-mode", "spawn", "--request-timing", "2", "--pipeline", "2"},
        std::vector<std::string>{"bench", "--server-mode", "spawn", "--request-timing", "2", "--pipeline-burst"},
        std::vector<std::string>{"bench", "--server-mode", "spawn", "--request-timing", "2", "--tests", "takeover", "--clients", "1"},
    }) {
        bool rejected = false;
        try {
            (void)ParseArgs(argv);
        } catch (const std::invalid_argument& error) {
            rejected = std::string_view(error.what()).find("--request-timing") != std::string_view::npos;
        }
        assert(rejected);
    }
}

void TestIoTimeoutValidation() {
    assert(chunkdb::server_bench::ParseArgs({"bench"}).io_timeout_ms == 5000);
    assert(chunkdb::server_bench::ParseArgs({"bench", "--io-timeout-ms", "1"}).io_timeout_ms == 1);
    assert(chunkdb::server_bench::ParseArgs({"bench", "--io-timeout-ms", "86400000"}).io_timeout_ms == 86400000);
    for (const std::string value : {"0", "86400001", "-1", "invalid", "999999999999999999999999"}) {
        bool threw = false;
        try {
            (void)chunkdb::server_bench::ParseArgs({"bench", "--io-timeout-ms", value});
        } catch (const std::invalid_argument&) {
            threw = true;
        }
        assert(threw);
    }
    bool missing = false;
    try {
        (void)chunkdb::server_bench::ParseArgs({"bench", "--io-timeout-ms"});
    } catch (const std::invalid_argument&) {
        missing = true;
    }
    assert(missing);
    for (const std::size_t value : {0U, 86400001U}) {
        auto args = chunkdb::server_bench::Args{};
        args.io_timeout_ms = value;
        bool threw = false;
        try {
            (void)chunkdb::server_bench::Run(args);
        } catch (const std::invalid_argument&) {
            threw = true;
        }
        assert(threw);
    }
}

// A connected peer withholds HELLO's reply until the benchmark closes it.
// Named guards bound fixture failures; there are no sleep or latency assertions.
void TestBenchmarkReceiveTimeout() {
    ScopedSocketPlatform platform;
    (void)platform;
    struct SocketOwner {
        SocketHandle socket;
        ~SocketOwner() { CloseSocket(socket); }
    } listener{socket(AF_INET, SOCK_STREAM, 0)};
    assert(listener.socket != kInvalidSocket);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    assert(bind(listener.socket, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0);
    socklen_t length = sizeof(address);
    assert(getsockname(listener.socket, reinterpret_cast<sockaddr*>(&address), &length) == 0);
    assert(listen(listener.socket, 1) == 0);
    auto peer = std::async(std::launch::async, [&] {
        fd_set readable;
        FD_ZERO(&readable);
        FD_SET(listener.socket, &readable);
        timeval guard{5, 0};
#ifdef _WIN32
        const int ready = select(0, &readable, nullptr, nullptr, &guard);
#else
        const int ready = select(listener.socket + 1, &readable, nullptr, nullptr, &guard);
#endif
        if (ready != 1) throw std::runtime_error("TestBenchmarkReceiveTimeout: waiting for connection");
        SocketOwner client{accept(listener.socket, nullptr, nullptr)};
        if (client.socket == kInvalidSocket) throw std::runtime_error("TestBenchmarkReceiveTimeout: accept failed");
#ifdef _WIN32
        const DWORD timeout = 5000;
#else
        const timeval timeout{5, 0};
#endif
        if (setsockopt(client.socket, SOL_SOCKET, SO_RCVTIMEO,
                reinterpret_cast<const char*>(&timeout), sizeof(timeout)) != 0) {
            throw std::runtime_error("TestBenchmarkReceiveTimeout: configuring peer guard");
        }
        std::string hello;
        char byte;
        while (hello.empty() || hello.back() != '\n') {
            if (recv(client.socket, &byte, 1, 0) != 1) {
                throw std::runtime_error("TestBenchmarkReceiveTimeout: waiting for HELLO");
            }
            hello += byte;
        }
        assert(hello == "HELLO 3\r\n");
        if (recv(client.socket, &byte, 1, 0) != 0) {
            throw std::runtime_error("TestBenchmarkReceiveTimeout: waiting for benchmark close");
        }
    });
    bool timed_out = false;
    try {
        (void)chunkdb::server_bench::Run(chunkdb::server_bench::Args{
            .port = ntohs(address.sin_port),
            .clients = 1,
            .requests = 1,
            .tests = {chunkdb::server_bench::Scenario::kPing},
            .log_level = chunkdb::LogLevel::kWarn,
            .io_timeout_ms = 50,
        });
    } catch (const std::runtime_error& error) {
        timed_out = std::string(error.what()) == "recv while reading line timed out";
    }
    peer.get();
    assert(timed_out);
}

void TestParseArgsInvalidCombination() {
    bool threw = false;
    try {
        (void)chunkdb::server_bench::ParseArgs({
            "chunkdb_server_bench",
            "--pipeline", "0",
        });
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    assert(threw);

    threw = false;
    try {
        (void)chunkdb::server_bench::ParseArgs({
            "chunkdb_server_bench",
            "--server-mode", "invalid",
        });
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    assert(threw);

    threw = false;
    try {
        (void)chunkdb::server_bench::ParseArgs({
            "chunkdb_server_bench",
            "--tests", "ping,unknown",
        });
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    assert(threw);
}

void TestParseArgsUriPopulatesEndpointAndUser() {
    const auto args = chunkdb::server_bench::ParseArgs({
        "chunkdb_server_bench",
        "--uri", "chunk://bench:bench%40pw@bench.local:4321/",
    });

    assert(args.host == "bench.local");
    assert(args.port == 4321);
    assert(args.user == "bench");
    assert(args.password == "bench@pw");
}

void TestParseArgsExplicitFlagsOverrideUri() {
    const auto password_file = TempDataDir("password");
    {
        std::ofstream out(password_file, std::ios::binary);
        out << "flag-password\r\nignored\r\n";
    }
    const auto args = chunkdb::server_bench::ParseArgs({
        "chunkdb_server_bench",
        "--uri", "chunk://uri_user:uri-password@uri-host:1999/",
        "--host", "127.0.0.1",
        "--port", "4242",
        "--user", "flag_user",
        "--password-file", password_file.string(),
    });
    assert(args.host == "127.0.0.1");
    assert(args.port == 4242);
    assert(args.user == "flag_user");
    assert(args.password == "flag-password");

#ifndef _WIN32
    using std::filesystem::perms;
    std::filesystem::permissions(password_file, perms::owner_read | perms::owner_write | perms::group_read);
    assert(chunkdb::ReadFirstLineSecret(password_file.string(), "password") == "flag-password");
    bool refused_group_read = false;
    try {
        (void)chunkdb::ReadFirstLineSecret(password_file.string(), "password", true);
    } catch (const std::invalid_argument& error) {
        refused_group_read = std::string(error.what()).find("accessible by group or others") != std::string::npos;
    }
    assert(refused_group_read);
    std::filesystem::permissions(password_file, perms::owner_read | perms::owner_write);
    assert(chunkdb::ReadFirstLineSecret(password_file.string(), "password", true) == "flag-password");
#endif

    {
        std::ofstream out(password_file, std::ios::binary);
        out << "\r\nignored\r\n";
    }
    bool refused_empty = false;
    try {
        (void)chunkdb::server_bench::ParseArgs({"bench", "--password-file", password_file.string()});
    } catch (const std::invalid_argument&) {
        refused_empty = true;
    }
    assert(refused_empty);
    std::filesystem::remove(password_file);

    // A password file that cannot be read is refused.
    bool threw = false;
    try {
        (void)chunkdb::server_bench::ParseArgs({
            "chunkdb_server_bench",
            "--password-file", password_file.string(),
        });
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    assert(threw);
}

void TestNumericFlagsRejectSignsAndOverflow() {
    using chunkdb::server_bench::ParseArgs;
    for (const std::string flag : {"--keyspace", "--port", "--clients", "--seed"}) {
        for (const std::string value : {"-1", "+1", " 1", "1x", "18446744073709551616"}) {
            bool rejected = false;
            try {
                (void)ParseArgs({"bench", flag, value});
            } catch (const std::invalid_argument& error) {
                rejected = std::string(error.what()).find(flag) != std::string::npos;
            }
            assert(rejected);
        }
    }
    assert(ParseArgs({"bench", "--seed", "0"}).seed == 0U);
    assert(ParseArgs({"bench", "--port", "65535"}).port == 65535U);
}

#ifndef _WIN32
void TestPasswordPermissionsFollowOpenedFile() {
    const auto path = TempDataDir("password-rotation");
    const auto previous = path.string() + "-previous";
    using std::filesystem::perms;
    {
        std::ofstream out(path, std::ios::binary);
        out << "old-password\n";
    }
    std::filesystem::permissions(path, perms::owner_read | perms::owner_write | perms::group_read);
    const auto close = [](std::FILE* file) { (void)std::fclose(file); };
    const std::unique_ptr<std::FILE, decltype(close)> opened(std::fopen(path.c_str(), "rb"), close);
    assert(opened);
    std::filesystem::rename(path, previous);
    {
        std::ofstream out(path, std::ios::binary);
        out << "new-password\n";
    }
    std::filesystem::permissions(path, perms::owner_read | perms::owner_write);

    bool refused = false;
    try {
        (void)chunkdb::secret_detail::ReadOpenedSecret(*opened, "password file " + path.string(), true);
    } catch (const std::invalid_argument& error) {
        refused = std::string_view(error.what()).find("accessible by group or others") != std::string_view::npos;
    }
    assert(refused);
    assert(chunkdb::ReadFirstLineSecret(path.string(), "password", true) == "new-password");
    std::filesystem::remove(previous);
    std::filesystem::remove(path);
}
#endif

void TestDepthOneHandoffOptions() {
    using namespace chunkdb::server_bench;
    for (const auto& flags : {
        std::vector<std::string>{"bench", "--request-gap-ms", "10", "--pipeline", "2"},
        std::vector<std::string>{"bench", "--request-gap-ms", "10", "--pipeline-burst"},
        std::vector<std::string>{"bench", "--request-rate", "100", "--pipeline", "2"},
        std::vector<std::string>{"bench", "--request-rate", "100", "--request-gap-ms", "10"},
        std::vector<std::string>{"bench", "--create-default", "--server-mode", "spawn"},
        std::vector<std::string>{"bench", "--uri", "chunks://127.0.0.1:4242/"},
        std::vector<std::string>{"bench", "--uri", "chunks://127.0.0.1:4242/", "--tls-ca-file", "ca.pem", "--pipeline", "2"},
        std::vector<std::string>{"bench", "--tls-ca-file", "ca.pem"},
    }) {
        bool rejected = false;
        try { (void)ParseArgs(flags); } catch (const std::invalid_argument&) { rejected = true; }
        assert(rejected);
    }
#ifndef CHUNKDB_WITH_OPENSSL
    bool refused = false;
    try { (void)ParseArgs({"bench", "--uri", "chunks://127.0.0.1:4242/", "--tls-ca-file", "ca.pem"}); }
    catch (const std::invalid_argument& error) {
        refused = std::string_view(error.what()) == "chunks:// requires a build with OpenSSL support";
    }
    assert(refused);
#endif
}

void TestDepthOneHandoffWorkloads() {
    using namespace chunkdb::server_bench;
    for (const bool tls : {false, true}) {
#ifndef CHUNKDB_WITH_OPENSSL
        if (tls) continue;
#endif
        ExternalServerHarness harness("handoff", chunkdb::GeometryConfig{
            .large_chunk_width_chunks = 8, .large_chunk_height_chunks = 8,
            .chunk_width_blocks = 16, .chunk_height_blocks = 16, .block_bits = 16,
        }, "", tls);
        harness.catalog->Drop("default");
        const std::string uri = std::string(tls ? "chunks://" : "chunk://") +
            "127.0.0.1:" + std::to_string(harness.port) + "/";
        std::vector<std::string> flags{"bench", "--uri", uri, "--create-default", "--clients", "1",
            "--requests", "8", "--keyspace", "32", "--tests", "world,canvas,simulation"};
        if (tls) {
            flags.push_back("--tls-ca-file");
            flags.push_back((harness.data_dir / "server-cert.pem").string());
        } else {
            flags.push_back("--request-gap-ms");
            flags.push_back("10");
        }
        const auto report = Run(ParseArgs(flags));
        assert(report.tls == tls && report.request_gap_ms == (tls ? 0U : 10U));
        assert(report.results.size() == 3U);
        for (const auto& result : report.results) {
            assert(result.completed_requests == 8U && result.completed_blocks > 0U && result.max_in_flight == 1U);
            if (!tls) assert(result.duration_s >= 0.070);
        }
        const auto json = RenderJsonReport(report);
        assert(json.find(tls ? "\"tls_version\":\"1.3\"" : "\"request_gap_ms\":10") != std::string::npos);
        if (!tls) {
            const auto paced = Run(ParseArgs({"bench", "--uri", uri, "--clients", "2", "--requests", "20",
                "--keyspace", "32", "--tests", "world", "--request-rate", "200"}));
            assert(paced.request_rate == 200U && paced.results[0].completed_requests == 20U);
            // The last of 20 requests is due 95 ms after the start.
            assert(paced.results[0].duration_s >= 0.090);
            assert(RenderJsonReport(paced).find("\"request_rate\":200") != std::string::npos);
        }
    }
}

void TestExternalModeDoesNotSpawn() {
    ExternalServerHarness harness("external");
    const auto report = chunkdb::server_bench::Run(chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kExternal,
        .host = "127.0.0.1",
        .port = harness.port,
        .clients = 2,
        .pipeline = 2,
        .requests = 120,
        .tests = {chunkdb::server_bench::Scenario::kPing},
        .keyspace = 128,
        .seed = 7,
        .output_mode = chunkdb::server_bench::OutputMode::kHuman,
        .log_level = chunkdb::LogLevel::kWarn,
        .system_stats = true,
    });

    assert(!report.spawned_server);
    assert(report.requested_clients == 2);
    assert(report.active_clients == 2);
    assert(report.results.size() == 1);
    assert(report.results.front().name == "ping");
    assert(report.results.front().completed_requests == 120);
    assert(!report.server_close_s);
    const auto json = chunkdb::server_bench::RenderJsonReport(report);
    assert(json.find("\"system\":{\"window_s\":") != std::string::npos);
    assert(json.find("\"engine_") == std::string::npos);
    assert(json.find("\"server_close_s\":") == std::string::npos);
}

void TestSpawnModeStartsAndStops() {
    const auto report = chunkdb::server_bench::Run(chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kSpawn,
        .host = "127.0.0.1",
        .port = 0,
        .clients = 2,
        .pipeline = 1,
        .requests = 80,
        .tests = {chunkdb::server_bench::Scenario::kPing},
        .keyspace = 128,
        .seed = 17,
        .output_mode = chunkdb::server_bench::OutputMode::kHuman,
        .log_level = chunkdb::LogLevel::kWarn,
    });

    assert(report.spawned_server);
    assert(report.requested_clients == 2);
    assert(report.active_clients == 2);
    assert(report.results.size() == 1);
    assert(report.results.front().completed_requests == 80);
    assert(report.results.front().request_stages.empty());
    assert(RenderJsonReport(report).find("request_timing_every") == std::string::npos);
    assert(RenderJsonReport(report).find("request_stages") == std::string::npos);
    assert(report.port != 0);  // The port the spawned server picked for --port 0.
}

void TestOutputContainsPercentilesAndJsonFields() {
    const auto report = chunkdb::server_bench::Run(chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kSpawn,
        .host = "127.0.0.1",
        .port = 0,
        .clients = 2,
        .pipeline = 3,
        .requests = 120,
        .tests = {chunkdb::server_bench::Scenario::kPing},
        .keyspace = 64,
        .seed = 123,
        .output_mode = chunkdb::server_bench::OutputMode::kHuman,
        .log_level = chunkdb::LogLevel::kWarn,
    });

    const std::string human = chunkdb::server_bench::RenderHumanReport(report);
    assert(human.find("Throughput (req/s)") != std::string::npos);
    assert(human.find("Latency (ms)") != std::string::npos);
    assert(human.find("Percentile Distribution (ms)") != std::string::npos);
    assert(human.find("requested_clients=") != std::string::npos);
    assert(human.find("active_clients=") != std::string::npos);
    assert(human.find("io_timeout_ms=5000") != std::string::npos);
    assert(human.find("failpoints=on") != std::string::npos);

    const std::string json = chunkdb::server_bench::RenderJsonReport(report);
    assert(!json.empty());
    assert(json.front() == '{');
    assert(json.find("\"server_mode\"") != std::string::npos);
    assert(json.find("\"requested_clients\"") != std::string::npos);
    assert(json.find("\"active_clients\"") != std::string::npos);
    assert(json.find("\"io_timeout_ms\":5000") != std::string::npos);
    assert(json.find("\"failpoints\":true") != std::string::npos);
#ifdef CHUNKDB_BENCH_CONSTANT_COMMIT_TIME
    assert(json.find("\"commit_time_mode\":\"constant\"") != std::string::npos);
#else
    assert(json.find("\"commit_time_mode\":\"wall-clock\"") != std::string::npos);
#endif
    assert(report.chunk_lock_mode == chunkdb::ChunkLockModeName());
    assert(json.find("\"results\"") != std::string::npos);
    assert(json.find("\"latency_ms\"") != std::string::npos);
    assert(json.find("\"percentiles_ms\"") != std::string::npos);

    assert(report.results.front().max_in_flight >= 2);
}

void TestSpawnReportsActualWalPath() {
    using namespace chunkdb::server_bench;
    for (const auto* flag : {"--shared-durability-log", "--no-shared-durability-log", "--wal-durability-timing"}) {
        bool refused = false;
        try {
            (void)ParseArgs({"bench", "--system-stats", flag});
        } catch (const std::invalid_argument& error) {
            refused = std::string_view(error.what()).starts_with(std::string(flag) + " requires --server-mode spawn");
        }
        assert(refused);
    }
    const std::vector<std::string> flags{"bench", "--server-mode", "spawn", "--port", "0", "--tests", "ping",
        "--clients", "1", "--requests", "1", "--durability-mode", "fsync-wal", "--log-level", "error"};
    for (const auto* invalid : {"1048575", "67108865"}) {
        auto argv = flags;
        argv.insert(argv.end(), {"--shared-durability-segment-bytes", invalid});
        bool refused = false;
        try { (void)ParseArgs(argv); }
        catch (const std::invalid_argument&) { refused = true; }
        assert(refused);
    }
    auto disabled = flags;
    disabled.insert(disabled.end(), {"--shared-durability-log", "--no-shared-durability-log"});
    assert(ParseArgs(disabled).shared_durability_log_for_new_tables == false);
    assert(!ParseArgs(flags).shared_durability_log_for_new_tables.has_value());
    for (const std::string_view flag : {"", "--shared-durability-log", "--no-shared-durability-log"}) {
        auto argv = flags;
        if (!flag.empty()) argv.emplace_back(flag);
        if (flag == "--shared-durability-log") argv.insert(argv.end(), {"--shared-durability-segment-bytes", "1048576"});
        const auto report = Run(ParseArgs(argv));
        const std::string expected = flag == "--no-shared-durability-log" ? "native-wal" : "shared-durability-log";
        assert(report.wal_durability_path == expected);
        assert(RenderJsonReport(report).find("\"wal_durability_path\":\"" + expected + '"') != std::string::npos);
    }
}

void TestIdleClientsNoteWhenRequestsLessThanClients() {
    const auto report = chunkdb::server_bench::Run(chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kSpawn,
        .host = "127.0.0.1",
        .port = 0,
        .clients = 8,
        .pipeline = 1,
        .requests = 3,
        .tests = {chunkdb::server_bench::Scenario::kPing},
        .keyspace = 64,
        .seed = 2026,
        .output_mode = chunkdb::server_bench::OutputMode::kHuman,
        .log_level = chunkdb::LogLevel::kWarn,
    });

    assert(report.requested_clients == 8);
    assert(report.active_clients < report.requested_clients);
    assert(report.results.size() == 1);
    assert(report.results.front().completed_requests == 3);

    const std::string human = chunkdb::server_bench::RenderHumanReport(report);
    assert(human.find("requested_clients=8") != std::string::npos);
    assert(human.find("active_clients=3") != std::string::npos);
    assert(human.find("some clients were idle due to requests distribution") != std::string::npos);

    const std::string json = chunkdb::server_bench::RenderJsonReport(report);
    assert(json.find("\"requested_clients\":8") != std::string::npos);
    assert(json.find("\"active_clients\":3") != std::string::npos);
}

// With a user the bench logs in with SCRAM-SHA-256 and checks the server's
// signature; a wrong password, or no user, ends the run.
void TestExternalModeLogsIn() {
    ExternalServerHarness harness(
        "login",
        chunkdb::GeometryConfig{
            .large_chunk_width_chunks = 8,
            .large_chunk_height_chunks = 8,
            .chunk_width_blocks = 16,
            .chunk_height_blocks = 16,
            .block_bits = 16,
        },
        "bench-password");
    auto args = chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kExternal,
        .host = "127.0.0.1",
        .port = harness.port,
        .clients = 2,
        .pipeline = 2,
        .requests = 40,
        .tests = {chunkdb::server_bench::Scenario::kPing},
        .keyspace = 64,
        .seed = 11,
        .output_mode = chunkdb::server_bench::OutputMode::kHuman,
        .log_level = chunkdb::LogLevel::kWarn,
        .user = "bench",
        .password = "bench-password",
        .io_timeout_ms = 30000,
    };
    const auto report = chunkdb::server_bench::Run(args);
    assert(report.results.size() == 1);
    assert(report.results.front().completed_requests == 40);
    assert(report.io_timeout_ms == 30000);

    for (const auto& [user, password] : {std::pair<std::string, std::string>{"bench", "wrong"},
                                         std::pair<std::string, std::string>{"", ""}}) {
        args.user = user;
        args.password = password;
        bool threw = false;
        try {
            (void)chunkdb::server_bench::Run(args);
        } catch (const std::runtime_error&) {
            threw = true;
        }
        assert(threw);
    }
}

// Spawn mode with a user starts a server that requires logins, with that
// user as its first administrator.
void TestSpawnModeWithUser() {
    const auto report = chunkdb::server_bench::Run(chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kSpawn,
        .host = "127.0.0.1",
        .port = 0,
        .clients = 2,
        .pipeline = 1,
        .requests = 60,
        .tests = {chunkdb::server_bench::Scenario::kSet},
        .keyspace = 64,
        .seed = 19,
        .output_mode = chunkdb::server_bench::OutputMode::kHuman,
        .log_level = chunkdb::LogLevel::kWarn,
        .user = "bench",
        .password = "bench-password",
        .io_timeout_ms = 30000,
    });
    assert(report.spawned_server);
    assert(report.results.size() == 1);
    assert(report.results.front().completed_requests == 60);
    assert(report.io_timeout_ms == 30000);
}

// --failed-logins N needs --user; its clients log in with a wrong password
// beside the measured clients, at least once each, and are reported. Five
// failures ban the bench's address on the spawned server, so the second
// scenario starts once that ban has ended.
void TestFailedLoginClients() {
    const auto parsed = chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--user", "bench", "--failed-logins", "3"});
    assert(parsed.failed_logins == 3U);
    for (const std::vector<std::string>& refused : {
             std::vector<std::string>{"chunkdb_server_bench", "--failed-logins", "2"},
             std::vector<std::string>{"chunkdb_server_bench", "--user", "bench", "--failed-logins", "0"},
             std::vector<std::string>{"chunkdb_server_bench", "--user", "bench", "--failed-logins", "1",
                                      "--tests", "takeover", "--clients", "1"}}) {
        bool threw = false;
        try { (void)chunkdb::server_bench::ParseArgs(refused); } catch (const std::invalid_argument&) { threw = true; }
        assert(threw);
    }
    assert(chunkdb::server_bench::UsageText().find("--failed-logins") != std::string::npos);
    auto args = chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kSpawn,
        .host = "127.0.0.1",
        .port = 0,
        .clients = 2,
        .pipeline = 1,
        .requests = 200,
        .tests = {chunkdb::server_bench::Scenario::kSet, chunkdb::server_bench::Scenario::kPing},
        .keyspace = 64,
        .seed = 23,
        .output_mode = chunkdb::server_bench::OutputMode::kJson,
        .log_level = chunkdb::LogLevel::kWarn,
        .user = "bench",
        .password = "bench-password",
        .io_timeout_ms = 30000,
    };
    args.failed_logins = 5U;
    const auto report = chunkdb::server_bench::Run(args);
    assert(report.failed_login_clients == 5U && report.results.size() == 2U);
    for (const auto& result : report.results) assert(result.completed_requests == 200U && result.failed_logins >= 5U);
    const auto json = chunkdb::server_bench::RenderJsonReport(report);
    assert(json.find("\"failed_login_clients\":5,") != std::string::npos);
    assert(json.find("\"failed_logins\":") != std::string::npos);
    assert(chunkdb::server_bench::RenderHumanReport(report).find("Failed logins: ") != std::string::npos);
    const auto plain = chunkdb::server_bench::RenderJsonReport(chunkdb::server_bench::BenchmarkReport{});
    assert(plain.find("failed_login") == std::string::npos);
}

// Idle connections log in before each scenario and stay open beside the measured clients.
void TestIdleConnections() {
    assert(chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--idle-connections", "7"}).idle_connections == 7U);
    for (const std::vector<std::string>& refused : {
             std::vector<std::string>{"chunkdb_server_bench", "--idle-connections", "0"},
             std::vector<std::string>{"chunkdb_server_bench", "--idle-connections", "1", "--tests", "takeover", "--clients", "1"}}) {
        bool threw = false;
        try { (void)chunkdb::server_bench::ParseArgs(refused); } catch (const std::invalid_argument&) { threw = true; }
        assert(threw);
    }
    assert(chunkdb::server_bench::UsageText().find("--idle-connections") != std::string::npos);
    auto args = chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kSpawn,
        .host = "127.0.0.1",
        .port = 0,
        .clients = 2,
        .pipeline = 4,
        .requests = 120,
        .tests = {chunkdb::server_bench::Scenario::kPing, chunkdb::server_bench::Scenario::kSet},
        .keyspace = 64,
        .seed = 29,
        .output_mode = chunkdb::server_bench::OutputMode::kJson,
        .log_level = chunkdb::LogLevel::kWarn,
    };
    args.idle_connections = 32U;
    const auto report = chunkdb::server_bench::Run(args);
    assert(report.idle_connections == 32U && report.results.size() == 2U);
    for (const auto& result : report.results) assert(result.completed_requests == 120U);
    assert(chunkdb::server_bench::RenderJsonReport(report).find("\"idle_connections\":32,") != std::string::npos);
    assert(chunkdb::server_bench::RenderHumanReport(report).find("idle_connections=32\n") != std::string::npos);
    assert(chunkdb::server_bench::RenderJsonReport(chunkdb::server_bench::BenchmarkReport{}).find("idle_connections") ==
           std::string::npos);
}

void TestParseArgsGridScenariosAndDurability() {
    const auto args = chunkdb::server_bench::ParseArgs({
        "chunkdb_server_bench",
        "--tests", "world,canvas,simulation",
        "--durability-mode", "fsync-wal",
        "--server-workers", "16",
    });
    assert(args.tests.size() == 3);
    assert(args.tests[0] == chunkdb::server_bench::Scenario::kWorld);
    assert(args.tests[1] == chunkdb::server_bench::Scenario::kCanvas);
    assert(args.tests[2] == chunkdb::server_bench::Scenario::kSimulation);
    assert(args.durability_mode == "fsync-wal");
    assert(args.server_workers == 16);

    bool threw = false;
    try {
        (void)chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--durability-mode", "fast"});
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    assert(threw);
}

// The grid scenarios fill their region and validate every reply, on a
// geometry whose chunk payload and presence bitmap both end mid-byte (3x3
// blocks of 5 bits), so chunk states of the wrong size would be refused.
void TestGridScenariosAgainstPaddedGeometry() {
    ExternalServerHarness harness(
        "grid",
        chunkdb::GeometryConfig{
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 3,
            .chunk_height_blocks = 3,
            .block_bits = 5,
        });
    const auto report = chunkdb::server_bench::Run(chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kExternal,
        .host = "127.0.0.1",
        .port = harness.port,
        .clients = 3,
        .pipeline = 2,
        .requests = 600,
        .tests = {
            chunkdb::server_bench::Scenario::kWorld,
            chunkdb::server_bench::Scenario::kCanvas,
            chunkdb::server_bench::Scenario::kSimulation,
        },
        .keyspace = 12,
        .seed = 5,
        .output_mode = chunkdb::server_bench::OutputMode::kHuman,
        .log_level = chunkdb::LogLevel::kWarn,
        .watch_table = "default",
    });
    assert(report.results.size() == 3);
    assert(report.durability_mode.empty());
    for (const auto& result : report.results) {
        assert(result.completed_requests == 600);
    }
    assert(report.chunk_width_blocks == 3 && report.chunk_height_blocks == 3);
    const auto count = [](const auto& result, const std::string& kind) {
        for (const auto& [name, requests] : result.request_mix) if (name == kind) return requests;
        throw std::runtime_error("request kind missing");
    };
    const auto& world = report.results[0];
    assert(count(world, "get_area") == 12);
    assert(count(world, "set_chunk") == 12);
    assert(count(world, "get_block") == 120);
    assert(count(world, "set_block") == 456);
    assert(world.completed_blocks == 576 + (12 + world.returned_area_chunks) * 9);
    const auto& canvas = report.results[1];
    assert(count(canvas, "get_area") == 30 && count(canvas, "set_block") == 570);
    assert(canvas.returned_area_chunks == 30 * 16);
    assert(canvas.completed_blocks == 570 + 30 * 16 * 9);
    assert(report.results[2].completed_blocks == 600 * 9);
    assert(count(report.results[2], "get_chunk") == 300);
    assert(count(report.results[2], "set_chunk") == 300);
    assert(report.results[0].name == "world");
    assert(report.results[1].name == "canvas");
    assert(report.results[2].name == "simulation");
}

void TestChunkFormsRetainDescribedStableColumnId() {
    ExternalServerHarness harness("stable-column", chunkdb::GeometryConfig{
        .large_chunk_width_chunks = 2, .large_chunk_height_chunks = 2,
        .chunk_width_blocks = 3, .chunk_height_blocks = 3, .block_bits = 5});
    chunkdb::SessionState session;
    assert(harness.engine->Execute(session, "HELLO 3\n").starts_with('%'));
    for (const auto statement : {"ALTER TABLE default ADD COLUMN next bits(5)",
             "ALTER TABLE default DROP COLUMN bits", "ALTER TABLE default RENAME COLUMN next TO bits"})
        assert(harness.engine->Execute(session, std::string(statement) + "\n") == "+OK\r\n");
    const auto info = harness.catalog->Require("default")->Info();
    assert(info.schema.version == 4U && info.schema.columns.size() == 1U && info.schema.columns[0].id == 2U);
    const auto report = chunkdb::server_bench::Run(chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kExternal, .host = "127.0.0.1", .port = harness.port,
        .clients = 1, .pipeline = 1, .requests = 4, .tests = {chunkdb::server_bench::Scenario::kSimulation},
        .keyspace = 3, .seed = 5, .log_level = chunkdb::LogLevel::kWarn});
    assert(report.results.size() == 1U && report.results[0].completed_requests == 4U);
    const auto reply = harness.engine->Execute(session, "GET CHUNK 0 0 FROM default\n");
    assert(reply.starts_with('$'));
    const auto header_end = reply.find("\r\n");
    const auto length = std::stoull(reply.substr(1U, header_end - 1U));
    const auto form = chunkdb::ParseChunkFormSections(
        {reinterpret_cast<const std::uint8_t*>(reply.data() + header_end + 2U), length}, length,
        chunkdb::ChunkFormReadMode::kRead);
    assert(form.header.schema_version == info.schema.version && form.header.chunk_version != 0U &&
        form.header.commit_time_ms != 0U && form.header.flags == 0U);
    const auto columns = chunkdb::ParseChunkFormBlockColumns(form, 9U);
    assert(columns.size() == 1U && columns[0].column_id == 2U && columns[0].width_bits == 5U);
    assert(columns[0].values.size() == 6U && columns[0].values.back() == 3U);
    const auto json = chunkdb::server_bench::RenderJsonReport(report);
    assert(json.find("\"completed_requests\":4") != std::string::npos);
}

// Eleven requests split 6/5 between clients: each begins with its area read,
// so the observed mix is not the nominal long-run percentage. A 1x1 region
// clips each canvas viewport to one 3x3 chunk, rather than sixteen chunks.
void TestShortGridMixAndClippedAreas() {
    ExternalServerHarness harness("short-grid", chunkdb::GeometryConfig{
        .large_chunk_width_chunks = 2, .large_chunk_height_chunks = 2,
        .chunk_width_blocks = 3, .chunk_height_blocks = 3, .block_bits = 5});
    auto args = chunkdb::server_bench::Args{};
    args.host = "127.0.0.1";
    args.port = harness.port;
    args.clients = 2;
    args.requests = 11;
    args.keyspace = 3;
    args.tests = {chunkdb::server_bench::Scenario::kCanvas, chunkdb::server_bench::Scenario::kSimulation};
    args.log_level = chunkdb::LogLevel::kWarn;
    const auto report = chunkdb::server_bench::Run(args);
    const auto& canvas = report.results[0];
    assert(canvas.returned_area_chunks == 2);
    assert(canvas.completed_blocks == 9 + 2 * 9);
    assert(canvas.blocks_per_request == 27.0 / 11.0);
    assert(canvas.request_mix[1].second == 9 && canvas.request_mix[5].second == 2);
    const auto& simulation = report.results[1];
    assert(simulation.completed_blocks == 11 * 9);
    assert(simulation.request_mix[3].second == 5 && simulation.request_mix[4].second == 6);
    assert(!report.source_commit.empty() && !report.build_type.empty());
    assert(report.benchmark_source_sha256.size() == 64);
    const auto json = chunkdb::server_bench::RenderJsonReport(report);
    assert(json.find("\"completed_blocks\":27") != std::string::npos);
    assert(json.find("\"request_mix\":{") != std::string::npos);
    assert(json.find("\"source_commit\":") != std::string::npos);
}

// The standalone chunk-read workload uses chunk coordinates over keyspace,
// without a prefill. Both unwritten NULLs and written forms count as reads.
void TestChunkReadsCoverNullAndForms() {
    ExternalServerHarness harness("chunk-null");
    chunkdb::SessionState session;
    assert(harness.engine->Execute(session, "HELLO 3\n").rfind("%15\r\n", 0) == 0);
    assert(harness.engine->Execute(session, "GET CHUNK 0 0 FROM default\n") == "_\r\n");
    const chunkdb::server_bench::Args args{
        .server_mode = chunkdb::server_bench::ServerMode::kExternal,
        .host = "127.0.0.1",
        .port = harness.port,
        .clients = 2,
        .pipeline = 3,
        .requests = 12,
        .tests = {chunkdb::server_bench::Scenario::kChunkGetState},
        .keyspace = 1,
        .seed = 5,
        .log_level = chunkdb::LogLevel::kWarn,
    };
    const auto empty = chunkdb::server_bench::Run(args);
    assert(empty.results.size() == 1);
    assert(empty.results[0].completed_requests == args.requests);
    assert(empty.results[0].completed_blocks == args.requests * 16 * 16);
    assert(empty.results[0].request_mix[4].second == args.requests);
    // Reads leave the chunk unwritten; no preparation writes are introduced.
    assert(harness.engine->Execute(session, "GET CHUNK 0 0 FROM default\n") == "_\r\n");
    assert(harness.engine->Execute(session, "SET BLOCK 0 0 IN default bits = b'0000000000000001'\n")[0] == ':');
    assert(harness.engine->Execute(session, "GET CHUNK 0 0 FROM default\n")[0] == '$');
    const auto written = chunkdb::server_bench::Run(args);
    assert(written.results.size() == 1);
    assert(written.results[0].completed_requests == args.requests);
    assert(written.results[0].completed_blocks == args.requests * 16 * 16);
    assert(written.results[0].request_mix[4].second == args.requests);
}

void TestSpawnModeReportsDurability() {
    const auto report = chunkdb::server_bench::Run(chunkdb::server_bench::Args{
        .server_mode = chunkdb::server_bench::ServerMode::kSpawn,
        .host = "127.0.0.1",
        .port = 0,
        .clients = 2,
        .pipeline = 1,
        .requests = 120,
        .tests = {chunkdb::server_bench::Scenario::kWorld},
        .keyspace = 64,
        .seed = 3,
        .output_mode = chunkdb::server_bench::OutputMode::kJson,
        .log_level = chunkdb::LogLevel::kWarn,
        .durability_mode = "fsync-checkpoint",
    });
    assert(report.durability_mode == "fsync-checkpoint");
    assert(chunkdb::server_bench::RenderHumanReport(report).find("durability_mode=fsync-checkpoint") !=
           std::string::npos);
    assert(chunkdb::server_bench::RenderJsonReport(report).find("\"durability_mode\":\"fsync-checkpoint\"") !=
           std::string::npos);
}

void TestSpawnedRelaxedCheckpointDefaults() {
    using namespace chunkdb::server_bench;
    auto args = ParseArgs({"bench", "--server-mode", "spawn", "--port", "0", "--clients", "1",
        "--tests", "set", "--keyspace", "1", "--requests", "800", "--system-stats"});
    const auto engine_counter = [](const BenchmarkReport& report, std::string_view name) {
        for (const auto& [key, value] : report.results.at(0).system_stats)
            if (key == name) return std::stod(value);
        throw std::logic_error("missing benchmark counter " + std::string(name));
    };
    const auto deferred = Run(args);
    assert(deferred.background_relaxed_checkpoints);
    assert(engine_counter(deferred, "engine_inline_checkpoint_s") == 0.0);

    // One client alternates two values on one block. This crosses the
    // 768-update trigger and makes the opt-out checkpoint before replying.
    args.foreground_relaxed_checkpoints = true;
    const auto foreground = Run(args);
    assert(!foreground.background_relaxed_checkpoints);
    assert(engine_counter(foreground, "engine_checkpoints") >= 1.0);
    assert(engine_counter(foreground, "engine_background_checkpoints") == 0.0);
    assert(engine_counter(foreground, "engine_inline_checkpoint_s") > 0.0);
}

void TestSystemSamplerGaps() {
    using Clock = std::chrono::steady_clock;
    using std::chrono::milliseconds;
    const Clock::time_point started{};
    chunkdb::server_bench::SystemSamplerGaps gaps(started);
    gaps.Observe(started + milliseconds(120));  // Late first wake-up.
    assert(gaps.max_gap_ms() == 120.0 && gaps.gaps_over_100ms() == 1U);
    gaps.Observe(started + milliseconds(220));  // Exactly 100 ms.
    assert(gaps.max_gap_ms() == 120.0 && gaps.gaps_over_100ms() == 1U);
    gaps.Observe(started + milliseconds(470));  // Stop before the sampler wakes again.
    assert(gaps.max_gap_ms() == 250.0 && gaps.gaps_over_100ms() == 2U);
}

void TestSystemStatsMatchThreadLifetimes() {
    chunkdb::server_bench::SystemSample start;
    chunkdb::server_bench::SystemSample end;
    end.at = start.at + std::chrono::seconds(2);
    start.threads = {
        {"41", {.cpu_s = 4.0, .runqueue_s = 2.0, .blkio_s = 1.0, .start_ticks = 100U, .maintenance = true}},
        {"42", {.cpu_s = 2.0, .runqueue_s = 1.0, .blkio_s = 1.0, .start_ticks = 110U, .maintenance = true}},
        {"44", {.cpu_s = 1.0, .runqueue_s = 0.0, .blkio_s = 0.0, .start_ticks = 120U}},
    };
    end.threads = {
        {"41", {.cpu_s = 0.1, .start_ticks = 200U, .maintenance = true}},
        {"42", {.cpu_s = 2.5, .runqueue_s = 1.25, .blkio_s = 1.25, .start_ticks = 110U, .maintenance = true}},
        {"43", {.cpu_s = 0.1, .start_ticks = 200U}},
        {"44", {.cpu_s = 2.0, .runqueue_s = 0.0, .blkio_s = 0.0, .start_ticks = 120U}},
    };
    const auto stats = chunkdb::server_bench::SystemStatsBetween(start, end);
    const std::vector<std::pair<std::string, std::string>> expected{
        {"window_s", "2.000000"}, {"threads_measured", "2"}, {"threads_cpu_s", "1.500000"},
        {"threads_runqueue_s", "0.250000"}, {"threads_off_cpu_s", "2.250000"}, {"threads_blkio_s", "0.250000"},
        {"maintenance_threads_measured", "1"}, {"maintenance_threads_cpu_s", "0.500000"},
        {"maintenance_threads_runqueue_s", "0.250000"},
    };
    assert(stats == expected);
}

void TestSystemStatsWalWritesPerFlush() {
    using chunkdb::server_bench::SystemSample;
    using chunkdb::server_bench::SystemStatsBetween;
    SystemSample start;
    SystemSample end;
    const auto ratio = [&](std::string_view key) {
        for (const auto& [name, value] : SystemStatsBetween(start, end, 3880U)) {
            if (name == key) return value;
        }
        return std::string{};
    };
    assert(ratio("engine_wal_writes_per_flush").empty());
    assert(ratio("engine_wal_changed_writes_per_sync").empty());
    start.engine.emplace().wal_batch_flushes = 20000U;
    end.engine.emplace().wal_batch_flushes = 20000U;
    assert(ratio("engine_wal_writes_per_flush").empty());
    end.engine->wal_batch_flushes += 3597U;
    assert(ratio("engine_wal_writes_per_flush") == "1.079");
    start.engine->wal_batch_syncs = end.engine->wal_batch_syncs = 12U;
    start.engine->wal_batch_synced_updates = end.engine->wal_batch_synced_updates = 13U;
    assert(ratio("engine_wal_changed_writes_per_sync").empty());
    end.engine->wal_batch_syncs += 2U;
    end.engine->wal_batch_synced_updates += 9U;
    assert(ratio("engine_wal_changed_writes_per_sync") == "4.500");
}

void TestNoOpWritesDoNotInflateWalSharing() {
    using namespace chunkdb::server_bench;
    const std::vector<std::string> flags{"bench", "--server-mode", "spawn", "--port", "0", "--tests", "world",
        "--durability-mode", "fsync-wal", "--chunk-blocks", "1", "--keyspace", "1",
        "--clients", "16", "--server-workers", "16", "--requests", "48", "--system-stats", "--wal-durability-timing"};
    // The fill seeds a zero block. Each client reads twice and then writes the
    // same nonzero value to that block. Only the first write stages a mutation.
    for (const bool shared : {false, true}) {
        auto argv = flags;
        argv.push_back(shared ? "--shared-durability-log" : "--no-shared-durability-log");
        const auto report = Run(ParseArgs(argv));
        assert(report.results.size() == 1U && report.results.front().completed_requests == 48U);
        const auto& stats = report.results.front().system_stats;
        const auto value = [&](std::string_view key) -> const std::string& {
            const auto it = std::find_if(stats.begin(), stats.end(), [&](const auto& entry) { return entry.first == key; });
            assert(it != stats.end());
            return it->second;
        };
        assert(value("engine_wal_batch_flushes") == "1");
        assert(value("engine_wal_writes_per_flush") == "16.000");
        assert(value("engine_wal_batch_syncs") == "1");
        assert(value("engine_wal_batch_synced_updates") == "1");
        assert(value("engine_wal_changed_writes_per_sync") == "1.000");
        assert(value("engine_wal_durability_sync_calls") == "1");
        assert(std::stod(value("engine_wal_durability_sync_s")) >= 0.0);
        assert(value("engine_wal_shared_groups") == (shared ? "1" : "0"));
        assert(value("engine_wal_shared_group_writes") == (shared ? "1" : "0"));
        const auto log_bytes = std::stoull(value("engine_wal_shared_log_bytes"));
        const auto frame_bytes = std::stoull(value("engine_wal_shared_native_frame_bytes"));
        if (shared) assert(log_bytes > frame_bytes && frame_bytes > 0U);
        else assert(log_bytes == 0U && frame_bytes == 0U);
        assert(std::stod(value("engine_wal_shared_queue_wait_s")) >= 0.0);
    }
}

// --system-stats adds window counters and server close time alongside the
// per-scenario --report-cpu fields when both flags are enabled.
void TestSystemStats() {
    assert(!chunkdb::server_bench::ParseArgs({"bench"}).system_stats);
    assert(chunkdb::server_bench::ParseArgs({"bench", "--system-stats"}).system_stats);
    chunkdb::server_bench::Args args{
        .server_mode = chunkdb::server_bench::ServerMode::kSpawn,
        .host = "127.0.0.1",
        .port = 0,
        .clients = 2,
        .pipeline = 1,
        .requests = 200,
        .tests = {chunkdb::server_bench::Scenario::kWorld},
        .keyspace = 64,
        .seed = 3,
        .output_mode = chunkdb::server_bench::OutputMode::kJson,
        .log_level = chunkdb::LogLevel::kWarn,
    };
    args.system_stats = true;
    args.report_cpu = true;
    args.durability_mode = "fsync-wal";
    const auto report = chunkdb::server_bench::Run(args);
    assert(report.results.size() == 1U && report.server_close_s && *report.server_close_s >= 0.0);
    const auto& stats = report.results[0].system_stats;
    auto value = [&](const std::string& name) -> std::optional<std::string> {
        for (const auto& [key, number] : stats)
            if (key == name) return number;
        return std::nullopt;
    };
    for (const char* name : {"window_s", "engine_checkpoints", "engine_version_clock_extensions",
                             "engine_version_clock_wait_s", "sampler_max_gap_ms", "requests_over_100ms",
                             "requests_over_100ms_s", "engine_wal_batch_flushes", "engine_wal_writes_per_flush",
                             "engine_inline_checkpoint_s", "engine_background_checkpoint_attempts",
                             "engine_background_checkpoint_s", "engine_checkpoint_publish_wait_s",
                             "engine_wal_batch_flush_s", "engine_wal_batch_append_s"})
        assert(value(name));
    assert(!value("engine_wal_durability_sync_calls"));
    std::size_t completed_writes = 0U;
    for (const auto& [request, count] : report.results[0].request_mix) {
        if (request == "set_block" || request == "set_chunk") completed_writes += count;
    }
    const auto flushes = std::stod(*value("engine_wal_batch_flushes"));
    const auto ratio = *value("engine_wal_writes_per_flush");
    assert(completed_writes > 0U && flushes > 0.0);
    assert(std::abs(std::stod(ratio) - static_cast<double>(completed_writes) / flushes) < 0.00051);
#ifndef _WIN32
    assert(value("process_cpu_user_s") && value("process_voluntary_switches") && value("process_max_rss_kib_end"));
#endif
#ifdef __linux__
    assert(value("machine_cpu_iowait_s") && value("threads_cpu_s") && value("threads_off_cpu_s"));
    assert(value("maintenance_threads_measured") && value("maintenance_threads_cpu_s"));
#endif
    for (const auto& [key, number] : stats) assert(!key.empty() && !number.empty() && number.find_first_not_of("-0123456789.") == std::string::npos);
    const auto json = chunkdb::server_bench::RenderJsonReport(report);
    assert(json.find("\"system\":{\"window_s\":") != std::string::npos);
    assert(json.find("\"engine_wal_writes_per_flush\":" + ratio) != std::string::npos);
    assert(json.find("\"server_close_s\":") != std::string::npos);
    assert(json.find("},\"cpu_s\":") != std::string::npos);
    const auto human = chunkdb::server_bench::RenderHumanReport(report);
    assert(human.find("System: window_s=") != std::string::npos);
    assert(human.find("engine_wal_writes_per_flush=" + ratio) != std::string::npos);
    assert(human.find("report_only server_close_s=") != std::string::npos);
    assert(human.find("CPU: process_s=") != std::string::npos);

    args.system_stats = false;
    args.report_cpu = false;
    const auto plain = chunkdb::server_bench::Run(args);
    assert(!plain.server_close_s && plain.results[0].system_stats.empty());
    assert(chunkdb::server_bench::RenderJsonReport(plain).find("\"system\"") == std::string::npos);
}

}  // namespace

// Every scenario runs against a spawned server; the retired protocol 2
// scenarios are unknown.
// --watch takes a count of watches and slots; slot watches acknowledge what
// they read and drop their slots, and the report names the watches.
void TestWatchCountAndSlots() {
    const auto one = chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--watch", "default"});
    assert(one.watch_table == "default" && one.watch_count == 1 && !one.watch_slots);
    const auto many = chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--watch", "default:100:slots"});
    assert(many.watch_table == "default" && many.watch_count == 100 && many.watch_slots);
    const auto slot = chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--watch", "world:slots"});
    assert(slot.watch_table == "world" && slot.watch_count == 1 && slot.watch_slots);
    for (const auto* invalid : {"default:0", "default:x", "default:", ":2", "default:2:slot"}) {
        bool threw = false;
        try {
            (void)chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--watch", invalid});
        } catch (const std::invalid_argument&) {
            threw = true;
        }
        assert(threw);
    }

    {
        // Clients cannot reach port 0 of an external server.
        bool threw = false;
        try {
            (void)chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--port", "0"});
        } catch (const std::invalid_argument& error) {
            threw = std::string(error.what()).find("--server-mode spawn") != std::string::npos;
        }
        assert(threw);
    }

    auto run = chunkdb::server_bench::ParseArgs({
        "chunkdb_server_bench", "--server-mode", "spawn", "--port", "0",
        "--clients", "2", "--requests", "300", "--tests", "canvas,simulation", "--keyspace", "64",
        "--log-level", "warn", "--watch", "default:3:slots",
    });
    const auto report = chunkdb::server_bench::Run(run);
    assert(report.watch == "default:3:slots");
    assert(report.results.size() == 2);
    for (const auto& result : report.results) assert(result.completed_requests == 300);
    assert(chunkdb::server_bench::RenderHumanReport(report).find("watch=default:3:slots\n") != std::string::npos);
    assert(chunkdb::server_bench::RenderJsonReport(report).find("\"watch\":\"default:3:slots\"") != std::string::npos);

    // Slot watches persist each watch mode's filters and read what it selects.
    for (const auto mode : {"ordinary", "progress", "filtered", "chunks"}) {
        auto args = chunkdb::server_bench::ParseArgs({"bench", "--watch", "default:2:slots", "--watch-mode", mode});
        args.server_mode = chunkdb::server_bench::ServerMode::kSpawn;
        args.port = 0; args.clients = 1; args.requests = 10; args.keyspace = 16;
        args.tests = {chunkdb::server_bench::Scenario::kSimulation};
        args.log_level = chunkdb::LogLevel::kWarn;
        const auto slots = chunkdb::server_bench::Run(args);
        assert(slots.watch == "default:2:slots");
        const auto& result = slots.results.front();
        assert(result.completed_requests == 10U);
        if (std::string(mode) == "progress") { assert(result.watch_progress >= 2U); assert(result.watch_changes == 0U); }
        else if (std::string(mode) == "chunks") assert(result.watch_chunks >= 2U);
        else assert(result.watch_changes >= 2U);
    }
}

void TestCpuCounterDeltas() {
    using chunkdb::server_bench::detail::CpuCounterDelta;
    const std::optional<double> cpu_start{2.0}, cpu_end{2.5};
    const std::optional<std::uint64_t> switches_start{20U}, switches_end{25U};
    assert(CpuCounterDelta(cpu_start, cpu_end) == 0.5);
    assert(CpuCounterDelta(std::optional<double>{0.0}, cpu_end) == 2.5);
    assert(CpuCounterDelta(std::optional<double>{}, cpu_end) == 0.0);
    assert(CpuCounterDelta(cpu_start, std::optional<double>{}) == 0.0);
    assert(CpuCounterDelta(cpu_end, cpu_start) == 0.0);
    assert(CpuCounterDelta(switches_start, switches_end) == 5U);
    assert(CpuCounterDelta(std::optional<std::uint64_t>{}, switches_end) == 0U);
    assert(CpuCounterDelta(switches_start, std::optional<std::uint64_t>{}) == 0U);
    assert(CpuCounterDelta(switches_end, switches_start) == 0U);
}

// --watch-delivery measure reports each watch; strict stays the default and
// keeps the report unchanged.
void TestWatchDeliveryMeasure() {
    const auto strict = chunkdb::server_bench::ParseArgs({"bench", "--watch", "default"});
    assert(strict.watch_delivery == "strict" && strict.slot_create_timeout_ms == 600000U);
    const auto measure = chunkdb::server_bench::ParseArgs({"bench", "--watch", "default:2:slots",
        "--watch-delivery", "measure", "--slot-create-timeout-ms", "1000"});
    assert(measure.watch_delivery == "measure" && measure.slot_create_timeout_ms == 1000U);
    for (const auto& invalid : std::vector<std::vector<std::string>>{
             {"bench", "--watch", "default", "--watch-delivery", "lenient"},
             {"bench", "--watch-delivery", "measure"},
             {"bench", "--watch", "default", "--slot-create-timeout-ms", "0"},
             {"bench", "--watch", "default", "--slot-create-timeout-ms", "x"}}) {
        bool threw = false;
        try { (void)chunkdb::server_bench::ParseArgs(invalid); }
        catch (const std::invalid_argument&) { threw = true; }
        assert(threw);
    }

    for (const bool slots : {false, true}) {
        auto args = chunkdb::server_bench::ParseArgs({"bench", "--watch", slots ? "default:2:slots" : "default:3",
            "--watch-delivery", "measure", "--report-cpu"});
        assert(args.report_cpu);
        args.system_stats = slots;
        args.server_mode = chunkdb::server_bench::ServerMode::kSpawn;
        args.port = 0; args.clients = 2; args.requests = 200; args.keyspace = 64;
        args.tests = {chunkdb::server_bench::Scenario::kCanvas, chunkdb::server_bench::Scenario::kSimulation};
        args.log_level = chunkdb::LogLevel::kWarn;
        const auto report = chunkdb::server_bench::Run(args);
        for (const auto& result : report.results) {
            assert(result.completed_requests == 200U && result.throughput_req_s > 0.0 && result.throughput_blocks_s > 0.0);
            assert(result.watchers.size() == (slots ? 2U : 3U));
            std::size_t changes = 0;
            for (std::size_t i = 0; i < result.watchers.size(); ++i) {
                const auto& watcher = result.watchers[i];
                assert(watcher.index == i && watcher.slot == slots);
                assert(watcher.events == watcher.changes + watcher.chunks + watcher.progress + watcher.other + watcher.resyncs);
                assert(watcher.changes + watcher.resyncs > 0U && watcher.bytes > 0U);
                assert((watcher.slot_create_ms > 0.0) == slots && watcher.catch_up_s >= 0.0);
                assert(watcher.delivery_stats.empty() == !slots);
                if (slots) {
                    const auto stat = [&](std::string_view name) -> std::uint64_t {
                        const auto it = std::find_if(watcher.delivery_stats.begin(), watcher.delivery_stats.end(),
                            [&](const auto& entry) { return entry.first == name; });
                        assert(it != watcher.delivery_stats.end());
                        return it->second;
                    };
                    assert(stat("turns") > 0U && stat("steps") >= stat("turns"));
                    assert(stat("writes") > 0U && stat("offered_frames") >= stat("writes"));
                    assert(stat("drain_writes") <= stat("writes"));
                    assert(stat("written_bytes") >= watcher.bytes);
                }
                changes += watcher.changes;
            }
            assert(changes == result.watch_changes);
        }
        const auto json = chunkdb::server_bench::RenderJsonReport(report);
        assert(json.find("\"watch_delivery\":\"measure\"") != std::string::npos);
        assert(json.find("\"watchers\":[{\"index\":0,\"slot\":" + std::string(slots ? "true" : "false")) != std::string::npos);
        assert(json.find("\"lag_revisions_at_end\":") != std::string::npos);
        assert(json.find("\"commit_lag_p99_ms\":") != std::string::npos);
        assert((json.find("\"delivery\":{") != std::string::npos) == slots);
        for (const auto& result : report.results) {
            assert(result.cpu_s >= 0.0 && result.client_cpu_s >= 0.0 && result.watch_cpu_s >= 0.0);
#ifdef __linux__
            assert(result.cpu_s > 0.0 && result.client_cpu_s > 0.0 && result.watch_cpu_s > 0.0);
#endif
#ifdef _WIN32
            assert(result.context_switches == 0U);
#endif
        }
        for (const auto* field : {",\"cpu_s\":", ",\"client_cpu_s\":", ",\"watch_cpu_s\":", ",\"context_switches\":"}) {
            const auto first = json.find(field);
            assert(first != std::string::npos && json.find(field, first + 1U) != std::string::npos);
        }
        assert(chunkdb::server_bench::RenderHumanReport(report).find("CPU: process_s=") != std::string::npos);
        assert(chunkdb::server_bench::RenderHumanReport(report).find(slots ? "Watcher 1 slot: events=" : "Watcher 2: events=") !=
               std::string::npos);
    }

    auto plain = chunkdb::server_bench::ParseArgs({"bench", "--watch", "default"});
    plain.server_mode = chunkdb::server_bench::ServerMode::kSpawn;
    plain.port = 0; plain.clients = 1; plain.requests = 20; plain.keyspace = 16;
    plain.tests = {chunkdb::server_bench::Scenario::kSimulation};
    plain.log_level = chunkdb::LogLevel::kWarn;
    const auto report = chunkdb::server_bench::Run(plain);
    const auto& result = report.results.front();
    assert(result.cpu_s == 0.0 && result.client_cpu_s == 0.0 && result.watch_cpu_s == 0.0 && result.context_switches == 0U);
    const auto json = chunkdb::server_bench::RenderJsonReport(report);
    assert(json.find("watchers") == std::string::npos && json.find("watch_delivery") == std::string::npos);
    assert(json.find("cpu_s") == std::string::npos && json.find("context_switches") == std::string::npos);
    assert(chunkdb::server_bench::RenderHumanReport(report).find("CPU:") == std::string::npos);
    assert(chunkdb::server_bench::RenderHumanReport(report).find("Watcher") == std::string::npos);
}

#ifndef _WIN32
// Watch readiness works for descriptor numbers at and above FD_SETSIZE.
void TestWatchAboveFdSetSize() {
    rlimit limit{};
    if (getrlimit(RLIMIT_NOFILE, &limit) != 0) return;
    const rlim_t needed = FD_SETSIZE + 256;
    if (limit.rlim_cur < needed) {
        if (limit.rlim_max != RLIM_INFINITY && limit.rlim_max < needed) return;  // Cannot exceed FD_SETSIZE here.
        auto raised = limit; raised.rlim_cur = needed;
        if (setrlimit(RLIMIT_NOFILE, &raised) != 0) return;
    }
    std::vector<int> fillers;
    for (int fd = open("/dev/null", O_RDONLY); fd >= 0; fd = open("/dev/null", O_RDONLY)) {
        fillers.push_back(fd);
        if (fd >= FD_SETSIZE) break;
    }
    assert(!fillers.empty() && fillers.back() >= FD_SETSIZE);
    auto args = chunkdb::server_bench::ParseArgs({"bench", "--watch", "default:2"});
    args.server_mode = chunkdb::server_bench::ServerMode::kSpawn;
    args.port = 0; args.clients = 1; args.requests = 20; args.keyspace = 16;
    args.tests = {chunkdb::server_bench::Scenario::kSimulation};
    args.log_level = chunkdb::LogLevel::kWarn;
    const auto report = chunkdb::server_bench::Run(args);
    for (const int fd : fillers) close(fd);
    if (limit.rlim_cur < needed) (void)setrlimit(RLIMIT_NOFILE, &limit);
    assert(report.results.front().completed_requests == 20U && report.results.front().watch_changes > 0U);
}
#endif

void TestEveryScenario() {
    const auto args = chunkdb::server_bench::ParseArgs({
        "chunkdb_server_bench",
        "--tests", "ping,set,get,chunkgetstate,mixed,world,canvas,simulation",
    });
    for (const auto* retired : {"info", "chunkget"}) {
        bool threw = false;
        try {
            (void)chunkdb::server_bench::ParseArgs({"chunkdb_server_bench", "--tests", retired});
        } catch (const std::invalid_argument&) {
            threw = true;
        }
        assert(threw);
    }

    auto run = args;
    run.server_mode = chunkdb::server_bench::ServerMode::kSpawn;
    run.port = 0;
    run.clients = 2;
    run.pipeline = 4;
    run.requests = 300;
    run.keyspace = 64;
    run.log_level = chunkdb::LogLevel::kWarn;
    run.watch_table = "default";
    const auto report = chunkdb::server_bench::Run(run);
    assert(report.results.size() == 8);
    for (const auto& result : report.results) {
        assert(result.completed_requests == 300);
    }
    assert(report.chunk_lock_mode != "unknown");
}

void TestEnabledBenchmarkOptions() {
    for (const auto metadata : {"version", "schema", "both"}) {
        auto args = chunkdb::server_bench::ParseArgs({"bench", "--with", metadata,
            "--tests", "world,canvas,simulation"});
        args.server_mode = chunkdb::server_bench::ServerMode::kSpawn;
        args.port = 0; args.clients = 1; args.requests = 20; args.keyspace = 16;
        args.log_level = chunkdb::LogLevel::kWarn;
        const auto report = chunkdb::server_bench::Run(args);
        assert(report.results.size() == 3U);
        assert(report.results[0].metadata_envelopes > 0U);
        assert(report.results[1].metadata_envelopes == (std::string(metadata) == "version" ? 0U : 1U));
        assert(report.results[2].metadata_envelopes == 0U); // chunk forms already carry metadata.
        for (const auto& result : report.results) assert(result.response_bytes > 0U);
        assert(chunkdb::server_bench::RenderJsonReport(report).find("enabled_config") != std::string::npos);
    }
    for (const auto mode : {"ordinary", "progress", "filtered", "chunks"}) {
        auto args = chunkdb::server_bench::ParseArgs({"bench", "--watch", "default", "--watch-mode", mode});
        args.server_mode = chunkdb::server_bench::ServerMode::kSpawn;
        args.port = 0; args.clients = 1; args.requests = 10; args.keyspace = 16;
        args.tests = {chunkdb::server_bench::Scenario::kSimulation};
        args.log_level = chunkdb::LogLevel::kWarn;
        const auto report = chunkdb::server_bench::Run(args);
        const auto& result = report.results.front();
        assert(result.completed_requests == 10U);
        assert(result.watch_bytes >= 5U); // includes the validated UNWATCH completion.
        if (std::string(mode) == "progress") { assert(result.watch_progress > 0U); assert(result.watch_changes == 0U); }
        else if (std::string(mode) == "chunks") assert(result.watch_chunks > 0U);
        else assert(result.watch_changes > 0U);
    }
    auto args = chunkdb::server_bench::ParseArgs(
        {"bench", "--clients", "1", "--tests", "takeover", "--system-stats", "--report-cpu"});
    args.server_mode = chunkdb::server_bench::ServerMode::kSpawn;
    args.port = 0; args.requests = 3; args.log_level = chunkdb::LogLevel::kWarn;
    const auto report = chunkdb::server_bench::Run(args);
    const auto& result = report.results.front();
    assert(result.ownership_cycles == 3U && result.completed_requests == 6U);
    assert(result.completed_blocks == 0U && result.response_bytes > 0U);
    assert(result.system_stats.empty() && report.server_close_s);
    assert(result.cpu_s >= 0.0 && result.client_cpu_s >= 0.0 && result.watch_cpu_s == 0.0);
#ifdef __linux__
    assert(result.cpu_s > 0.0 && result.client_cpu_s > 0.0);
#endif
    assert(result.request_mix == (std::vector<std::pair<std::string, std::size_t>>{{"hello", 3}, {"watch_takeover", 3}}));
    const auto takeover_json = chunkdb::server_bench::RenderJsonReport(report);
    assert(takeover_json.find("ownership_cycles_s") != std::string::npos);
    assert(takeover_json.find("\"system\"") == std::string::npos);
    assert(takeover_json.find("\"cpu_s\":") != std::string::npos);
    args.user = "bench"; args.password = "test-password"; args.port = 0; args.requests = 1;
    args.system_stats = false;
    const auto authenticated = chunkdb::server_bench::Run(args);
    assert(authenticated.results.front().ownership_cycles == 1U && authenticated.results.front().completed_requests == 3U);
    assert(authenticated.results.front().request_mix.back() == (std::pair<std::string, std::size_t>{"auth", 1U}));
    const auto ordinary = chunkdb::server_bench::RenderJsonReport(chunkdb::server_bench::BenchmarkReport{});
    assert(ordinary.find("enabled_config") == std::string::npos);
    assert(ordinary.find("watch_bytes") == std::string::npos);
    assert(ordinary.find("ownership_cycles") == std::string::npos);
    for (const auto& flags : {std::vector<std::string>{"bench", "--with", "wrong"},
                            {"bench", "--watch-mode", "wrong"}, {"bench", "--watch-mode", "chunks"},
                            {"bench", "--track-write-delivery", "--pipeline", "2"},
                            {"bench", "--track-write-delivery", "--watch", "default:2", "--watch-delivery", "measure"},
                            {"bench", "--server-mode", "spawn", "--watch-stage-timing", "--track-write-delivery"},
                            {"bench", "--server-mode", "spawn", "--watch-stage-timing", "--track-write-delivery",
                                "--watch", "default:1:slots", "--watch-delivery", "measure"},
                            {"bench", "--watch-stage-timing", "--track-write-delivery", "--watch", "default", "--watch-delivery", "measure"},
                            {"bench", "--tests", "takeover"}}) {
        bool failed = false;
        try { (void)chunkdb::server_bench::ParseArgs(flags); }
        catch (const std::invalid_argument&) { failed = true; }
        assert(failed);
    }
}

// Synthetic wire peers exercise legacy/map start compatibility and negative
// frames through the public benchmark path, without a production test branch.
struct ScriptedWatchClock {
    chunkdb::server_bench::detail::WatchClock now;
    std::array<std::atomic<bool>, 2> replying{};
    std::array<std::future<void>, 2> finished;
};

std::optional<chunkdb::server_bench::BenchmarkReport> TestScriptedWatch(
                       const std::string& start, bool start_fails, bool run_fails,
                       bool takeover = false, const std::string& terminal = "",
                       const std::string& cleanup = "", const std::string& expected_error = "",
                       const std::string& slow_phase = "", const std::string& delivery = "strict",
                       ScriptedWatchClock* clock = nullptr) {
    ScopedSocketPlatform platform;
    (void)platform;
    struct Owner {
        SocketHandle fd = kInvalidSocket;
        void Close() {
            if (fd != kInvalidSocket) CloseSocket(std::exchange(fd, kInvalidSocket));
        }
        ~Owner() { Close(); }
    } listener{socket(AF_INET, SOCK_STREAM, 0)};
    assert(listener.fd != kInvalidSocket);
    sockaddr_in address{}; address.sin_family = AF_INET; address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;  // A free port the system picks.
    assert(bind(listener.fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0);
    assert(listen(listener.fd, 4) == 0);
    socklen_t length = sizeof(address);
    assert(getsockname(listener.fd, reinterpret_cast<sockaddr*>(&address), &length) == 0);
    const std::uint16_t port = ntohs(address.sin_port);
    auto accept_peer = [&](const char* role) {
        fd_set ready; FD_ZERO(&ready); FD_SET(listener.fd, &ready);
        timeval guard{3, 0};
#ifdef _WIN32
        const auto status = select(0, &ready, nullptr, nullptr, &guard);
        const auto error = status < 0 ? WSAGetLastError() : 0;
#else
        const auto status = select(listener.fd + 1, &ready, nullptr, nullptr, &guard);
        const auto error = status < 0 ? errno : 0;
#endif
        if (status != 1) {
            throw std::runtime_error(std::string("waiting for ") + role +
                " connection returned select status " + std::to_string(status) +
                ", socket error " + std::to_string(error));
        }
        const auto fd = accept(listener.fd, nullptr, nullptr);
        if (fd == kInvalidSocket) throw std::runtime_error("TestScriptedWatch: accept failed");
#ifdef _WIN32
        const DWORD timeout = 3000;
#else
        const timeval timeout{3, 0};
#endif
        if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout), sizeof(timeout)) != 0)
            throw std::runtime_error("TestScriptedWatch: receive timeout setup failed");
#ifdef __APPLE__
        const int no_sigpipe = 1;
        if (setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe, sizeof(no_sigpipe)) != 0)
            throw std::runtime_error("TestScriptedWatch: SIGPIPE setup failed");
#endif
        return fd;
    };
    const auto read_line = [](SocketHandle fd) {
        std::string line;
        for (;;) {
            char byte;
            if (recv(fd, &byte, 1, 0) != 1) throw std::runtime_error("TestScriptedWatch: expected a command");
            line += byte;
            if (byte == '\n') return line;
        }
    };
    const auto read = [&](SocketHandle fd, std::string_view expected) {
        const auto line = read_line(fd);
        if (line != std::string(expected) + "\r\n")
            throw std::runtime_error("TestScriptedWatch: unexpected command " + line);
    };
    const std::string slot_epoch(32, 'a');
    std::string unverified_slot;
    const auto read_created_slot = [&](SocketHandle fd, bool guarded = false) {
        const auto line = read_line(fd);
        constexpr std::string_view prefix = "CREATE SLOT '";
        const auto end = line.find('\'', prefix.size());
        const auto suffix = std::string("' ON default") + (guarded ? " IF EPOCH '" + slot_epoch + "'" : "") + "\r\n";
        if (!line.starts_with(prefix) || end == std::string::npos || line.substr(end) != suffix)
            throw std::runtime_error("TestScriptedWatch: expected exclusive slot creation");
        return line.substr(prefix.size(), end - prefix.size());
    };
    const auto expect_closed = [](Owner& peer) {
        char byte;
        if (recv(peer.fd, &byte, 1, 0) != 0) throw std::runtime_error("TestScriptedWatch: expected socket EOF");
        // EOF only closes the client's write side. Close our side too so
        // the watch reader can exit before the client starts slot cleanup.
        peer.Close();
    };
    auto send_reply = [](SocketHandle fd, const std::string& bytes) {
        std::size_t offset = 0;
        while (offset != bytes.size()) {
            const auto sent = send(fd, bytes.data() + offset, static_cast<int>(bytes.size() - offset), 0);
            if (sent <= 0) throw std::runtime_error("TestScriptedWatch: reply send failed");
            offset += static_cast<std::size_t>(sent);
        }
    };
    // Deliberately unfinished data arrives more often than SO_RCVTIMEO;
    // the complete-frame absolute deadline must still fail, not wait for EOF.
    auto slow_fragment = [&](SocketHandle fd, const std::string& epoch) {
        send_reply(fd, ">3\r\n$8\r\nprogress\r\n$32\r\n" + epoch + "\r\n:");
        std::mutex mutex; std::condition_variable fragment_timer;
        std::unique_lock lock(mutex); const auto start = std::chrono::steady_clock::now();
        for (std::size_t i = 1; i <= 20U; ++i) {
            (void)fragment_timer.wait_until(lock, start + std::chrono::milliseconds(25 * i), [] { return false; });
#ifdef MSG_NOSIGNAL
            constexpr int flags = MSG_NOSIGNAL;
#else
            constexpr int flags = 0;
#endif
            const auto sent = send(fd, "0", 1, flags);
            if (sent == 1) continue;
#ifdef _WIN32
            if (sent < 0 && (WSAGetLastError() == WSAECONNRESET || WSAGetLastError() == WSAECONNABORTED)) return;
#else
            if (sent < 0 && (errno == EPIPE || errno == ECONNRESET)) return;
#endif
            throw std::runtime_error("TestScriptedWatch: unexpected fragmented reply send failure");
        }
    };
    const std::string hello = "%4\r\n$8\r\nprotocol\r\n:3\r\n$14\r\nserver_version\r\n$4\r\ntest\r\n"
        "$16\r\nserver_signature\r\n_\r\n$7\r\nunknown\r\n*3\r\n*-1\r\n$-1\r\n(184467440737095516160000\r\n";
    const bool hold_ping_reply = slow_phase == "ping";
    const bool slot_case = slow_phase.starts_with("slot-");
    const bool reject_create = slow_phase == "slot-create-rejected";
    const bool lost_create_reply = slow_phase == "slot-create-lost-reply";
    const bool reject_unwatch = slow_phase == "slot-unwatch-error";
    const auto reply_unwatch = [&](SocketHandle fd, std::size_t index, const char* reply) {
        read(fd, "UNWATCH");
        if (clock) clock->replying.at(index).store(true);
        send_reply(fd, reply);
        if (clock && clock->finished.at(index).wait_for(std::chrono::seconds(3)) != std::future_status::ready)
            throw std::runtime_error("TestScriptedWatch: watch reader did not record UNWATCH completion");
    };
    auto peer = std::async(std::launch::async, [&] {
        { Owner metadata{accept_peer("geometry")}; read(metadata.fd, "HELLO 3"); send_reply(metadata.fd, hello);
          read(metadata.fd, "DESCRIBE default"); send_reply(metadata.fd,
            "%3\r\n$7\r\nversion\r\n:1\r\n$5\r\nchunk\r\n*2\r\n:1\r\n:1\r\n$7\r\ncolumns\r\n*1\r\n"
            "%3\r\n$2\r\nid\r\n:1\r\n$4\r\nname\r\n$4\r\nbits\r\n$4\r\ntype\r\n$7\r\nbits(8)\r\n"); }
        if (hold_ping_reply) {
            Owner worker{accept_peer("timed PING worker")};
            read(worker.fd, "HELLO 3");
            send_reply(worker.fd, hello);
            read(worker.fd, "PING");
            char byte;
            if (recv(worker.fd, &byte, 1, 0) != 0) throw std::runtime_error("expected benchmark to close after PING timeout");
            return;
        }
        if (takeover) {
            const std::string epoch(32, 'a');
            const std::string initial = "%2\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$8\r\nrevision\r\n:0\r\n";
            Owner admin{accept_peer("takeover admin")}; read(admin.fd, "HELLO 3"); send_reply(admin.fd, hello);
            const auto slot = read_created_slot(admin.fd);
            send_reply(admin.fd, "+OK\r\n");
            Owner old{accept_peer("old slot owner")}; read(old.fd, "HELLO 3"); send_reply(old.fd, hello);
            read(old.fd, "WATCH default SLOT '" + slot + "'"); send_reply(old.fd, initial);
            read(admin.fd, "SHOW SLOTS ON default"); send_reply(admin.fd,
                "*1\r\n%3\r\n$4\r\nname\r\n$" + std::to_string(slot.size()) + "\r\n" + slot +
                "\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$5\r\nacked\r\n:0\r\n");
            Owner next{accept_peer("new slot owner")}; read(next.fd, "HELLO 3"); send_reply(next.fd, hello);
            read(next.fd, "WATCH default SLOT '" + slot + "' TAKEOVER"); send_reply(next.fd, start);
            if (slow_phase == "old") slow_fragment(old.fd, epoch);
            else if (!terminal.empty()) send_reply(old.fd, terminal);
            old.Close();
            if (run_fails && slow_phase != "cleanup" && cleanup.empty()) return;
            read(next.fd, "UNWATCH");
            if (slow_phase == "cleanup") { slow_fragment(next.fd, epoch); return; }
            send_reply(next.fd, cleanup + "+OK\r\n");
            if (run_fails) return;
            read(admin.fd, "DROP SLOT '" + slot + "' ON default"); send_reply(admin.fd, "+OK\r\n");
            return;
        }
        if (slot_case) {
            Owner metadata{accept_peer("slot metadata")};
            read(metadata.fd, "HELLO 3"); send_reply(metadata.fd, hello);
            read(metadata.fd, "DESCRIBE default");
            send_reply(metadata.fd, "%1\r\n$5\r\nepoch\r\n$32\r\n" + slot_epoch + "\r\n");
        }
        const auto drop = [&](const std::string& first, const std::string& second) {
            Owner admin{accept_peer("slot cleanup admin")};
            read(admin.fd, "HELLO 3"); send_reply(admin.fd, hello);
            const auto drop_slot = [&](const std::string& slot) {
                read(admin.fd, "DROP SLOT IF EXISTS '" + slot + "' ON default IF EPOCH '" + slot_epoch + "'");
                send_reply(admin.fd, "+OK\r\n");
            };
            drop_slot(first);
            if (!second.empty()) drop_slot(second);
            expect_closed(admin);
        };
        Owner watch{accept_peer("first watcher")}; read(watch.fd, "HELLO 3"); send_reply(watch.fd, hello);
        std::string first_slot;
        if (slot_case) {
            first_slot = read_created_slot(watch.fd, true);
            assert(first_slot != "bench_watch_0");
            send_reply(watch.fd, "+OK\r\n");
            read(watch.fd, "WATCH default SLOT '" + first_slot + "'");
        } else {
            read(watch.fd, "WATCH default");
        }
        send_reply(watch.fd, start);
        if (start_fails) return;
        Owner second_watch;
        std::string second_slot;
        if (slot_case) {
            second_watch.fd = accept_peer("second watcher");
            read(second_watch.fd, "HELLO 3"); send_reply(second_watch.fd, hello);
            second_slot = read_created_slot(second_watch.fd, true);
            assert(second_slot != first_slot && second_slot != "bench_watch_1");
            if (lost_create_reply) {
                // Model publication before the peer loses the CREATE reply.
                unverified_slot = second_slot;
                second_watch.Close();
                expect_closed(watch);
                drop(first_slot, "");
                return;
            }
            if (reject_create) {
                send_reply(second_watch.fd, "-ERR INVALID_ARGUMENT slot already exists\r\n");
                expect_closed(watch);
                expect_closed(second_watch);
                drop(first_slot, "");
                return;
            }
            send_reply(second_watch.fd, "+OK\r\n");
            read(second_watch.fd, "WATCH default SLOT '" + second_slot + "'"); send_reply(second_watch.fd, start);
        }
        { Owner worker{accept_peer("PING worker")}; read(worker.fd, "HELLO 3"); send_reply(worker.fd, hello);
          read(worker.fd, "PING"); send_reply(worker.fd, "+PONG\r\n"); }
        reply_unwatch(watch.fd, 0, "+OK\r\n");
        if (slot_case) {
            // An already-unwatched connection can close before a slower
            // watch finishes. Cleanup must still reach both slots.
            watch.Close();
            reply_unwatch(second_watch.fd, 1, reject_unwatch ? "-ERR KILLED watch stopped\r\n" : "+OK\r\n");
            expect_closed(second_watch);
            drop(first_slot, second_slot);
        }
    });
    auto args = chunkdb::server_bench::Args{};
    args.port = port; args.clients = 1; args.requests = 1; args.tests = {chunkdb::server_bench::Scenario::kPing};
    args.watch_table = takeover || hold_ping_reply ? "" : "default"; args.log_level = chunkdb::LogLevel::kWarn;
    if (takeover) args.tests = {chunkdb::server_bench::Scenario::kTakeover};
    if (hold_ping_reply) {
        args.io_timeout_ms = 1000;
        args.system_stats = true;
    } else if (slot_case) {
        args.watch_count = 2;
        args.watch_slots = true;
    } else if (!slow_phase.empty()) {
        args.io_timeout_ms = 150;
    }
    args.watch_delivery = delivery;
    std::optional<chunkdb::server_bench::BenchmarkReport> result;
    bool failed = false; std::string failure;
    try { const auto report = clock ? chunkdb::server_bench::detail::RunWithWatchClock(args, clock->now)
                                   : chunkdb::server_bench::Run(args);
          result = report; if (takeover) assert(report.results.front().ownership_cycles == 1U && report.results.front().completed_requests == 2U);
          else assert(report.results.front().watch_bytes >= 5U); }
    catch (const std::runtime_error& error) { failed = true; failure = error.what(); }
    try {
        peer.get();
    } catch (const std::runtime_error& error) {
        const auto phase = slow_phase.empty() ? (takeover ? "takeover" : "watch") : slow_phase;
        throw std::runtime_error("TestScriptedWatch (" + phase + ", expected error '" + expected_error +
            "'): " + error.what() + ". Benchmark result: " + (failed ? failure : "success"));
    }
    assert(failed == run_fails);
    assert(run_fails == !expected_error.empty());
    const bool matches_error = reject_create || reject_unwatch ? failure == expected_error :
        failure.find(expected_error) != std::string::npos;
    if (run_fails && !matches_error) {
        throw std::runtime_error("scripted watch expected '" + expected_error + "', got '" + failure + "'");
    }
    if (lost_create_reply) {
        assert(!unverified_slot.empty());
        assert(failure.ends_with("; slot cleanup failed: slot '" + unverified_slot +
            "' on table 'default' at epoch '" + slot_epoch + "' remains unverified: CREATE SLOT outcome unknown"));
    }
    return result;
}

void TestSystemStatsOnTimeout() {
    // Complete metadata discovery and the worker's HELLO, then withhold its PING reply.
    TestScriptedWatch("", false, true, false, "", "",
        "scenario=ping failed: recv while reading line timed out\nSystem: window_s=", "ping");
}

void TestWatchCompletedWriteCut() {
    ExternalServerHarness harness("write-cut");
    auto args = chunkdb::server_bench::Args{};
    args.port = harness.port; args.clients = 1; args.requests = 1; args.keyspace = 1;
    args.tests = {chunkdb::server_bench::Scenario::kSet}; args.watch_table = "default";
    args.log_level = chunkdb::LogLevel::kWarn;
    const auto first = chunkdb::server_bench::Run(args);
    assert(first.results.front().watch_changes == 1U);
    const auto noop = chunkdb::server_bench::Run(args);
    assert(noop.results.front().completed_requests == 1U && noop.results.front().watch_changes == 0U);
    (void)harness.catalog->Create("quiet", chunkdb::GeometryConfig{
        .large_chunk_width_chunks = 8, .large_chunk_height_chunks = 8,
        .chunk_width_blocks = 16, .chunk_height_blocks = 16, .block_bits = 16},
                                 harness.catalog->default_options());
    args.watch_table = "quiet";
    const auto quiet = chunkdb::server_bench::Run(args);
    assert(quiet.results.front().completed_requests == 1U && quiet.results.front().watch_changes == 0U);
}

void TestWatchWriteAuditDetectsMissingBatch() {
    using namespace std::chrono_literals;
    using chunkdb::server_bench::detail::DeliveryClock;
    using chunkdb::server_bench::detail::WatchWriteAudit;
    WatchWriteAudit audit(67U);
    const DeliveryClock::time_point sent{};
    audit.Write(0U, 7U, sent); // No-op returning a version from the fill.
    for (std::size_t i = 1U; i <= 65U; ++i) audit.Write(i, 8U + i, sent);
    audit.Write(66U, 73U, sent + 30ms); // A no-op returns the final mutation's version.
    audit.Receive(65U, 73U, sent + 31ms); // The watch missed 64 revisions but reached the frontier.
    const auto report = audit.Summarize(7U);
    assert(report.expected_changes == 65U && report.matched_changes == 1U);
    assert(report.send_lag_samples == 1U && std::abs(report.send_lag_p50_ms - 31.0) < 0.001);
}

void TestWatchWriteAuditDeliveryRates() {
    using namespace std::chrono_literals;
    using chunkdb::server_bench::detail::DeliveryClock;
    using chunkdb::server_bench::detail::WatchWriteAudit;
    const DeliveryClock::time_point start{1s};
    const auto end = start + 1s;
    WatchWriteAudit audit(5U);
    audit.Write(0U, 1U, start);
    audit.Write(1U, 4U, start);
    audit.Write(2U, 2U, start);
    audit.Write(3U, 3U, start);
    audit.Write(4U, 5U, start);
    // Request tags can be out of commit order. Measure through the latest
    // matched receipt and exclude a push whose tag and reply disagree.
    audit.Receive(0U, 1U, start);
    audit.Receive(2U, 2U, end);
    audit.Receive(3U, 3U, end + 500ms);
    audit.Receive(1U, 4U, end + 1s);
    audit.Receive(4U, 6U, end + 2s);
    const auto report = audit.Summarize(0U, nullptr, start, end);
    assert(report.expected_changes == 5U && report.matched_changes == 4U);
    assert(report.rates && report.rates->changes_during_writes == 2U && report.rates->changes_after_writes == 2U);
    assert(report.rates->changes_per_second_during_writes == 2.0 && report.rates->changes_per_second_during_drain == 2.0);
}

void TestWatchCatchUpLatchesFirstArrival() {
    using namespace std::chrono_literals;
    using chunkdb::server_bench::detail::DeliveryClock;
    using chunkdb::server_bench::detail::WatchFrontierLag;
    WatchFrontierLag lag;
    const DeliveryClock::time_point writes_end{};
    lag.Sample(3U, 7U, writes_end);
    assert(!lag.Advance(5U, writes_end + 100ms));
    assert(lag.Advance(8U, writes_end + 200ms)); // Progress or an unrelated revision may cross the target.
    assert(!lag.Advance(9U, writes_end + 1200ms));
    assert(lag.revisions() == 4U && std::abs(lag.catch_up_s() - 0.2) < 0.0001);
}

void TestExactWatchCommitLag() {
    using namespace chunkdb::server_bench;
    detail::CommitLagSamples lag(4U);
    WatcherResult result;
    lag.Summarize(result);
    assert(result.commit_lag_samples == 0U && result.commit_lag_percentile_samples == 0U);
    assert(result.commit_lag_p50_ms == 0.0 && result.commit_lag_p99_ms == 0.0);
    for (const double sample : {781.75, 415.25, 476.5, 431.25}) lag.Add(sample);
    lag.Add(2300.0); // Beyond the fixed sample budget.
    lag.Summarize(result);
    assert(result.commit_lag_samples == 5U && result.commit_lag_percentile_samples == 4U);
    assert(std::abs(result.commit_lag_p50_ms - 453.875) < 0.0001);
    assert(std::abs(result.commit_lag_p99_ms - 772.5925) < 0.0001);
}

void TestWatchProducerCutAndWritePhases() {
    using namespace chunkdb::server_bench;
    using detail::WatchStage;
    detail::WatchStageTrace trace(3U);
    trace.Arm(10U);
    trace.RecordProducerCut(11U, 11U);
    trace.RecordProducerCut(15U, 12U);
    trace.RecordProducerCut(16U, 15U);
    trace.RecordProducerCut(20U, 10U); // Outside the sample budget.
    const auto start = detail::DeliveryClock::time_point(std::chrono::microseconds(10));
    trace.Mark(WatchStage::kVersionWaitStart, 11U, start);
    trace.Mark(WatchStage::kVersionWaitEnd, 11U, start + std::chrono::microseconds(75));
    trace.Mark(WatchStage::kWalFlushStart, 11U, start + std::chrono::microseconds(75));
    trace.Mark(WatchStage::kWalFlushEnd, 11U, start + std::chrono::microseconds(100));
    trace.Mark(WatchStage::kCheckpointStart, 11U, start + std::chrono::microseconds(100));
    trace.Mark(WatchStage::kCheckpointEnd, 11U, start + std::chrono::microseconds(150));
    detail::WatchWriteAudit audit(3U);
    audit.Write(0U, 11U, start);
    audit.Receive(0U, 11U, start + std::chrono::microseconds(160));
    const auto report = audit.Summarize(10U, &trace);
    assert(report.producer_cut && report.producer_cut->samples == 3U && report.producer_cut->limited_samples == 2U);
    assert(report.producer_cut->clock_at_largest_gap == 15U && report.producer_cut->producer_at_largest_gap == 12U);
    const auto& wal = report.stages.at(report.stages.size() - 3U);
    const auto& checkpoint = report.stages.at(report.stages.size() - 2U);
    const auto& clock = report.stages.back();
    assert(wal.name == "wal_batch_flush" && wal.samples == 1U && wal.p50_us == 25.0);
    assert(checkpoint.name == "inline_checkpoint" && checkpoint.samples == 1U && checkpoint.p99_us == 50.0);
    assert(clock.name == "version_clock_wait" && clock.samples == 1U && clock.p99_us == 75.0);
    assert(clock.max_us && *clock.max_us == 75.0);
}

void TestTrackedWatchDelivery() {
    using namespace chunkdb::server_bench;
    auto args = ParseArgs({"bench", "--server-mode", "spawn", "--port", "0", "--clients", "2", "--requests", "2",
        "--tests", "set", "--keyspace", "1", "--watch", "default", "--watch-delivery", "measure", "--track-write-delivery"});
    args.log_level = chunkdb::LogLevel::kWarn;
    const auto check_delivery = [](const BenchmarkReport& report) {
        const auto& watch = report.results.front().watchers.at(0);
        assert(report.track_write_delivery && watch.resyncs == 0U && watch.changes > 0U && watch.write_delivery);
        const auto& delivery = *watch.write_delivery;
        assert(delivery.expected_changes == watch.changes && delivery.matched_changes == watch.changes);
        assert(delivery.send_lag_samples == watch.changes);
        assert(delivery.rates && delivery.rates->changes_during_writes + delivery.rates->changes_after_writes == watch.changes);
        if (delivery.rates->changes_after_writes != 0U)
            assert(watch.lag_revisions_at_end > 0U && watch.catch_up_s > 0.0);
    };
    const auto set = Run(args);
    check_delivery(set);
    // Both clients send the same block value. Only one creates a revision.
    assert(set.results.front().completed_requests == 2U && set.results.front().watchers.front().changes == 1U);
    const auto json = RenderJsonReport(set);
    assert(json.find("\"write_delivery\":{\"expected_changes\":1,\"matched_changes\":1") != std::string::npos);
    assert(json.find("\"changes_per_second_during_writes\":") != std::string::npos);
    const auto& uninstrumented = *set.results.front().watchers.front().write_delivery;
    assert(!set.watch_stage_timing && uninstrumented.stages.empty() && !uninstrumented.producer_cut);

    args.tests = {Scenario::kWorld};
    args.keyspace = 32U;
    args.requests = 120U;
    args.watch_stage_timing = true;
    args.report_cpu = true;
    args.system_stats = true;
    const auto world = Run(args);
    check_delivery(world); // Exercises TAG after the SET CHUNK payload parameter.
    const auto& watch = world.results.front().watchers.front();
    assert(world.watch_stage_timing && watch.write_delivery->stages.size() == 15U);
    for (const auto& stage : watch.write_delivery->stages) {
        assert(stage.max_us.has_value() == (stage.samples != 0U));
        assert(!stage.max_us || *stage.max_us >= stage.p99_us);
        if (stage.name == "wal_batch_flush") assert(stage.samples > 0U && stage.samples <= watch.changes);
        else if (stage.name == "inline_checkpoint" || stage.name == "version_clock_wait") assert(stage.samples <= watch.changes);
        else assert(stage.samples == watch.changes);
    }
    assert(watch.write_delivery->producer_cut && watch.write_delivery->producer_cut->samples > 0U);
    const auto stages_json = RenderJsonReport(world);
    assert(stages_json.find("\"write_reply_to_cut\":{\"samples\":") != std::string::npos);
    assert(stages_json.find("\"producer_cut\":{\"samples\":") != std::string::npos);
    assert(stages_json.find("\"max_us\":") != std::string::npos);
#ifdef __linux__
    const auto& cpu_stats = world.results.front().system_stats;
    const auto stat = [&](const std::string& key) -> std::optional<double> {
        for (const auto& [name, value] : cpu_stats)
            if (name == key) return std::stod(value);
        return std::nullopt;
    };
    const auto drain_window = stat("watch_through_drain_s");
    assert(drain_window && std::abs(*drain_window - world.results.front().duration_s - watch.catch_up_s) < 0.000001);
    for (std::string_view thread : {"watch_sender", "watch_feed_io", "watch_reader"}) {
        const auto during = stat(std::string(thread) + "_cpu_s");
        const auto through_drain = stat(std::string(thread) + "_through_drain_cpu_s");
        assert(through_drain && *through_drain >= 0.0);
        assert(!during || (*during >= 0.0 && *during <= *through_drain));
    }
#endif
    const auto& mix = world.results.front().request_mix;
    assert(std::any_of(mix.begin(), mix.end(), [](const auto& entry) { return entry.first == "set_chunk" && entry.second > 0U; }));

    args.watch_stage_timing = false;
    args.report_cpu = false;
    args.system_stats = false;
    args.watch_slots = true;
    args.durability_mode = "fsync-wal";
    const auto slot = Run(args);
    check_delivery(slot);
    assert(slot.results.front().watchers.front().slot);
}

void TestCompatibleWatchReplies() {
    const std::string epoch(32, 'a');
    const std::string map = "%2\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$8\r\nrevision\r\n:0\r\n";
    TestScriptedWatch("+OK " + epoch + " 0\r\n", false, false);
    TestScriptedWatch(map, false, false);
    TestScriptedWatch(map, false, false, true);
    const std::string extended_progress = ">4\r\n$8\r\nprogress\r\n$32\r\n" + epoch +
        "\r\n:0\r\n%1\r\n$6\r\nfuture\r\n(184467440737095516160000\r\n";
    TestScriptedWatch(map, false, false, true,
        extended_progress + "-ERR KILLED reason=slot_takeover replaced\r\n", extended_progress);
    TestScriptedWatch(map, false, true, true, "", "", "deadline", "old");
    TestScriptedWatch(map, false, true, true, "", "", "deadline", "cleanup");
    TestScriptedWatch("*600000\r\n*600000\r\n", true, true, false, "", "", "frame node budget");
    TestScriptedWatch("*500000\r\n$56623104\r\n", true, true, false, "", "", "frame allocation budget");
    TestScriptedWatch("*2\r\n$1048576\r\n" + std::string(1048576, 'x') + "\r\n$67108864\r\n",
        true, true, false, "", "", "frame wire budget");
    const std::string later_change = ">10\r\n$6\r\nchange\r\n$32\r\n" + epoch +
        "\r\n:2\r\n:1000\r\n_\r\n:1\r\n*0\r\n_\r\n_\r\n*0\r\n";
    TestScriptedWatch(map + ">5\r\n$6\r\nresync\r\n$32\r\n" + epoch +
        "\r\n:1\r\n_\r\n_\r\n" + later_change, false, true, false, "", "", "delivery prefix");
    TestScriptedWatch(map + ">2\r\n$6\r\nschema\r\n%1\r\n$8\r\nrevision\r\n:1\r\n" +
        later_change, false, true, false, "", "", "delivery prefix");
    // Measurement counts a resync, resumes after its position, and still
    // rejects a resync that moves backwards or an ended watch.
    const std::string resync = ">5\r\n$6\r\nresync\r\n$32\r\n" + epoch + "\r\n:1\r\n_\r\n_\r\n";
    const auto measured = TestScriptedWatch(map + resync + ">2\r\n$6\r\nschema\r\n%1\r\n$5\r\nepoch\r\n$32\r\n" + epoch +
        "\r\n" + later_change, false, false, false, "", "", "", "", "measure");
    assert(measured && measured->watch_delivery == "measure");
    const auto& watchers = measured->results.front().watchers;
    assert(watchers.size() == 1U && !watchers.front().slot && watchers.front().resyncs == 1U);
    assert(watchers.front().changes == 1U && watchers.front().other == 1U && watchers.front().events == 3U);
    assert(watchers.front().commit_lag_samples == 1U && watchers.front().commit_lag_percentile_samples == 1U);
    assert(watchers.front().commit_lag_p50_ms > 0.0 && watchers.front().commit_lag_p50_ms == watchers.front().commit_lag_p99_ms);
    const auto measured_json = chunkdb::server_bench::RenderJsonReport(*measured);
    assert(measured_json.find("\"resyncs\":1,") != std::string::npos);
    assert(measured_json.find("\"commit_lag_percentile_samples\":1,") != std::string::npos);
    TestScriptedWatch(map + later_change + resync, false, true, false, "", "", "resync went backwards", "", "measure");
    TestScriptedWatch(map + ">5\r\n$6\r\nresync\r\n$32\r\n" + std::string(32, 'b') + "\r\n:1\r\n_\r\n_\r\n",
        false, true, false, "", "", "invalid watch resync", "", "measure");
    TestScriptedWatch(map + ">1\r\n$3\r\nend\r\n", false, true, false, "", "", "delivery prefix", "", "measure");
    TestScriptedWatch(map, false, false, true, "-ERR KILLED reason=slot_takeover replaced\r\n");
    TestScriptedWatch(map, false, false, true, "-ERR KILLED future=x reason=slot_takeover detail=a%20b replaced\r\n");
    TestScriptedWatch(map, false, false, true, "-ERR KILLED reason=slot%5Ftakeover replaced\r\n");
    TestScriptedWatch(map, false, true, true, "-ERR KILLED reason=slot_takeover replaced\n", "", "line terminator");
    TestScriptedWatch(map, false, true, true, "-ERR KILLED reason=slot_takeover reason=slot_takeover replaced\r\n", "", "error fields");
    TestScriptedWatch(map, false, true, true, "-ERR KILLED reason=slot_takeover future=bad% replaced\r\n", "", "error fields");
    for (const auto& push : {">3\r\n+progress\r\n$32\r\n" + epoch + "\r\n:0\r\n",
                            ">3\r\n$8\r\nprogress\r\n+" + epoch + "\r\n:0\r\n"}) {
        TestScriptedWatch(map, false, true, true, push, "", "unexpected idle takeover terminal event");
        TestScriptedWatch(map, false, true, true, "", push, "takeover cleanup received an unexpected event");
    }
    TestScriptedWatch(map, false, true, true, "-ERR KILLED reason=other replaced\r\n", "", "error fields");
    TestScriptedWatch(map, false, true, true, ">3\r\n$8\r\nprogress\r\n$32\r\n" + epoch + "\r\n", "", "truncated a reply aggregate");
    TestScriptedWatch("%2\r\n$5\r\nepoch\r\n$32\r\n" + std::string(32, 'b') + "\r\n$8\r\nrevision\r\n:0\r\n",
        false, true, true, "", "", "changed the slot frontier");
    TestScriptedWatch("%2\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$8\r\nrevision\r\n:1\r\n",
        false, true, true, "", "", "changed the slot frontier");
    TestScriptedWatch(map + ">4\r\n$8\r\nprogress\r\n$32\r\n" + epoch + "\r\n:0\r\n(184467440737095516160000\r\n", false, false);
    TestScriptedWatch(map + ">2\r\n$7\r\nunknown\r\n%1\r\n$6\r\nfuture\r\n*2\r\n"
        "(184467440737095516160000\r\n*-1\r\n", false, false);
    // A bulk spans receive buffers and is followed by another complete push.
    // Place newlines and NULs in the bulk to exercise byte-counted parsing.
    auto payload = std::string(20000U, '\0');
    payload.replace(16380U, 2U, "\r\n");
    const auto batched = TestScriptedWatch(map + ">2\r\n$7\r\nunknown\r\n$20000\r\n" + payload +
        "\r\n" + later_change, false, false, false, "", "", "", "", "measure");
    assert(batched && batched->results.front().watchers.front().changes == 1U);
    assert(batched->results.front().watchers.front().other == 1U);
    // The reader discards values inside rows but still consumes their full
    // wire bodies. A 20,000-byte value cannot fit in a single watch receive.
    const auto row = ">10\r\n$6\r\nchange\r\n$32\r\n" + epoch +
        "\r\n:1\r\n:1000\r\n_\r\n:1\r\n*1\r\n*4\r\n:0\r\n:0\r\n_\r\n*1\r\n$20000\r\n" + payload;
    const auto discarded = TestScriptedWatch(map + row + "\r\n_\r\n_\r\n*0\r\n" + later_change, false, false);
    assert(discarded && discarded->results.front().watchers.front().changes == 2U);
    TestScriptedWatch(map + row + "xx_\r\n_\r\n*0\r\n", false, true, false, "", "", "invalid bulk terminator");
    const auto rows = map + ">10\r\n$6\r\nchange\r\n$32\r\n" + epoch + "\r\n:1\r\n:1000\r\n_\r\n:1\r\n*1\r\n";
    for (const auto* bad : {"_\r\n", "*3\r\n:0\r\n:0\r\n_\r\n", "*4\r\n:0\r\n+0\r\n_\r\n_\r\n"})
        TestScriptedWatch(rows + bad + "_\r\n_\r\n*0\r\n", false, true, false, "", "", "invalid watch entry");
    const auto sides = rows + "*4\r\n:0\r\n:0\r\n";
    TestScriptedWatch(sides + "_\r\n:1\r\n_\r\n_\r\n*0\r\n", false, true, false, "", "", "invalid change row");
    TestScriptedWatch(sides + "*1\r\n:notanumber\r\n_\r\n_\r\n_\r\n*0\r\n", false, true, false, "", "", "invalid integer");
    TestScriptedWatch(sides + "*1048575\r\n", false, true, false, "", "", "frame node budget");
    TestScriptedWatch("%3\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$8\r\nrevision\r\n(18446744073709551615\r\n"
        "$7\r\nunknown\r\n*2\r\n*-1\r\n$-1\r\n", false, false);
    TestScriptedWatch("%2\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$8\r\nrevision\r\n(18446744073709551616\r\n",
        true, true, false, "", "", "invalid unsigned reply value");
    TestScriptedWatch("*1048577\r\n", true, true, false, "", "", "reply item count exceeds limit");
    TestScriptedWatch("$67108865\r\n", true, true, false, "", "", "reply bulk exceeds limit");
    TestScriptedWatch("%2\r\n$5\r\nepoch\r\n$32\r\n" + epoch.substr(0, 16),
        true, true, false, "", "", "recv while reading exact bytes");
    std::string deep;
    for (std::size_t i = 0; i < 66U; ++i) deep += "*1\r\n";
    TestScriptedWatch(deep + "_\r\n", true, true, false, "", "", "reply nesting exceeds limit");
    TestScriptedWatch("+OK " + epoch + " 0\n", true, true, false, "", "", "invalid reply line terminator");
    TestScriptedWatch("+OK " + epoch + " -1\r\n", true, true, false, "", "", "invalid unsigned reply value");
    TestScriptedWatch("+OK " + epoch + " 0 trailing\r\n", true, true, false, "", "", "invalid legacy WATCH start");
    TestScriptedWatch("%1\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n", true, true, false, "", "", "missing reply field revision");
    TestScriptedWatch(map + ">3\r\n$8\r\nprogress\r\n$32\r\n" + std::string(32, 'b') + "\r\n:1\r\n",
        false, true, false, "", "", "watch epoch changed");
    TestScriptedWatch(map + "-ERR KILLED reason=unexpected wrong terminal\r\n", false, true, false, "", "", "reason=unexpected wrong terminal");
    TestScriptedWatch(map + ">3\r\n$8\r\nprogress\r\n$32\r\n" + epoch + "\r\n:-1\r\n",
        false, true, false, "", "", "invalid unsigned reply value");
}

void TestWatchDurationStopsBeforeSlotCleanup() {
    const std::string epoch(32, 'a');
    const std::string start = "%2\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$8\r\nrevision\r\n:0\r\n";
    using Clock = std::chrono::steady_clock;
    for (std::size_t longest = 0; longest < 2; ++longest) {
        std::array<std::atomic<unsigned>, 2> calls{};
        std::array<std::promise<void>, 2> measured;
        ScriptedWatchClock clock;
        for (std::size_t i = 0; i < measured.size(); ++i) clock.finished[i] = measured[i].get_future();
        clock.now = [&](std::size_t index) {
            const auto call = calls.at(index).fetch_add(1U);
            const auto start_time = Clock::time_point{} + std::chrono::seconds(10U * index);
            assert(call < 2U);
            if (call == 0U) {
                assert(!clock.replying.at(index).load());
                return start_time;
            }
            assert(clock.replying.at(index).load());
            measured.at(index).set_value();
            return start_time + std::chrono::seconds(index == longest ? 5 : 2);
        };
        const auto report = TestScriptedWatch(start, false, false, false, "", "", "", "slot-drop", "strict", &clock);
        assert(report && report->results.front().watchers.size() == 2U);
        assert(report->results.front().watch_duration_s == 5.0);
        assert(calls[0].load() == 2U && calls[1].load() == 2U);
        assert(!report->failpoints.has_value());
    }
}

void TestSlotCleanupOnWatchFailure() {
    const std::string epoch(32, 'a');
    const std::string start = "%2\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$8\r\nrevision\r\n:0\r\n";
    TestScriptedWatch(start, false, true, false, "", "",
        "server error response: -ERR INVALID_ARGUMENT slot already exists", "slot-create-rejected");
    TestScriptedWatch(start, false, true, false, "", "", "CREATE SLOT outcome unknown", "slot-create-lost-reply");
    TestScriptedWatch(start, false, true, false, "", "",
        "server error response: -ERR KILLED watch stopped", "slot-unwatch-error");
}

void TestExistingDetachedSlotSurvivesBenchmark() {
    ExternalServerHarness harness("existing-slot");
    const auto table = harness.catalog->Find("default");
    assert(table);
    const auto existing = table->CreateFeedSlot("bench_watch_0");

    auto args = chunkdb::server_bench::ParseArgs({
        "bench", "--port", std::to_string(harness.port), "--clients", "1",
        "--requests", "1", "--tests", "ping", "--watch", "default:slots",
    });
    const auto report = chunkdb::server_bench::Run(args);
    assert(report.results.front().watchers.size() == 1U);
    const auto slots = table->ListFeedSlots();
    assert(slots.size() == 1U && slots.front().name == existing.name && slots.front().position == existing.position);
}

void TestRetargetedTableDoesNotLoseItsSlot() {
    using namespace chunkdb::server_bench;
    using Clock = std::chrono::steady_clock;
    ExternalServerHarness harness("rename-slot");
    const auto original = harness.catalog->Find("default");
    assert(original);
    auto args = ParseArgs({
        "bench", "--port", std::to_string(harness.port), "--clients", "1",
        "--requests", "1", "--tests", "ping", "--watch", "default:slots",
    });
    std::string name;
    unsigned calls = 0;
    const detail::WatchClock clock = [&](std::size_t) {
        if (++calls == 2U) {
            const auto slots = original->ListFeedSlots();
            assert(slots.size() == 1U);
            name = slots.front().name;
            const auto geometry = original->geometry().config();
            harness.catalog->RenameTable("default", "moved", nullptr);
            const auto replacement = chunkdb::test::CreateBitsTable(*harness.catalog, geometry);
            assert(replacement->store_id() != original->store_id());
            // Even a colliding name on the replacement table cannot be dropped.
            (void)replacement->CreateFeedSlot(name);
        }
        return Clock::now();
    };
    bool refused = false;
    try {
        (void)detail::RunWithWatchClock(args, clock);
    } catch (const std::runtime_error& error) {
        const std::string_view message(error.what());
        refused = message.find("slot '" + name + "' on table 'default'") != std::string_view::npos &&
            message.find("remains unverified") != std::string_view::npos &&
            message.find("epoch does not match IF EPOCH") != std::string_view::npos;
    }
    assert(calls == 2U && refused);
    for (const auto table : {"moved", "default"}) {
        const auto slots = harness.catalog->Require(table)->ListFeedSlots();
        assert(slots.size() == 1U && slots.front().name == name);
    }
}

void TestWorkerLaunchFailureCleansSlots() {
    using namespace chunkdb::server_bench;
    using detail::WorkerGroup;
    for (const auto group : {WorkerGroup::kMeasured, WorkerGroup::kFailedLogin}) {
        // Keep the same authenticated setup for both launch-failure cases.
        const auto geometry = chunkdb::GeometryConfig{
            .large_chunk_width_chunks = 8, .large_chunk_height_chunks = 8,
            .chunk_width_blocks = 16, .chunk_height_blocks = 16, .block_bits = 16,
        };
        ExternalServerHarness harness("worker-launch", geometry, "worker-password");
        Args args;
        args.port = harness.port;
        args.clients = 2;
        args.requests = 2;
        args.tests = {Scenario::kPing};
        args.watch_table = "default";
        args.watch_slots = true;
        args.user = "bench";
        args.password = "worker-password";
        args.io_timeout_ms = 30000;
        if (group == WorkerGroup::kFailedLogin) args.failed_logins = 2;

        std::promise<void> started;
        auto first_started = started.get_future();
        unsigned launched = 0;
        bool held_measured = false;
        const detail::WorkerLauncher launch = [&](WorkerGroup current, std::stop_token stop,
                                                  std::function<void()> worker) -> std::jthread {
            if (group == WorkerGroup::kFailedLogin && current == WorkerGroup::kMeasured && !held_measured) {
                held_measured = true;
                // Keep one measured login pending so the failed-login group
                // cannot pass its readiness wait until launch cancellation.
                return std::jthread([stop] {
                    std::mutex mutex;
                    std::condition_variable_any changed;
                    std::unique_lock lock(mutex);
                    (void)changed.wait(lock, stop, [] { return false; });
                });
            }
            if (current != group) return std::jthread(std::move(worker));
            if (++launched == 1U) {
                return std::jthread([&, worker = std::move(worker)] {
                    started.set_value();
                    worker();
                });
            }
            first_started.get();
            throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again));
        };
        bool failed = false;
        try {
            (void)detail::RunWithWatchClock(args, [](std::size_t) { return std::chrono::steady_clock::now(); }, launch);
        } catch (const std::system_error& error) {
            failed = error.code() == std::errc::resource_unavailable_try_again;
        }
        assert(failed && launched == 2U);
        assert(harness.catalog->Require("default")->ListFeedSlots().empty());
    }
}

int main(int argc, char** argv) {
    if (argc == 2 && std::string(argv[1]) == "--chunk-model-forms") {
        TestGridScenariosAgainstPaddedGeometry();
        TestChunkFormsRetainDescribedStableColumnId();
        TestShortGridMixAndClippedAreas();
        TestChunkReadsCoverNullAndForms();
        return 0;
    }
    if (argc == 2 && std::string(argv[1]) == "--chunk-null-read") {
        TestChunkReadsCoverNullAndForms();
        return 0;
    }
    TestParseArgsNewFlags();
    TestSpawnGeometryFlagValidation();
    TestSpawnGeometryWithWideBlockWrites();
    TestPipelineBurst();
    TestNestedStorageTiming();
    TestRequestTiming();
    TestRequestTimingDispatchRoutes();
    TestReceiveSpinOptions();
    TestRequestTimingOnTimeout();
    TestRequestTimingArguments();
    TestIoTimeoutValidation();
    TestBenchmarkReceiveTimeout();
    TestSystemStatsOnTimeout();
    TestParseArgsInvalidCombination();
    TestParseArgsUriPopulatesEndpointAndUser();
    TestParseArgsExplicitFlagsOverrideUri();
    TestNumericFlagsRejectSignsAndOverflow();
#ifndef _WIN32
    TestPasswordPermissionsFollowOpenedFile();
#endif
    TestDepthOneHandoffOptions();
    TestDepthOneHandoffWorkloads();
    TestExternalModeDoesNotSpawn();
    TestExternalModeLogsIn();
    TestSpawnModeWithUser();
    TestFailedLoginClients();
    TestSpawnModeStartsAndStops();
    TestSpawnReportsActualWalPath();
    TestOutputContainsPercentilesAndJsonFields();
    {
        chunkdb::server_bench::BenchmarkReport report{};
        assert(chunkdb::server_bench::RenderJsonReport(report).find("archive_enabled") == std::string::npos);
        report.archive_dir = "archive";
        report.archive_interval_ms = 250U;
        const auto json = chunkdb::server_bench::RenderJsonReport(report);
        assert(json.find("\"archive_enabled\":true,\"archive_interval_ms\":250") != std::string::npos);
    }
    TestIdleClientsNoteWhenRequestsLessThanClients();
    TestIdleConnections();
    TestParseArgsGridScenariosAndDurability();
    TestGridScenariosAgainstPaddedGeometry();
    TestChunkFormsRetainDescribedStableColumnId();
    TestChunkReadsCoverNullAndForms();
    TestSpawnModeReportsDurability();
    TestSpawnedRelaxedCheckpointDefaults();
    TestSystemSamplerGaps();
    TestSystemStatsMatchThreadLifetimes();
    TestSystemStatsWalWritesPerFlush();
    TestNoOpWritesDoNotInflateWalSharing();
    TestSystemStats();
    TestShortGridMixAndClippedAreas();
    TestEveryScenario();
    TestEnabledBenchmarkOptions();
    TestCompatibleWatchReplies();
    TestWatchDurationStopsBeforeSlotCleanup();
    TestSlotCleanupOnWatchFailure();
    TestExistingDetachedSlotSurvivesBenchmark();
    TestRetargetedTableDoesNotLoseItsSlot();
    TestWorkerLaunchFailureCleansSlots();
    TestWatchCompletedWriteCut();
    TestWatchWriteAuditDetectsMissingBatch();
    TestWatchWriteAuditDeliveryRates();
    TestWatchCatchUpLatchesFirstArrival();
    TestExactWatchCommitLag();
    TestWatchProducerCutAndWritePhases();
    TestTrackedWatchDelivery();
    TestWatchCountAndSlots();
    TestCpuCounterDeltas();
    TestWatchDeliveryMeasure();
#ifndef _WIN32
    TestWatchAboveFdSetSize();
#endif
    return 0;
}
