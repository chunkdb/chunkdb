#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "chunkdb/logging.hpp"

namespace chunkdb::server_bench {

enum class ServerMode {
    kExternal = 0,
    kSpawn = 1,
};

enum class OutputMode {
    kHuman = 0,
    kJson = 1,
};

enum class Scenario {
    kPing = 0,
    kSet = 1,
    kGet = 2,
    kChunkGetState = 3,
    kMixed = 4,
    // Workloads of grid worlds; each fills its region before it is timed.
    kWorld = 5,
    kCanvas = 6,
    kSimulation = 7,
    // Report-only ownership cycles, not a standard budget-comparator scenario.
    kTakeover = 8,
};

struct Args {
    ServerMode server_mode = ServerMode::kExternal;
    std::string host = "127.0.0.1";
    std::uint16_t port = 4242;
    std::size_t clients = 50;
    std::size_t pipeline = 1;
    bool pipeline_burst = false;
    // Spawned depth-one benchmark: one timing sample per N requests per client.
    std::size_t request_timing_every = 0U;
    bool request_timing_fifo = false;
    std::size_t server_recv_spin_us = 0U;
    std::size_t client_recv_spin_us = 0U;
    std::size_t requests = 5000;
    std::vector<Scenario> tests;
    std::size_t keyspace = 512;
    std::uint32_t seed = 1337;
    OutputMode output_mode = OutputMode::kHuman;
    chunkdb::LogLevel log_level = chunkdb::LogLevel::kInfo;
    // Logs in with SCRAM-SHA-256 when not empty; spawn mode creates the user.
    std::string user{};
    std::string password{};
    // Durability mode of the server spawn mode starts.
    std::string durability_mode = "relaxed";
    // Spawn mode: the server archives its sealed WAL segments to this
    // directory every `archive_interval_ms` (docs/design/WAL_ARCHIVE.md).
    std::string archive_dir{};
    std::uint64_t archive_interval_ms = 1000;
    // Worker threads of the server spawn mode starts. A connection holds a
    // worker until it closes, so fewer workers than clients serialize them.
    std::size_t server_workers = 4;
    // Table `default` of the server spawn mode starts: square chunks of this
    // many blocks a side, one bits(block_bits) column.
    std::size_t chunk_blocks = 16;
    std::size_t block_bits = 16;
    // Per send/receive wait; also configures the spawned server.
    std::size_t io_timeout_ms = 5000;
    // Watches open on this table throughout the run: --watch TABLE[:COUNT][:slots].
    std::string watch_table{};
    std::size_t watch_count = 1;
    // Each watch owns a durable slot and acknowledges what it reads.
    bool watch_slots = false;
    // Report-only read envelopes and watch delivery variants.
    std::string with_metadata = "none";
    std::string watch_mode = "ordinary";
    // strict: a resync or a slow drain fails the run (budget comparisons).
    // measure: resyncs are counted, drains wait while pushes arrive, and the
    // report lists each watch.
    std::string watch_delivery = "strict";
    // Tag timed writes for exact delivery and send-to-receipt measurements.
    bool track_write_delivery = false;
    // Instrument the sender and feed I/O in a spawned single-watch run.
    bool watch_stage_timing = false;
    // measure: the longest wait for a CREATE SLOT reply.
    std::size_t slot_create_timeout_ms = 600000;
    // Clients that log in as `user` with a wrong password, one login after
    // another, from when every measured client has logged in until they all
    // finish; report-only.
    std::size_t failed_logins = 0;
    // Report-only: process, machine and engine counters of each measured
    // window (except takeover) and the spawned server's close time.
    bool system_stats = false;
    // An explicit spawn-mode override of the catalog's WAL path default.
    std::optional<bool> shared_durability_log_for_new_tables{};
    std::optional<std::uint64_t> shared_durability_segment_bytes{};
    bool wal_durability_timing = false;
    // Report-only: process, client and watch CPU time of each timed run.
    bool report_cpu = false;
    // Connections that log in before each scenario and send nothing until it
    // ends: the open connections the server carries beside the measured ones.
    std::size_t idle_connections = 0;
    // Timed depth-one requests wait this long after validating the previous reply.
    std::size_t request_gap_ms = 0;
    std::size_t request_rate = 0;
    bool tls = false;
    std::string tls_ca_file{};
    bool create_default = false;
    bool show_help = false;
    bool background_maintenance = false;
    bool foreground_relaxed_checkpoints = false;
};

struct RequestStageResult {
    std::string name;
    std::size_t samples = 0U;
    double p50_us = 0.0;
    double p99_us = 0.0;
    std::optional<double> max_us{};
};

struct WatchProducerCut {
    std::size_t samples = 0U;
    std::size_t limited_samples = 0U;
    std::uint64_t clock_at_largest_gap = 0U;
    std::uint64_t producer_at_largest_gap = 0U;
};

struct WatchDeliveryRates {
    std::size_t changes_during_writes = 0U;
    std::size_t changes_after_writes = 0U;
    double changes_per_second_during_writes = 0.0;
    double changes_per_second_during_drain = 0.0;
};

struct WatchWriteDelivery {
    std::size_t expected_changes = 0U;
    std::size_t matched_changes = 0U;
    std::size_t send_lag_samples = 0U;
    double send_lag_p50_ms = 0.0;
    double send_lag_p99_ms = 0.0;
    std::vector<RequestStageResult> stages{};
    std::optional<WatchProducerCut> producer_cut{};
    std::optional<WatchDeliveryRates> rates{};
};

// One watch of a scenario. Revisions can have gaps, so lag counts revisions,
// not changes.
struct WatcherResult {
    std::size_t index = 0;
    bool slot = false;
    std::size_t events = 0;
    std::size_t changes = 0;
    std::size_t chunks = 0;
    std::size_t progress = 0;
    std::size_t other = 0;
    std::size_t resyncs = 0;
    std::size_t bytes = 0;
    // Write frontier minus the watch position when the request workers finish.
    std::uint64_t lag_revisions_at_end = 0;
    // Time after the request workers finish until the watch reaches the frontier.
    double catch_up_s = 0.0;
    // Local wall clock minus the modern ordinary change's commit timestamp.
    std::size_t commit_lag_samples = 0U;
    // Observations retained within the benchmark request budget.
    std::size_t commit_lag_percentile_samples = 0U;
    double commit_lag_p50_ms = 0.0;
    double commit_lag_p99_ms = 0.0;
    std::optional<WatchWriteDelivery> write_delivery{};
    // CREATE SLOT reply time; 0 without a slot.
    double slot_create_ms = 0.0;
    // Opt-in delivery counters, in both human and JSON reports.
    std::vector<std::pair<std::string, std::uint64_t>> delivery_stats{};
};

struct SlowRequestStorage {
    std::size_t client = 0U;
    std::size_t request = 0U;
    double latency_us = 0.0;
    double execution_us = 0.0;
    std::string kind{};
    std::vector<std::pair<std::string, double>> phases{};
};

struct ReceiveSpinReport {
    std::uint64_t attempts = 0U;
    std::uint64_t probes = 0U;
    std::uint64_t ready = 0U;
    std::uint64_t yielded = 0U;
    std::optional<double> cpu_s{};
};

struct ScenarioResult {
    std::string name;
    std::size_t completed_requests = 0;
    double duration_s = 0.0;
    double throughput_req_s = 0.0;
    // Block positions handled by successful requests, not the number changed.
    std::size_t completed_blocks = 0;
    double blocks_per_request = 0.0;
    double throughput_blocks_s = 0.0;
    std::size_t returned_area_chunks = 0;
    std::size_t response_bytes = 0;
    std::size_t metadata_envelopes = 0;
    std::size_t ownership_cycles = 0;
    std::size_t watch_bytes = 0;
    std::size_t watch_changes = 0;
    std::size_t watch_progress = 0;
    std::size_t watch_chunks = 0;
    std::size_t watch_other = 0;
    double watch_duration_s = 0.0;
    // Failed-login and ban replies the --failed-logins clients received.
    std::size_t failed_logins = 0;
    std::vector<WatcherResult> watchers;
    std::vector<std::pair<std::string, std::size_t>> request_mix;
    // --system-stats counters of the measured window, as name and number.
    std::vector<std::pair<std::string, std::string>> system_stats;
    // --report-cpu: process CPU seconds and context switches during the timed
    // scenario, from worker launch through join or during takeover cycles.
    // Client CPU covers the measured workers or the takeover driver.
    // Watch CPU covers each reader through UNWATCH completion.
    // Unavailable counters report zero.
    double cpu_s = 0.0;
    double client_cpu_s = 0.0;
    double watch_cpu_s = 0.0;
    // Process CPU from the end of the timed scenario until the watches drain.
    std::optional<double> watch_drain_cpu_s{};
    std::uint64_t context_switches = 0;
    double latency_avg_ms = 0.0;
    double latency_min_ms = 0.0;
    double latency_p50_ms = 0.0;
    double latency_p95_ms = 0.0;
    double latency_p99_ms = 0.0;
    double latency_max_ms = 0.0;
    std::vector<std::pair<double, double>> percentiles_ms;
    std::vector<RequestStageResult> request_stages{};
    std::vector<std::pair<std::string, double>> storage_phase_totals_us{};
    std::vector<SlowRequestStorage> slow_request_storage{};
    std::optional<ReceiveSpinReport> client_recv_spin{};
    std::size_t payload_bytes = 0;
    std::string payload_label;
    std::size_t max_in_flight = 0;
    std::size_t request_bursts = 0;
    bool keepalive = true;
};

struct BenchmarkReport {
    ServerMode server_mode = ServerMode::kExternal;
    bool spawned_server = false;
    std::string host = "127.0.0.1";
    std::uint16_t port = 4242;
    std::size_t requested_clients = 0;
    std::size_t active_clients = 0;
    std::size_t pipeline = 0;
    std::size_t request_timing_every = 0U;
    bool request_timing_fifo = false;
    std::size_t server_recv_spin_us = 0U;
    std::size_t client_recv_spin_us = 0U;
    // The whole spawned-server lifetime, including setup and teardown.
    std::optional<ReceiveSpinReport> server_recv_spin{};
    bool pipeline_burst = false;
    std::size_t io_timeout_ms = 5000;
    std::size_t requests = 0;
    std::size_t keyspace = 0;
    std::uint32_t seed = 0;
    // The spawned server's durability mode; empty against an external server.
    std::string durability_mode;
    // Actual WAL path of the spawned fsync-wal table.
    std::string wal_durability_path{};
    // The spawned server's archive directory; empty without archiving.
    std::string archive_dir;
    std::uint64_t archive_interval_ms = 0U;
    // The chunk locks of the spawned server (this build); "unknown" against
    // an external one.
    std::string chunk_lock_mode = "unknown";
    // Whether test failure injection is compiled into the spawned server.
    std::optional<bool> failpoints = std::nullopt;
    // The spawned server's commit-time mode; unknown against an external server.
    std::string commit_time_mode = "unknown";
    std::string source_commit = "unknown";
    std::string source_state = "unknown";
    std::string benchmark_source_sha256;
    std::string build_type = "unknown";
    std::string with_metadata = "none";
    std::string watch_mode = "ordinary";
    std::string watch_table;
    std::string watch_delivery = "strict";
    bool track_write_delivery = false;
    bool watch_stage_timing = false;
    std::size_t chunk_width_blocks = 0;
    std::size_t chunk_height_blocks = 0;
    // The --watch value; empty without watches.
    std::string watch;
    // The --failed-logins value.
    std::size_t failed_login_clients = 0;
    // --system-stats in spawn mode: seconds from Stop until the store closed.
    std::optional<double> server_close_s;
    bool report_cpu = false;
    bool background_maintenance = false;
    bool background_relaxed_checkpoints = false;
    // The --idle-connections value.
    std::size_t idle_connections = 0;
    std::size_t request_gap_ms = 0;
    std::size_t request_rate = 0;
    bool tls = false;
    std::vector<ScenarioResult> results;
};

[[nodiscard]] const char* ServerModeName(ServerMode mode) noexcept;
[[nodiscard]] const char* OutputModeName(OutputMode mode) noexcept;
[[nodiscard]] const char* ScenarioName(Scenario scenario) noexcept;
[[nodiscard]] std::vector<Scenario> DefaultScenarios();

[[nodiscard]] std::string UsageText();
[[nodiscard]] Args ParseArgs(int argc, char** argv);
[[nodiscard]] Args ParseArgs(const std::vector<std::string>& argv);

[[nodiscard]] BenchmarkReport Run(const Args& args);
[[nodiscard]] std::string RenderHumanReport(const BenchmarkReport& report);
[[nodiscard]] std::string RenderJsonReport(const BenchmarkReport& report);

}  // namespace chunkdb::server_bench
