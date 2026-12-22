// Abrupt exits at each archive publication step preserve both current state
// and the historical rows, before and after a subsequent checkpoint retry.
#include <array>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <future>
#include <mutex>
#include <stdexcept>
#include <iostream>
#include <limits>
#include <map>
#include <optional>
#include <sstream>
#include <string_view>
#include <thread>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <tlhelp32.h>
#else
#include <cerrno>
#include <csignal>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "admin.hpp"
#include "backup.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "feature_flags.hpp"
#include "feed_slots.hpp"
#include "feed_test_utils.hpp"
#include "store_manifest.hpp"
#include "verify.hpp"
#include "wal_replay.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::feed_test;

constexpr int kCrashExit = 86;
constexpr std::array<const char*, 4U> kPoints{
    "CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_WAL_FLUSH_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_BASE_LINK_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_IMAGE_PUBLISH_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_WAL_RENAME_ONCE"};
constexpr std::array<DurabilityMode, 3U> kModes{
    DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal, DurabilityMode::kFsyncCheckpoint};
const FeedMessage kTransactionMessage{"orders.paid", std::string("\0\xff", 2U)};
const std::string kTransactionTag("txn\0tag", 7U);

// A crash before or after a slot record replace (docs/design/SLOT_PARTITIONS.md).
constexpr std::array<const char*, 2U> kRecordPoints{
    "CHUNKDB_FAILPOINT_CRASH_SLOT_RECORDS_BEFORE_REPLACE_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_SLOT_RECORDS_AFTER_REPLACE_ONCE"};

CatalogConfig CrashConfig(const std::filesystem::path& path, DurabilityMode mode) {
    auto config = Config(path);
    config.default_options.durability_mode = mode;
    config.default_options.wal_group_commit_updates = 1000U;
    config.slot_sync_interval = std::chrono::hours(1);
    return config;
}

#ifdef _WIN32
std::wstring QuoteArgument(const std::wstring& argument) {
    std::wstring quoted = L"\"";
    std::size_t slashes = 0U;
    for (const auto character : argument) {
        if (character == L'\\') { ++slashes; continue; }
        quoted.append(character == L'"' ? slashes * 2U + 1U : slashes, L'\\');
        quoted += character;
        slashes = 0U;
    }
    quoted.append(slashes * 2U, L'\\');
    return quoted + L'"';
}

// What a child that missed its deadline was doing: its live threads and the
// CPU time it used, so a log tells a waiting child from a busy one.
std::string ChildState(const PROCESS_INFORMATION& child) {
    std::string state = " threads=";
    const auto snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0U);
    if (snapshot == INVALID_HANDLE_VALUE) {
        state += "unknown";
    } else {
        std::size_t threads = 0U;
        THREADENTRY32 entry{};
        entry.dwSize = sizeof(entry);
        for (auto more = Thread32First(snapshot, &entry); more; more = Thread32Next(snapshot, &entry))
            if (entry.th32OwnerProcessID == child.dwProcessId) ++threads;
        (void)CloseHandle(snapshot);
        state += std::to_string(threads);
    }
    FILETIME created{}, exited{}, kernel{}, user{};
    const auto ms = [](const FILETIME& time) {
        return ((static_cast<std::uint64_t>(time.dwHighDateTime) << 32U) | time.dwLowDateTime) / 10000U;
    };
    if (GetProcessTimes(child.hProcess, &created, &exited, &kernel, &user))
        state += " user_ms=" + std::to_string(ms(user)) + " kernel_ms=" + std::to_string(ms(kernel));
    return state;
}
#endif

int RunChild(const std::string& executable, const std::vector<std::string>& arguments,
             std::chrono::milliseconds timeout = std::chrono::seconds(60)) {
    std::string context = executable;
    for (const auto& argument : arguments) context += " [" + argument + "]";
#ifdef _WIN32
    const auto application = std::filesystem::path(executable).wstring();
    auto command = QuoteArgument(application);
    for (const auto& argument : arguments)
        command += L" " + QuoteArgument(std::filesystem::path(argument).wstring());
    STARTUPINFOW startup{};
    startup.cb = sizeof(startup);
    startup.dwFlags = STARTF_USESTDHANDLES;
    startup.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
    startup.hStdOutput = GetStdHandle(STD_OUTPUT_HANDLE);
    startup.hStdError = GetStdHandle(STD_ERROR_HANDLE);
    PROCESS_INFORMATION child{};
    if (!CreateProcessW(application.c_str(), command.data(), nullptr, nullptr, TRUE,
                        0U, nullptr, nullptr, &startup, &child))
        throw std::runtime_error("cannot launch child: " + context + " error=" + std::to_string(GetLastError()));
    struct Handles {
        PROCESS_INFORMATION& child;
        ~Handles() { CloseHandle(child.hThread); CloseHandle(child.hProcess); }
    } handles{child};
    const auto result = WaitForSingleObject(child.hProcess, static_cast<DWORD>(timeout.count()));
    if (result != WAIT_OBJECT_0) {
        const auto error = GetLastError();
        const auto state = ChildState(child);
        if (!TerminateProcess(child.hProcess, 124U))
            throw std::runtime_error("cannot terminate child pid=" + std::to_string(child.dwProcessId) + " " + context);
        if (WaitForSingleObject(child.hProcess, 5000U) != WAIT_OBJECT_0)
            throw std::runtime_error("child termination did not complete pid=" + std::to_string(child.dwProcessId) + " " + context);
        throw std::runtime_error("child " + std::string(result == WAIT_TIMEOUT ? "deadline exceeded" : "wait failed") +
            " pid=" + std::to_string(child.dwProcessId) + " timeout_ms=" + std::to_string(timeout.count()) +
            " " + context + " error=" + std::to_string(error) + state);
    }
    DWORD exit_code = 0U;
    if (!GetExitCodeProcess(child.hProcess, &exit_code))
        throw std::runtime_error("cannot read child exit: " + context);
    return static_cast<int>(exit_code);
#else
    std::vector<char*> argv{const_cast<char*>(executable.c_str())};
    for (const auto& argument : arguments) argv.push_back(const_cast<char*>(argument.c_str()));
    argv.push_back(nullptr);
    const auto pid = fork();
    if (pid < 0) throw std::runtime_error("cannot fork child: " + context);
    if (pid == 0) { execv(executable.c_str(), argv.data()); std::_Exit(127); }
    struct Child {
        pid_t pid;
        ~Child() {
            // The wait thread observes exit without reaping, so this PID still
            // belongs to this child even when it has already exited.
            (void)kill(pid, SIGKILL);
            while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
        }
    } child{pid};
    auto finished = std::async(std::launch::async, [pid] {
        siginfo_t info{};
        while (waitid(P_PID, static_cast<id_t>(pid), &info, WEXITED | WNOWAIT) < 0) {
            if (errno != EINTR) throw std::runtime_error("waitid failed pid=" + std::to_string(pid));
        }
        return info.si_code == CLD_EXITED ? info.si_status : -info.si_status;
    });
    if (finished.wait_for(timeout) != std::future_status::ready) {
        (void)kill(pid, SIGKILL);
        (void)finished.get();
        throw std::runtime_error("child deadline exceeded pid=" + std::to_string(pid) +
            " timeout_ms=" + std::to_string(timeout.count()) + " " + context);
    }
    return finished.get();
#endif
}

void ChildDeadline(const std::string& executable) {
    bool refused = false;
    try { (void)RunChild(executable, {"--wait-child"}, std::chrono::milliseconds(100)); }
    catch (const std::runtime_error& error) {
        const std::string message = error.what();
        refused = message.find("deadline exceeded") != std::string::npos &&
            message.find("--wait-child") != std::string::npos && message.find("pid=") != std::string::npos;
    }
    assert(refused);
    std::cout << "child deadline and cleanup passed\n" << std::flush;
}

// A crash point is often reached while other threads run, as the feed sender
// and slot worker do after a WAL flush. The exit must not wait for a lock one
// of them holds: these threads keep taking a mutex, a condition variable, the
// C runtime file and stdout locks and the heap until the process ends.
[[noreturn]] void ExitWhileBusy(const std::filesystem::path& file) {
    std::mutex mutex;
    std::condition_variable changed, ready;
    std::size_t started = 0U;
    const auto running = [&](bool& counted) {
        if (counted) return;
        counted = true;
        { std::lock_guard lock(mutex); ++started; }
        ready.notify_all();
    };
    std::vector<std::thread> threads;
    threads.emplace_back([&] {
        for (bool counted = false;; running(counted)) { { std::lock_guard lock(mutex); } changed.notify_all(); }
    });
    threads.emplace_back([&] {
        for (bool counted = false;; running(counted)) {
            std::unique_lock lock(mutex);
            (void)changed.wait_for(lock, std::chrono::milliseconds(1));
        }
    });
    threads.emplace_back([&] {
        for (bool counted = false;; running(counted))
            std::ofstream(file, std::ios::binary | std::ios::trunc) << std::string(4096U, 'x');
    });
    threads.emplace_back([&] {
        for (bool counted = false;; running(counted)) {
            (void)std::fflush(stdout);
            std::vector<std::uint8_t> bytes(65536U, 1U);
            (void)bytes;
        }
    });
    {
        std::unique_lock lock(mutex);
        ready.wait(lock, [&] { return started == threads.size(); });
    }
    std::cout << "busy child exits" << '\n';  // Left in the stdout buffer an orderly exit would flush.
    ExitAbruptly(kCrashExit);
}

void ExitWhileBusyEnds(const std::string& executable) {
    test::ScopedTempDir directory("chunkdb-feed-slot-busy-exit");
    for (int run = 0; run < 20; ++run) {
        const auto code = RunChild(executable, {"--exit-busy", (directory.path() / "busy").string()},
                                   std::chrono::seconds(10));
        if (code != kCrashExit)
            throw std::runtime_error("busy crash exit returned " + std::to_string(code) + " run=" + std::to_string(run));
    }
    std::cout << "abrupt exit with busy threads passed\n" << std::flush;
}

int Crash(const std::filesystem::path& path, DurabilityMode mode, const char* point, bool empty) {
    TableCatalog catalog(CrashConfig(path, mode));
    auto table = catalog.Find("default");
    auto lease = table->Acquire();
    auto& store = lease->store();
    ScopedWriteUser identity("alice");
    store.SetBlockBits(0, 0, Bits(11U));
    store.SetBlockBits(0, 0, Bits(22U));
    if (empty) assert(store.UnsetBlock(0, 0, store.GetChunkVersion(0, 0)).ok);
    // Arm only the checkpoint, after all user mutations are staged.
    txn_test::ScopedEnv armed(point, "1");
    store.CheckpointForTests(0, 0);
    return 3;  // Reaching here means the claimed crash point was not reached.
}

int CrashPublishingTransaction(const std::filesystem::path& path, DurabilityMode mode, const char* point) {
    TableCatalog catalog(CrashConfig(path, mode));
    auto lease = catalog.Find("default")->Acquire();
    auto& store = lease->store();
    auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
    auto first = store.ReadChunkStateAt(*snapshot, 0, 0);
    auto second = store.ReadChunkStateAt(*snapshot, 1, 0);
    txn_test::SetCounter(&first, 11U);
    txn_test::SetCounter(&second, 22U);
    ScopedWriteMetadata publishing(WriteMetadata{.message = &kTransactionMessage, .tag = &kTransactionTag});
    txn_test::ScopedEnv armed(point, "1");
    (void)store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(first)}, {{1, 0}, std::move(second)}});
    return 3;
}

// The child's step that replaces the records: creating a partitioned slot,
// or flushing an ACK of partitions 1 and 3.
int PartitionCrash(const std::filesystem::path& path, const char* point, std::string_view step) {
    TableCatalog catalog(CrashConfig(path, DurabilityMode::kFsyncWal));
    auto table = catalog.Find("default");
    if (step == "create") {
        txn_test::ScopedEnv armed(point, "1");
        (void)table->CreateFeedSlot("parts", false, {}, std::nullopt, false, 4U);
        return 3;
    }
    const auto slot = table->ListFeedSlots().front();
    txn_test::ScopedEnv armed(point, "1");
    (void)FeedSlotTestAccess::StageAndFlushAck(*table, "parts", {slot.position.epoch, slot.durable_watermark}, {1U, 3U});
    return 3;
}

int CrashPublishingFastFrontier(const std::filesystem::path& path, const char* point, bool shared_log) {
    struct NoBatchSweep final : FeedSlotTestHook {
        void Run(Point phase, std::uint64_t) override {
            assert(phase != Point::kBeforeFlush && "periodic fsync-wal pass swept resident chunks");
        }
    } hook;
    auto config = Config(path);
    config.shared_durability_log_for_new_tables = shared_log;
    config.default_options.durability_mode = DurabilityMode::kFsyncWal;
    TableCatalog catalog(config);
    auto table = CreateDefault(catalog);
    (void)table->CreateFeedSlot("consumer");
    FeedSlotTestAccess::SetHook(*table, &hook);
    txn_test::ScopedEnv armed(point, "1");
    {
        ScopedWriteUser identity("alice");
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, Bits(11U));
    }
    // Only the periodic worker can publish the next frontier and exit.
    std::promise<void> pending;
    (void)pending.get_future().wait_for(10s);
    return 3;
}

// After the crash the records hold the change for every partition or for none.
void PartitionCase(const std::string& executable, const char* point, std::string_view step) {
    test::ScopedTempDir directory("chunkdb-feed-slot-partition-crash");
    std::cout << "partitions " << step << ' ' << point << '\n' << std::flush;
    const auto config = CrashConfig(directory.path(), DurabilityMode::kFsyncWal);
    std::uint64_t start = 0U, frontier = 0U;
    {
        TableCatalog catalog(config);
        auto table = feed_test::CreateDefault(catalog);
        if (step == "ack") {
            start = table->CreateFeedSlot("parts", false, {}, std::nullopt, false, 4U).position.revision;
            {
                auto lease = table->Acquire();
                lease->store().SetBlockBits(0, 0, Bits(5U));
            }
            FeedSlotTestAccess::Sync(*table);
            frontier = table->ListFeedSlots().front().durable_watermark;
            assert(frontier > start);
        }
    }
    const auto exit_code = RunChild(executable, {"--partition-crash", directory.path().string(), point, std::string(step)});
    if (exit_code != kCrashExit)
        throw std::runtime_error("partition crash child did not reach " + std::string(point) + " exit=" + std::to_string(exit_code));
    TableCatalog catalog(config);
    auto table = catalog.Find("default");
    const auto slots = table->ListFeedSlots();
    const bool after = std::string_view(point).find("AFTER") != std::string_view::npos;
    if (step == "create") {
        assert(slots.size() == (after ? 1U : 0U));
        if (after) {
            assert(slots[0].partitions.size() == 4U);
            for (const auto& partition : slots[0].partitions) assert(partition.written == slots[0].position.revision);
        }
        return;
    }
    assert(slots.size() == 1U && slots[0].partitions.size() == 4U && slots[0].position.revision == start);
    for (std::size_t i = 0U; i < 4U; ++i)
        assert(slots[0].partitions[i].written == (after && (i == 1U || i == 3U) ? frontier : start));
}

CatalogConfig BlockBatchCrashConfig(const std::filesystem::path& path, DurabilityMode mode) {
    auto config = CrashConfig(path, mode);
    // Put the whole frame on disk even in relaxed mode before the decision hook.
    config.default_options.wal_group_commit_updates = 1U;
    return config;
}

int CrashPublishingBlockBatch(const std::filesystem::path& path, DurabilityMode mode, const char* point) {
    auto catalog = std::make_shared<TableCatalog>(BlockBatchCrashConfig(path, mode));
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    std::uint64_t version = 0U;
    {
        const auto lease = catalog->Require("edits")->Acquire();
        version = lease->store().GetChunkVersion(0, 0);
    }
    txn_test::ScopedEnv armed(point, "1");
    const auto reply = engine.Execute(session, "SET CHUNK 0 0 IN edits BLOCKS "
        "(SET 0 0 n=11, note='new'), (DELETE 1 0) IF VERSION " + std::to_string(version) +
        " PUBLISH 'orders.paid' x'00ff'\r\n");
    std::fprintf(stderr, "batch returned before %s: %s", point, reply.c_str());
    return 3;
}

using Row = std::pair<std::optional<std::uint32_t>, std::optional<std::uint32_t>>;

void Value(const std::optional<std::vector<ColumnValue>>& actual, std::optional<std::uint32_t> value) {
    assert(actual.has_value() == value.has_value());
    if (value) assert(MatchesBitsRow(actual, *value));
}

std::vector<FeedPosition> Rows(Table& table, FeedPosition start, const std::vector<Row>& expected) {
    auto reader = table.ReadFeedArchive(start);
    std::vector<FeedPosition> positions;
    auto previous = start.revision;
    for (const auto& [before, after] : expected) {
        const auto entry = reader.Next();
        assert(entry && entry->kind == FeedEntry::Kind::kChange && entry->schema_version == 1U);
        assert(entry->position.epoch == start.epoch && entry->position.revision > previous);
        assert(entry->user == "alice" && entry->blocks.size() == 1U);
        const auto& block = entry->blocks.front();
        assert((block.chunk == ChunkCoord{0, 0}) && block.local_x == 0U && block.local_y == 0U);
        assert(block.x == 0 && block.y == 0);
        Value(block.before, before);
        Value(block.after, after);
        previous = entry->position.revision;
        positions.push_back(entry->position);
    }
    assert(!reader.Next());  // No extra event for the collection maintenance frame.
    return positions;
}

void FastFrontierRecordCrash(const std::string& executable, const char* point, bool replaced, bool shared_log) {
    test::ScopedTempDir directory("chunkdb-fast-frontier-crash");
    const auto exit_code = RunChild(executable,
        {"--crash-fast-frontier", directory.path().string(), point, shared_log ? "shared" : "native"});
    if (exit_code != kCrashExit)
        throw std::runtime_error("fast frontier child did not reach " + std::string(point) + " exit=" + std::to_string(exit_code));
    // Leave the recovered frontier untouched while checking its replay.
    TableCatalog catalog(CrashConfig(directory.path(), DurabilityMode::kFsyncWal));
    auto table = catalog.Require("default");
    const auto slots = table->ListFeedSlots();
    assert(slots.size() == 1U && slots.front().name == "consumer");
    const auto start = slots.front().position;
    std::uint64_t revision;
    {
        const auto lease = table->Acquire();
        assert(((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U) == shared_log);
        const auto state = lease->store().ReadChunkState(0, 0);
        assert(txn_test::CounterOf(state) == 11U);
        revision = state.version;
    }
    assert(revision > start.revision);
    assert(slots.front().durable_watermark == (replaced ? revision : start.revision));
    const std::vector<Row> expected{{std::nullopt, 11U}};
    if (!replaced) {
        assert(Rows(*table, start, {}).empty());
        FeedSlotTestAccess::Sync(*table);
    }
    assert(Rows(*table, start, expected).front().revision == revision);
}

std::map<std::filesystem::path, std::vector<std::uint8_t>> Bases(const std::filesystem::path& root) {
    std::map<std::filesystem::path, std::vector<std::uint8_t>> images;
    const auto directory = root / "tables" / "default" / kFeedArchiveDirName;
    if (std::filesystem::exists(directory)) for (const auto& item : std::filesystem::directory_iterator(directory))
        if (item.path().extension() == ".chk") images.emplace(item.path(), LoadFile(item.path()));
    return images;
}

void Case(const std::string& executable, DurabilityMode mode, bool base, bool empty, const char* point) {
    test::ScopedTempDir directory("chunkdb-feed-slot-crash");
    std::cout << DurabilityModeName(mode) << " base=" << base << " empty=" << empty << ' ' << point
              << " " << directory.path().string() << '\n' << std::flush;
    const auto config = CrashConfig(directory.path(), mode);
    FeedPosition start;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        if (base) {
            auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 0, Bits(7U));
            lease->store().CheckpointForTests(0, 0);
        }
        start = table->CreateFeedSlot("consumer").position;
    }
    std::cout << "phase=child base=" << base << " empty=" << empty << '\n' << std::flush;
    const auto exit_code = RunChild(executable, {"--crash", directory.path().string(), DurabilityModeName(mode), point,
                                               empty ? "empty" : "present"});
    if (exit_code != kCrashExit)
        throw std::runtime_error("crash child did not reach " + std::string(point) + " mode=" + DurabilityModeName(mode) +
            " base=" + std::to_string(base) + " empty=" + std::to_string(empty) + " exit=" + std::to_string(exit_code));
    std::cout << "phase=recovery " << point << '\n' << std::flush;
    std::vector<Row> expected{{base ? std::optional<std::uint32_t>{7U} : std::nullopt, 11U}, {11U, 22U}};
    if (empty) expected.emplace_back(22U, std::nullopt);
    std::vector<FeedPosition> original;
    {
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        const auto slots = table->ListFeedSlots();
        assert(slots.size() == 1U && slots[0].position == start);
        {
            auto lease = table->Acquire();
            const auto state = lease->store().ReadChunkState(0, 0);
            assert(txn_test::CounterOf(state) == (empty ? 0U : 22U));
            assert(BlockPresent(state.presence_bitmap, 0U) != empty);
        }
        FeedSlotTestAccess::Sync(*table);
        // Read before retrying publication: this exercises the live WAL with
        // a newly published current image and the old linked base image.
        original = Rows(*table, start, expected);
        const auto bases = Bases(directory.path());
        {
            auto lease = table->Acquire();
            lease->store().CheckpointForTests(0, 0);
        }
        FeedSlotTestAccess::Sync(*table);
        assert(Rows(*table, start, expected) == original);
        for (const auto& [path, bytes] : bases) assert(std::filesystem::exists(path) && LoadFile(path) == bytes);
        {
            ScopedWriteUser identity("alice");
            auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 0, Bits(33U));
        }
        FeedSlotTestAccess::Sync(*table);
    }
    expected.emplace_back(empty ? std::nullopt : std::optional<std::uint32_t>{22U}, 33U);
    {
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        const auto all = Rows(*table, start, expected);
        assert(std::equal(original.begin(), original.end(), all.begin()));
        auto lease = table->Acquire();
        assert(txn_test::CounterOf(lease->store().ReadChunkState(0, 0)) == 33U);
    }
}

void TransactionMetadataFollowsCommitPoint(const std::string& executable) {
    constexpr const char* after_first_frame = "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES";
    constexpr std::pair<const char*, bool> points[]{
        {after_first_frame, false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", true},
    };
    for (const auto mode : kModes) for (const auto& [point, committed] : points) {
        test::ScopedTempDir directory("chunkdb-feed-commit-metadata-crash");
        const auto config = CrashConfig(directory.path(), mode);
        FeedPosition start;
        const auto [geometry, features] = [&] {
            TableCatalog catalog(config);
            const auto table = CreateDefault(catalog);
            start = table->CreateFeedSlot("consumer").position;
            const auto lease = table->Acquire();
            return std::pair{lease->store().geometry(), lease->store().features()};
        }();
        const auto exit_code = RunChild(executable, {"--crash-publish", directory.path().string(), DurabilityModeName(mode), point});
        if (exit_code != kCrashExit)
            throw std::runtime_error("metadata crash child did not reach " + std::string(point) + " mode=" +
                DurabilityModeName(mode) + " exit=" + std::to_string(exit_code));
        if (std::string_view(point) == after_first_frame) {
            const auto root = directory.path() / "tables/default";
            const auto wal = LoadFile(ChunkWalPath(root, geometry, {0, 0}));
            const auto header = ChunkWalHeaderBytes(geometry.dims());
            assert(wal.size() > header && !std::filesystem::exists(ChunkWalPath(root, geometry, {1, 0})));
            const std::vector<std::uint8_t> frame(wal.begin() + static_cast<std::ptrdiff_t>(header), wal.end());
            assert(InspectFeedFrame(frame, geometry, features).tag == kTransactionTag);
        }

        TableCatalog catalog(config);
        const auto table = catalog.Find("default");
        std::uint64_t revision = 0U, following_revision = 0U;
        {
            const auto lease = table->Acquire();
            auto& store = lease->store();
            const auto first = store.ReadChunkState(0, 0);
            const auto second = store.ReadChunkState(1, 0);
            assert(BlockPresent(first.presence_bitmap, 0U) == committed);
            assert(BlockPresent(second.presence_bitmap, 0U) == committed);
            assert(txn_test::CounterOf(first) == (committed ? 11U : 0U));
            assert(txn_test::CounterOf(second) == (committed ? 22U : 0U));
            assert(first.version == second.version);
            revision = first.version;
            // Advance the durable frontier beyond the crashed transaction
            // so replay would expose any frames that escaped rollback.
            store.SetBlockBits(8, 0, Bits(33U));
            following_revision = store.GetChunkVersion(2, 0);
        }
        FeedSlotTestAccess::Sync(*table);
        auto reader = table->ReadFeedArchive(start);
        if (committed) {
            const auto entry = reader.Next();
            assert(entry && entry->position.revision == revision && revision > start.revision);
            assert(entry->blocks.size() == 2U && entry->messages.size() == 1U);
            assert(entry->messages.front() == kTransactionMessage);
            assert(entry->tag && *entry->tag == kTransactionTag);
            assert(entry->protocol_frame && entry->protocol_frame->find("$7\r\n" + kTransactionTag + "\r\n") != std::string::npos);
        }
        const auto following = reader.Next();
        assert(following && following->position.revision == following_revision);
        assert(following->blocks.size() == 1U && following->messages.empty() && !following->tag);
        assert(!reader.Next());
    }
}

void BlockBatchMessageFollowsCommitPoint(const std::string& executable) {
    const auto expect_row = [](const std::optional<std::vector<ColumnValue>>& row,
                              std::uint64_t n, std::string_view note) {
        assert(row && row->size() == 2U);
        assert(std::get<std::uint64_t>((*row)[0]) == n);
        assert(std::get<std::string>((*row)[1]) == note);
    };
    for (const auto mode : kModes) for (const bool committed : {false, true}) {
        const auto* point = committed ? "CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_COMMIT_PUBLISH_ONCE" :
            "CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_COMMIT_PUBLISH_ONCE";
        test::ScopedTempDir directory("chunkdb-feed-block-batch-crash");
        const auto config = BlockBatchCrashConfig(directory.path(), mode);
        FeedPosition start;
        {
            auto catalog = std::make_shared<TableCatalog>(config);
            CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
            SessionState session;
            assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
            assert(engine.Execute(session,
                "CREATE TABLE edits (n u8, note text(8) NULL) CHUNK 2 x 2\r\n") == "+OK\r\n");
            assert(engine.Execute(session, "SET BLOCK 0 0 IN edits n=1, note='old'\r\n").starts_with(":"));
            assert(engine.Execute(session, "SET BLOCK 1 0 IN edits n=2, note='delete'\r\n").starts_with(":"));
            start = catalog->Require("edits")->CreateFeedSlot("consumer").position;
        }
        const auto exit_code = RunChild(executable,
            {"--crash-block-batch", directory.path().string(), DurabilityModeName(mode), point});
        if (exit_code != kCrashExit)
            throw std::runtime_error("block batch crash child did not reach " + std::string(point) +
                " mode=" + DurabilityModeName(mode) + " exit=" + std::to_string(exit_code));

        TableCatalog catalog(config);
        const auto table = catalog.Require("edits");
        std::uint64_t revision = 0U, following_revision = 0U;
        {
            const auto lease = table->Acquire();
            auto& store = lease->store();
            expect_row(store.GetBlock(0, 0), committed ? 11U : 1U, committed ? "new" : "old");
            const auto second = store.GetBlock(1, 0);
            if (committed) assert(!second);
            else expect_row(second, 2U, "delete");
            revision = store.GetChunkVersion(0, 0);
            // Flush a later commit so an escaped batch frame would be visible.
            std::vector<ColumnAssignment> values(1U);
            values.front().column = "n";
            values.front().value.emplace<std::uint64_t>(33U);
            store.SetBlock(2, 0, values);
            following_revision = store.GetChunkVersion(1, 0);
        }
        FeedSlotTestAccess::Sync(*table);
        auto reader = table->ReadFeedArchive(start);
        if (committed) {
            const auto entry = reader.Next();
            assert(entry && entry->position.revision == revision && revision > start.revision);
            assert(entry->blocks.size() == 2U && entry->messages.size() == 1U);
            assert(entry->messages.front() == kTransactionMessage);
            const auto& updated = entry->blocks[0];
            const auto& deleted = entry->blocks[1];
            assert(updated.x == 0 && deleted.x == 1 && !deleted.after);
            expect_row(updated.before, 1U, "old");
            expect_row(updated.after, 11U, "new");
            expect_row(deleted.before, 2U, "delete");
        }
        const auto following = reader.Next();
        assert(following && following->position.revision == following_revision && following->messages.empty());
        assert(!reader.Next());
    }
}

CatalogConfig LiveCheckpointConfig(const std::filesystem::path& path) {
    auto config = Config(path);
    config.default_options.checkpoint_update_interval = 1U;
    config.default_options.wal_group_commit_updates = 8U;
    return config;
}

[[noreturn]] void CrashAfterLiveCheckpointDelivery(const std::filesystem::path& root, bool exhausted) {
    const auto config = LiveCheckpointConfig(root / "primary");
    constexpr auto last_ceiling = std::numeric_limits<std::uint64_t>::max();
    if (exhausted) {
        { TableCatalog catalog(config); (void)feed_test::CreateDefault(catalog); }
        AtomicWrite(config.data_dir / "tables/default/chunkdb.version",
            SerializeVersionClockRecord(last_ceiling - 65536U), true, true);
    }
    TableCatalog primary(config);
    const auto table = exhausted ? primary.Require("default") : feed_test::CreateDefault(primary);
    auto ordinary = table->SubscribeFeed();
    auto replica = table->SubscribeFeed({.replication = true});
    auto lease = table->Acquire();
    auto& store = lease->store();

    auto token = store.ReserveChunkVersionForTests();
    const auto ceiling = store.VersionClockCeilingForTests();
    if (exhausted) {
        assert(ceiling == last_ceiling);
    } else {
        const auto extension_at = token + (ceiling - token) / 2U;
        store.ArmVersionClockExtensionPauseForTests();
        while (token < extension_at) token = store.ReserveChunkVersionForTests();
        assert(store.WaitForVersionClockExtensionPauseForTests());
    }
    while (token < ceiling - 2U) token = store.ReserveChunkVersionForTests();

    store.ArmCheckpointPublishAttemptForTests(/*pause=*/true);
    std::thread writer([&] { store.SetBlockBits(0, 0, Bits(1U)); });
    assert(store.WaitForCheckpointPublishAttemptForTests());
    const auto change = Next(*ordinary);
    assert(change->kind == FeedEntry::Kind::kChange && change->position.revision == ceiling - 1U);
    assert(store.VersionClockCeilingForTests() == ceiling && store.RuntimeStats().wal_batch_flushes == 0U);

    const auto replication = Next(*replica);
    assert(replication->kind == FeedEntry::Kind::kReplication && replication->position == change->position);
    auto follower = std::make_shared<TableCatalog>(Config(root / "follower"));
    (void)follower->Create("default", [&] {
        return TableDefinition{.geometry = store.geometry().config(), .options = follower->default_options(),
            .schema = std::nullopt, .follower_epoch = table->store_id()};
    });
    if (exhausted) {
        follower.reset();
        AtomicWrite(root / "follower/tables/default/chunkdb.version", SerializeVersionClockRecord(last_ceiling), true, true);
        follower = std::make_shared<TableCatalog>(Config(root / "follower"));
    }
    CommandEngine engine(EngineConfig{.require_auth = false}, follower);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    assert(replication->protocol_frame);
    const std::vector<std::optional<std::string>> parameters{*replication->protocol_frame};
    assert(engine.Execute(session, "APPLY $1\r\n", parameters) == "+applied\r\n");
    ExitAbruptly(kCrashExit);
}

void RecoverAfterLiveCheckpointDelivery(const std::string& executable, bool exhausted) {
    test::ScopedTempDir directory("chunkdb-feed-live-checkpoint-crash");
    const auto root = directory.path();
    assert(RunChild(executable, {"--crash-live-checkpoint", root.string(), exhausted ? "exhausted" : "extendable"}) == kCrashExit);
    const auto table_dir = root / "primary" / "tables" / "default";
    std::uint64_t ceiling = 0U;
    assert(TryParseVersionClockRecord(LoadFile(table_dir / "chunkdb.version"), &ceiling));
    const auto manifest = ReadStoreManifest(table_dir);
    assert(manifest);
    const FeedPosition lost{manifest->store_id, ceiling - 1U};

    for (const bool reopened : {false, true}) {
        TableCatalog primary(LiveCheckpointConfig(root / "primary"));
        const auto table = primary.Require("default");
        {
            const auto lease = table->Acquire();
            assert(!lease->store().BlockExists(0, 0));
            assert(lease->store().CompletedRevision() == lost.revision);
        }
        auto resumed = table->SubscribeFeed({.after = lost});
        const auto resync = Next(*resumed);
        assert(resync->kind == FeedEntry::Kind::kResync && resync->position == lost);
        auto relay = table->SubscribeFeed({.after = lost, .replication = true});
        assert(Next(*relay)->kind == FeedEntry::Kind::kResync);
        assert(LoadFile(table_dir / "chunkdb.version") == SerializeVersionClockRecord(ceiling));
        if (reopened && !exhausted) {
            table->Acquire()->store().SetBlockBits(0, 0, Bits(2U));
            const auto following = Next(*resumed);
            assert(following->kind == FeedEntry::Kind::kChange && following->position.revision == ceiling);
            assert(following->blocks.size() == 1U);
            assert(!following->blocks[0].before && MatchesBitsRow(following->blocks[0].after, 2U));
            auto rebuilding = table->SubscribeFeed({.after = following->position});
            assert(!rebuilding->Next());
        }
    }

    TableCatalog follower(Config(root / "follower"));
    const auto mirrored = follower.Require("default")->Acquire();
    assert(mirrored->store().GetChunkVersion(0, 0) == lost.revision);
    assert(mirrored->store().GetBlockBits(0, 0) == Bits(1U));
}

[[noreturn]] void CrashAfterCreate(const std::filesystem::path& root) {
    TableCatalog catalog(LiveCheckpointConfig(root));
    (void)catalog.Create("old", txn_test::Config({}).geometry, catalog.default_options());
    catalog.Require("old")->Acquire()->store().SetBlockBits(0, 0, Bits(1U));
    catalog.Drop("old");  // The next table's clock starts above one.
    (void)feed_test::CreateDefault(catalog);
    ExitAbruptly(kCrashExit);
}

// The decision to store a synced mode is durable, and the relaxed session
// that ran until then never closes.
[[noreturn]] void CrashChangingMode(const std::filesystem::path& root) {
    const auto catalog = std::make_shared<TableCatalog>(LiveCheckpointConfig(root));
    feed_test::CreateDefault(*catalog)->Acquire()->store().SetBlockBits(0, 0, Bits(1U));
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    txn_test::ScopedEnv armed("CHUNKDB_FAILPOINT_CRASH_MIGRATION_AFTER_DECISION_ONCE", "1");
    std::cerr << engine.Execute(session, "MIGRATE 'sync' ALTER TABLE default SET durability_mode = 'fsync-wal'\r\n");
    ExitAbruptly(1);
}

// The last position the crashed session can have delivered.
FeedPosition LastReserved(const std::filesystem::path& table_dir) {
    std::uint64_t ceiling = 0U;
    assert(TryParseVersionClockRecord(LoadFile(table_dir / "chunkdb.version"), &ceiling));
    const auto manifest = ReadStoreManifest(table_dir);
    assert(manifest);
    return {manifest->store_id, ceiling - 1U};
}

void ExpectResync(TableCatalog& catalog, const FeedPosition& after) {
    const auto table = catalog.Require("default");
    auto ordinary = table->SubscribeFeed({.after = after});
    assert(Next(*ordinary)->kind == FeedEntry::Kind::kResync);
    auto replica = table->SubscribeFeed({.after = after, .replication = true});
    assert(Next(*replica)->kind == FeedEntry::Kind::kResync);
}

std::string OpenError(const CatalogConfig& config) {
    try { TableCatalog catalog(config); } catch (const std::exception& error) { return error.what(); }
    return {};
}

void UncertainCutOutlivesTransitions(const std::string& executable) {
    const auto crash = [&](const std::filesystem::path& root, bool exhausted) {
        assert(RunChild(executable, {"--crash-live-checkpoint", root.string(), exhausted ? "exhausted" : "extendable"}) == kCrashExit);
        return LastReserved(root / "primary/tables/default");
    };
    {
        test::ScopedTempDir directory("chunkdb-feed-cut-alter");
        const auto lost = crash(directory.path(), false);
        const auto config = LiveCheckpointConfig(directory.path() / "primary");
        TableOptionsUpdate synced;
        synced.durability_mode = DurabilityMode::kFsyncWal;
        {
            TableCatalog catalog(config);
            catalog.SetOptions("default", synced);
            ExpectResync(catalog, lost);
        }
        TableCatalog reopened(config);
        assert(reopened.Require("default")->Info().options.durability_mode == DurabilityMode::kFsyncWal);
        ExpectResync(reopened, lost);
    }
    {
        // A writer that cannot serve a watch still erases the crash evidence.
        test::ScopedTempDir directory("chunkdb-feed-cut-shared");
        const auto lost = crash(directory.path(), false);
        const auto config = LiveCheckpointConfig(directory.path() / "primary");
        {
            auto shared = config;
            shared.allow_multiple_processes = true;
            TableCatalog catalog(shared);
        }
        TableCatalog reopened(config);
        ExpectResync(reopened, lost);
    }
    {
        test::ScopedTempDir directory("chunkdb-feed-cut-mode-crash");
        assert(RunChild(executable, {"--crash-mode-change", directory.path().string()}) == kCrashExit);
        const auto table_dir = directory.path() / "tables/default";
        const auto last = LastReserved(table_dir);
        assert(ReadFeedRecoveryCeiling(table_dir) == last.revision + 1U);
        TableCatalog catalog(LiveCheckpointConfig(directory.path()));
        assert(catalog.Require("default")->Info().options.durability_mode == DurabilityMode::kFsyncWal);
        ExpectResync(catalog, last);
    }
}

void RecoveryRecordGuardsTheClock(const std::string& executable, bool exhausted) {
    test::ScopedTempDir directory("chunkdb-feed-cut-clock");
    assert(RunChild(executable, {"--crash-live-checkpoint", directory.path().string(), exhausted ? "exhausted" : "extendable"}) == kCrashExit);
    const auto config = LiveCheckpointConfig(directory.path() / "primary");
    const auto table_dir = config.data_dir / "tables/default";
    const auto lost = LastReserved(table_dir);
    { TableCatalog recovered(config); }
    const auto record_path = table_dir / kFeedRecoveryFileName;
    const auto record = LoadFile(record_path);
    const auto clock = LoadFile(table_dir / "chunkdb.version");
    const auto verify = [&] {
        std::ostringstream findings;
        const auto errors = VerifyDataDirectory(config.data_dir, findings).errors;
        assert((errors == 0U) == (findings.str().find("VERIFY error") == std::string::npos));
        return findings.str();
    };
    assert(verify().find("VERIFY error") == std::string::npos);

    // Damage stops the writer, the verifier and the rebuild alike.
    assert(record.size() > 8U);
    auto truncated = record, corrupt = record;
    truncated.resize(record.size() - 1U);
    auto& last = corrupt.at(record.size() - 1U);
    last = static_cast<std::uint8_t>(last ^ 0xFFU);
    for (const auto& damaged : {truncated, corrupt}) {
        AtomicWrite(record_path, damaged, true, true);
        assert(OpenError(config).find("invalid live watch recovery record") != std::string::npos);
        assert(verify().find("feed_recovery_invalid") != std::string::npos);
        std::ostringstream findings;
        bool refused = false;
        try { (void)RebuildVersionClock(config.data_dir, findings); }
        catch (const std::runtime_error& error) {
            refused = std::string(error.what()).find("no clock was changed") != std::string::npos;
        }
        assert(refused && LoadFile(table_dir / "chunkdb.version") == clock);
    }
    AtomicWrite(record_path, record, true, true);

    // The record proves reservations the empty table's other files do not.
    AtomicWrite(table_dir / "chunkdb.version", SerializeVersionClockRecord(2U), true, true);
    assert(OpenError(config).find("live watch recovery record") != std::string::npos);
    assert(verify().find("version_clock_invalid") != std::string::npos);
    std::filesystem::remove(table_dir / "chunkdb.version");
    std::filesystem::remove(table_dir / ".chunkdb.initialized");
    assert(OpenError(config).find("rebuild-version-clock") != std::string::npos);
    assert(verify().find("version_bookkeeping_missing") != std::string::npos);
    std::ostringstream findings;
    const auto rebuilt = RebuildVersionClock(config.data_dir, findings);
    assert(rebuilt.size() == 1U && rebuilt.front().rewritten && rebuilt.front().highest_revision == lost.revision);
    assert(rebuilt.front().ceiling == (exhausted ? std::numeric_limits<std::uint64_t>::max()
                                                 : lost.revision + kRebuiltVersionClockMargin));
    TableCatalog reopened(config);
    ExpectResync(reopened, lost);
}

void BackupAfterRecoveryRejectsTheLostPosition(const std::string& executable, bool exhausted) {
    test::ScopedTempDir directory("chunkdb-feed-cut-backup");
    const auto root = std::filesystem::canonical(directory.path());
    assert(RunChild(executable, {"--crash-live-checkpoint", root.string(), exhausted ? "exhausted" : "extendable"}) == kCrashExit);
    const auto lost = LastReserved(root / "primary/tables/default");
    FeedPosition fork{lost.epoch, 0U};
    {
        TableCatalog recovered(LiveCheckpointConfig(root / "primary"));
        const auto backup = recovered.BackupTo(root / "directory", {});
        assert(backup.tables.size() == 1U);
        fork.revision = backup.tables.front().revision;
        std::ofstream output(root / "stream", std::ios::binary);
        const auto stream = recovered.BackupStream({});
        for (auto fragment = stream->Next();; fragment = stream->Next()) {
            output.write(reinterpret_cast<const char*>(fragment.bytes.data()), static_cast<std::streamsize>(fragment.bytes.size()));
            if (fragment.last) break;
        }
        output.close();
        assert(output);
    }
    assert(fork.revision == lost.revision + (exhausted ? 0U : 1U));
    for (const std::string_view form : {"directory", "stream"}) {
        const auto target = root / ("restored-" + std::string(form));
        RestoreBackup(root / form, target);
        TableCatalog restored(LiveCheckpointConfig(target));
        assert(!restored.Require("default")->Acquire()->store().BlockExists(0, 0));
        const auto table = restored.Require("default");
        // No lost write can hold a reserved cut, so that fork stays usable.
        auto resumed = table->SubscribeFeed({.after = fork});
        if (exhausted) assert(Next(*resumed)->kind == FeedEntry::Kind::kResync);
        else {
            assert(!resumed->Next() && resumed->position().revision == fork.revision);
            ExpectResync(restored, lost);
        }
    }
}

void EmptyBaselineSurvivesCrash(const std::string& executable) {
    test::ScopedTempDir directory("chunkdb-feed-cut-empty");
    assert(RunChild(executable, {"--crash-after-create", directory.path().string()}) == kCrashExit);
    const auto last = LastReserved(directory.path() / "tables/default");
    assert(last.revision > 0U);
    TableCatalog catalog(LiveCheckpointConfig(directory.path()));
    const auto table = catalog.Require("default");
    auto replica = table->SubscribeFeed({.after = FeedPosition{last.epoch, 0U}, .replication = true});
    assert(!replica->Next() && replica->position().revision == last.revision);
    ExpectResync(catalog, last);
    table->Acquire()->store().SetBlockBits(0, 0, Bits(1U));
    const auto first = Next(*replica);
    assert(first->kind == FeedEntry::Kind::kReplication && first->position.revision == last.revision + 1U);
}
}  // namespace

int main(int argc, char** argv) {
#ifdef _WIN32
    SetErrorMode(SEM_FAILCRITICALERRORS | SEM_NOGPFAULTERRORBOX);
    _set_error_mode(_OUT_TO_STDERR);
#endif
    if (argc == 2 && std::string_view(argv[1]) == "--wait-child") {
        std::promise<void> never;
        never.get_future().wait();
        return 3;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--exit-busy") ExitWhileBusy(argv[2]);
    try {
        if (argc == 4 && std::string_view(argv[1]) == "--crash-live-checkpoint")
            CrashAfterLiveCheckpointDelivery(argv[2], std::string_view(argv[3]) == "exhausted");
        if (argc == 3 && std::string_view(argv[1]) == "--crash-after-create") CrashAfterCreate(argv[2]);
        if (argc == 3 && std::string_view(argv[1]) == "--crash-mode-change") CrashChangingMode(argv[2]);
        if (argc == 6 && std::string_view(argv[1]) == "--crash")
            return Crash(argv[2], ParseDurabilityMode(argv[3]), argv[4], std::string_view(argv[5]) == "empty");
        if (argc == 5 && std::string_view(argv[1]) == "--crash-publish")
            return CrashPublishingTransaction(argv[2], ParseDurabilityMode(argv[3]), argv[4]);
        if (argc == 5 && std::string_view(argv[1]) == "--partition-crash") return PartitionCrash(argv[2], argv[3], argv[4]);
        if (argc == 5 && std::string_view(argv[1]) == "--crash-fast-frontier")
            return CrashPublishingFastFrontier(argv[2], argv[3], std::string_view(argv[4]) == "shared");
        if (argc == 5 && std::string_view(argv[1]) == "--crash-block-batch")
            return CrashPublishingBlockBatch(argv[2], ParseDurabilityMode(argv[3]), argv[4]);
        assert(argc == 1);
        for (const bool exhausted : {false, true}) {
            RecoverAfterLiveCheckpointDelivery(std::filesystem::absolute(argv[0]).string(), exhausted);
            RecoveryRecordGuardsTheClock(std::filesystem::absolute(argv[0]).string(), exhausted);
            BackupAfterRecoveryRejectsTheLostPosition(std::filesystem::absolute(argv[0]).string(), exhausted);
        }
        UncertainCutOutlivesTransitions(std::filesystem::absolute(argv[0]).string());
        EmptyBaselineSurvivesCrash(std::filesystem::absolute(argv[0]).string());
        ChildDeadline(std::filesystem::absolute(argv[0]).string());
        ExitWhileBusyEnds(std::filesystem::absolute(argv[0]).string());
        std::size_t count = 0U;
        for (const auto mode : kModes) for (const bool base : {false, true}) for (const bool empty : {false, true})
            for (const auto* point : kPoints) {
                Case(std::filesystem::absolute(argv[0]).string(), mode, base, empty, point);
                ++count;
            }
        std::cout << count << " archive crash scenarios passed\n";
        TransactionMetadataFollowsCommitPoint(std::filesystem::absolute(argv[0]).string());
        for (const auto* point : kRecordPoints)
            for (const std::string_view step : {"create", "ack"}) PartitionCase(std::filesystem::absolute(argv[0]).string(), point, step);
        std::cout << "partition record crash scenarios passed\n";
        for (const bool shared_log : {false, true}) {
            FastFrontierRecordCrash(std::filesystem::absolute(argv[0]).string(), kRecordPoints[0], false, shared_log);
            FastFrontierRecordCrash(std::filesystem::absolute(argv[0]).string(), kRecordPoints[1], true, shared_log);
        }
        BlockBatchMessageFollowsCommitPoint(std::filesystem::absolute(argv[0]).string());
    } catch (const std::exception& error) {
        std::cerr << "FAIL feed_slots_crash: " << error.what() << '\n';
        return 1;
    }
}
