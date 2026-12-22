#include <cassert>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "../src/shared_file_input.hpp"
#include "chunkdb/logging.hpp"
#include "test_utils.hpp"
#include "../src/process_lock.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <csignal>
#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace {

using Clock = std::chrono::steady_clock;

std::filesystem::path TempDataDir(const std::string& suffix) {
    const auto base = std::filesystem::temp_directory_path();
    const auto tick = static_cast<long long>(
        std::filesystem::file_time_type::clock::now().time_since_epoch().count());
    return base / ("chunkdb-process-lock-test-" + suffix + "-" + std::to_string(tick));
}

chunkdb::StoreConfig BuildConfig(
    const std::filesystem::path& path,
    chunkdb::AccessMode mode = chunkdb::AccessMode::kReadWrite,
    bool allow_multi = false) {
    return chunkdb::StoreConfig{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = path,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 8,
        .checkpoint_wal_bytes = 256,
        .wal_group_commit_updates = 1,
        .max_loaded_chunks = 64,
        .allow_multiple_processes = allow_multi,
        .access_mode = mode,
    };
}

std::filesystem::path LockDir(const std::filesystem::path& data_dir) {
    return data_dir / ".chunkdb.lock";
}

std::filesystem::path WriterMetaPath(const std::filesystem::path& data_dir) {
    return LockDir(data_dir) / "writer.meta";
}

std::optional<std::unordered_map<std::string, std::string>> ReadKvFile(const std::filesystem::path& path) try {
    // Allow the heartbeat to replace the name while this handle reads it.
    chunkdb::SharedFileInput in(path);
    in.exceptions(std::ios::badbit);
    std::unordered_map<std::string, std::string> map;
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) {
            continue;
        }
        const std::size_t eq = line.find('=');
        if (eq == std::string::npos || eq == 0 || eq + 1 >= line.size()) {
            continue;
        }
        map.emplace(line.substr(0, eq), line.substr(eq + 1));
    }
    return map;
} catch (const std::system_error& error) {
    if (error.code() == std::errc::no_such_file_or_directory) return std::nullopt;
#ifdef _WIN32
    if (error.code().category() == std::system_category() &&
        (error.code().value() == ERROR_FILE_NOT_FOUND || error.code().value() == ERROR_PATH_NOT_FOUND ||
         error.code().value() == ERROR_SHARING_VIOLATION || error.code().value() == ERROR_DELETE_PENDING))
        return std::nullopt;
#endif
    throw;
}

std::unordered_map<std::string, std::string> WaitReadMeta(
    const std::filesystem::path& data_dir,
    std::chrono::milliseconds timeout = std::chrono::milliseconds(2000)) {
    const auto deadline = Clock::now() + timeout;
    const auto meta_path = WriterMetaPath(data_dir);

    while (Clock::now() < deadline) {
        auto map = ReadKvFile(meta_path);
        if (map && map->contains("session_id") && map->contains("pid") && map->contains("heartbeat_ms"))
            return std::move(*map);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    throw std::runtime_error("timed out waiting for writer metadata");
}

void WriteTextFile(const std::filesystem::path& path, std::string_view text) {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    assert(out.is_open());
    out.write(text.data(), static_cast<std::streamsize>(text.size()));
    out.flush();
    assert(out.good());
}

void TestSecondWriterBlockedAndReaderAllowed() {
    chunkdb::test::ScopedTempDir temp_dir("chunkdb-process-lock-test-second-writer");
    const auto& data_dir = temp_dir.path();

    auto first = std::make_unique<chunkdb::ChunkStore>(BuildConfig(data_dir));
    first->SetBlockBits(0, 0, "1111");

    const auto meta = WaitReadMeta(data_dir);
    assert(meta.at("mode") == "writer");
    assert(!meta.at("host").empty());

    bool blocked = false;
    try {
        auto second = std::make_unique<chunkdb::ChunkStore>(BuildConfig(data_dir));
        (void)second;
    } catch (const std::exception& ex) {
        const std::string message = ex.what();
        // The same refusal on every platform.
        assert(message.find("already has an active writer") != std::string::npos);
        assert(message.find("lock_file=") != std::string::npos);
        assert(message.find("metadata=") != std::string::npos);
        blocked = true;
    }
    assert(blocked);

    auto reader = std::make_unique<chunkdb::ChunkStore>(
        BuildConfig(data_dir, chunkdb::AccessMode::kReadOnly));
    assert(reader->GetBlockBits(0, 0) == "1111");

    bool read_only_rejected_set = false;
    try {
        reader->SetBlockBits(0, 0, "0000");
    } catch (const std::exception&) {
        read_only_rejected_set = true;
    }
    assert(read_only_rejected_set);

    reader.reset();
    first.reset();

}

struct DeadWriter {
    DeadWriter() {
        chunkdb::SetWriterPidProbeForTests([](std::int64_t pid) {
            assert(pid == static_cast<std::int64_t>(chunkdb::CurrentProcessId()));
            return false;
        });
    }
    ~DeadWriter() { chunkdb::SetWriterPidProbeForTests(nullptr); }
};

void TestStaleLockTakeover() {
    DeadWriter dead;
    const auto data_dir = TempDataDir("stale-takeover");
    const auto lock_dir = LockDir(data_dir);
    const auto meta_path = WriterMetaPath(data_dir);

    std::filesystem::create_directories(lock_dir);
    WriteTextFile(
        meta_path,
        "session_id=stale-session\n"
        "pid=" + std::to_string(chunkdb::CurrentProcessId()) + "\n"
        "heartbeat_ms=1\n"
        "mode=writer\n");

    {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
        const auto meta = WaitReadMeta(data_dir);
        assert(meta.at("session_id") != "stale-session");
        assert(meta.at("mode") == "writer");
        writer.SetBlockBits(1, 1, "1010");
        assert(writer.GetBlockBits(1, 1) == "1010");
    }

    std::filesystem::remove_all(data_dir);
}

std::string UnixMillisNowText() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}

// The host a writer of this process records in writer.meta.
std::string LocalHost() {
    chunkdb::test::ScopedTempDir temp_dir("chunkdb-process-lock-test-local-host");
    chunkdb::ChunkStore writer(BuildConfig(temp_dir.path()));
    const auto meta = WaitReadMeta(temp_dir.path());
    const std::string host = meta.at("host");
    assert(!host.empty());
    return host;
}

std::size_t CountStaleMeta(const std::filesystem::path& data_dir) {
    std::size_t count = 0;
    for (const auto& entry : std::filesystem::directory_iterator(LockDir(data_dir))) {
        if (entry.path().filename().string().rfind("writer.meta.stale.", 0) == 0) {
            ++count;
        }
    }
    return count;
}

// Opens a writer over `meta`, which must be taken over: moved aside and
// replaced by this process's own metadata.
void ExpectTakeover(const std::string& suffix, const std::string& meta_text) {
    const std::string local_host = LocalHost();
    const auto data_dir = TempDataDir(suffix);
    WriteTextFile(WriterMetaPath(data_dir), meta_text);
    {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
        const auto meta = WaitReadMeta(data_dir);
        assert(meta.at("session_id") != "old-session");
        assert(meta.at("host") == local_host);
        assert(CountStaleMeta(data_dir) == 1U);
        writer.SetBlockBits(1, 1, "1010");
        assert(writer.GetBlockBits(1, 1) == "1010");
    }
    std::filesystem::remove_all(data_dir);
}

// Use the same PID with and without the injected death. Only a dead
// local writer's metadata should be archived.
void TestSameHostDeadPidTakeover() {
    const std::string metadata =
        "session_id=old-session\n"
        "pid=" + std::to_string(chunkdb::CurrentProcessId()) + "\n"
        "host=" + LocalHost() + "\n"
        "heartbeat_ms=" + UnixMillisNowText() + "\n"
        "mode=writer\n";
    {
        chunkdb::test::ScopedTempDir dir("chunkdb-live-writer");
        WriteTextFile(WriterMetaPath(dir.path()), metadata);
        chunkdb::ChunkStore writer(BuildConfig(dir.path()));
        assert(WaitReadMeta(dir.path()).at("session_id") != "old-session");
        assert(CountStaleMeta(dir.path()) == 0U);
    }
    DeadWriter dead;
    ExpectTakeover("same-host-dead-pid", metadata);
}

// Metadata without a host, written before hosts were recorded, keeps the
// pid check.
void TestMetadataWithoutHostTakeover() {
    DeadWriter dead;
    ExpectTakeover(
        "no-host-dead-pid",
        "version=1\n"
        "mode=writer\n"
        "session_id=old-session\n"
        "pid=" + std::to_string(chunkdb::CurrentProcessId()) + "\n"
        "heartbeat_ms=" + UnixMillisNowText() + "\n"
        "stale_after_ms=5000\n");
}

// A pid of another host means nothing here: a fresh heartbeat refuses the
// open regardless of local liveness, and the metadata stays as it was.
void TestOtherHostFreshHeartbeatRefused() {
    const auto data_dir = TempDataDir("other-host-fresh");
    const std::string meta_text =
        "session_id=other-session\n"
        "pid=42\n"
        "host=chunkdb-test-other-host\n"
        "heartbeat_ms=" + UnixMillisNowText() + "\n"
        "mode=writer\n";
    WriteTextFile(WriterMetaPath(data_dir), meta_text);

    bool refused = false;
    try {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
    } catch (const std::exception& ex) {
        const std::string message = ex.what();
        assert(message.find("already has an active writer on another host") != std::string::npos);
        assert(message.find("host=chunkdb-test-other-host") != std::string::npos);
        assert(message.find("session=other-session") != std::string::npos);
        refused = true;
    }
    assert(refused);
    std::string after;
    {
        std::ifstream in(WriterMetaPath(data_dir), std::ios::binary);
        after.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    }
    assert(after == meta_text);
    assert(CountStaleMeta(data_dir) == 0U);

    const std::string local_host = LocalHost();
    // The refused open released the OS lock: once the other writer is gone,
    // this host opens.
    std::filesystem::remove(WriterMetaPath(data_dir));
    {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
        assert(WaitReadMeta(data_dir).at("host") == local_host);
    }
    std::filesystem::remove_all(data_dir);
}

void TestOtherHostHeartbeatRefusesTakeover(std::string_view heartbeat) {
    chunkdb::test::ScopedTempDir directory("chunkdb-process-lock-other-heartbeat");
    const auto path = WriterMetaPath(directory.path());
    const std::string metadata = "session_id=other-session\npid=42\nhost=chunkdb-test-other-host\n"
                                 "heartbeat_ms=" + std::string(heartbeat) + "\nmode=writer\n";
    WriteTextFile(path, metadata);
    using Mode = chunkdb::ProcessLock::Mode;
    for (const auto mode : {Mode::kExclusive, Mode::kShared}) {
        bool refused = false;
        try {
            chunkdb::ProcessLock writer(directory.path(), mode);
        } catch (const std::runtime_error& error) {
            const std::string_view message(error.what());
            refused = message.find("already has an active writer on another host") != std::string_view::npos &&
                message.find("writer metadata must be cleared") != std::string_view::npos;
        }
        const auto retained = ReadKvFile(path);
        assert(refused && retained && retained->at("heartbeat_ms") == heartbeat);
        assert(CountStaleMeta(directory.path()) == 0U);
    }
}

void TestUnreadableWriterMetadataRefusesStartup() {
    chunkdb::test::ScopedTempDir directory("chunkdb-process-lock-unreadable-metadata");
    const auto path = WriterMetaPath(directory.path());
#ifdef _WIN32
    WriteTextFile(path, "session_id=other-session\npid=42\nhost=chunkdb-test-other-host\n"
                        "heartbeat_ms=" + UnixMillisNowText() + "\nmode=writer\n");
    const auto held = CreateFileW(path.c_str(), GENERIC_WRITE, FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                                  nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
    assert(held != INVALID_HANDLE_VALUE);
#else
    std::filesystem::create_directories(path.parent_path());
    std::filesystem::create_symlink("missing-writer-meta-target", path);
#endif
    bool refused = false;
    try {
        chunkdb::ProcessLock writer(directory.path());
    } catch (const std::system_error& error) {
        assert(std::string_view(error.what()).find("writer.meta") != std::string_view::npos);
#ifdef _WIN32
        assert(error.code() == std::error_code(ERROR_SHARING_VIOLATION, std::system_category()));
#else
        assert(error.code() == std::errc::too_many_symbolic_link_levels);
#endif
        refused = true;
    }
    assert(refused);
#ifdef _WIN32
    assert(CloseHandle(held) != 0);
    const auto retained = ReadKvFile(path);
    assert(retained && retained->at("session_id") == "other-session");
#else
    assert(std::filesystem::is_symlink(std::filesystem::symlink_status(path)));
#endif
    assert(CountStaleMeta(directory.path()) == 0U);
    assert(std::filesystem::remove(path));
    // The refused constructor must also release the OS lock.
    chunkdb::ProcessLock writer(directory.path());
    const auto published = ReadKvFile(path);
    assert(published && published->contains("heartbeat_ms"));
}

void TestCleanShutdownReleasesWriterOwnership() {
    const auto data_dir = TempDataDir("clean-shutdown");
    std::string session_a;

    {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
        const auto meta = WaitReadMeta(data_dir);
        session_a = meta.at("session_id");
        assert(!session_a.empty());
    }
    const auto retained = ReadKvFile(WriterMetaPath(data_dir));
    assert(retained && retained->at("session_id") == session_a);

    // After clean shutdown, writer lock state should be removable/re-creatable.
    {
        chunkdb::ChunkStore writer_again(BuildConfig(data_dir));
        const auto meta = WaitReadMeta(data_dir);
        assert(meta.at("session_id") != session_a);
        // The previous session ended, but its process is still alive.
        assert(CountStaleMeta(data_dir) == 0U);
    }

    std::filesystem::remove_all(data_dir);
}

void TestOversizedWriterMetadataIsPreserved() {
    chunkdb::test::ScopedTempDir directory("chunkdb-process-lock-oversized-metadata");
    const auto path = WriterMetaPath(directory.path());
    std::mutex mutex;
    std::condition_variable ready;
    bool held = false;
    bool fail = false;
    const std::function<void()> hook = [&] {
        std::unique_lock lock(mutex);
        held = true;
        ready.notify_all();
        ready.wait(lock, [&] { return fail; });
        throw std::runtime_error("keep oversized writer metadata in place");
    };
    {
        chunkdb::ProcessLock writer(directory.path());
        // Replace the contents with a record still naming this session.
        // Pause asynchronous refresh while doing so.
        chunkdb::SetWriterHeartbeatBeforeReplaceHookForTests(&hook);
        std::unique_lock lock(mutex);
        assert(ready.wait_for(lock, std::chrono::seconds(5), [&] { return held; }));
        std::filesystem::resize_file(path, 4097U);
        fail = true;
        ready.notify_all();
    }
    chunkdb::SetWriterHeartbeatBeforeReplaceHookForTests(nullptr);
    assert(std::filesystem::file_size(path) == 4097U);
    bool refused = false;
    try {
        chunkdb::ProcessLock writer(directory.path());
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find("writer metadata exceeds 4096 bytes") != std::string_view::npos;
    }
    assert(refused && std::filesystem::file_size(path) == 4097U);
}

void TestHeartbeatDoesNotConsumeAtomicWriteFailpoints() {
    // The heartbeat thread rewrites writer.meta through AtomicWrite every
    // 250 ms. Failpoints armed for data-path writes must survive those
    // background writes, including failures at replacement.
    chunkdb::test::ScopedTempDir temp_dir("chunkdb-process-lock-test-heartbeat-failpoint");
    const auto& data_dir = temp_dir.path();
    constexpr const char* kFailpoints[] = {
        "CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_WRITE_FAIL_ONCE",
        "CHUNKDB_FAILPOINT_ATOMIC_REPLACE_TRANSIENT_ONCE",
        "CHUNKDB_FAILPOINT_ATOMIC_REPLACE_DISK_FULL_ONCE",
    };

    auto writer = std::make_unique<chunkdb::ProcessLock>(data_dir);
    const auto before = WaitReadMeta(data_dir);
    const std::string heartbeat_before = before.at("heartbeat_ms");

    for (const auto* failpoint : kFailpoints) {
#ifdef _WIN32
        assert(_putenv_s(failpoint, "1") == 0);
#else
        assert(setenv(failpoint, "1", 1) == 0);
#endif
    }

    // Wait for at least two heartbeat rewrites after arming the failpoint.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    int advanced = 0;
    std::string last_seen = heartbeat_before;
    while (advanced < 2 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        const auto meta = ReadKvFile(WriterMetaPath(data_dir));
        if (!meta) continue;
        const auto it = meta->find("heartbeat_ms");
        if (it != meta->end() && it->second != last_seen) {
            last_seen = it->second;
            ++advanced;
        }
    }
    assert(advanced >= 2);

    writer.reset();
    for (const auto* failpoint : kFailpoints) {
        const auto* still_armed = std::getenv(failpoint);
        assert(still_armed != nullptr && still_armed[0] != '\0');
#ifdef _WIN32
        assert(_putenv_s(failpoint, "") == 0);
#else
        assert(unsetenv(failpoint) == 0);
#endif
    }
}

void TestWriterHeartbeatWatchdog(bool block_refresh) {
    chunkdb::test::ScopedTempDir directory("chunkdb-process-lock-heartbeat-watchdog");
    enum class Event { kFailed, kDegraded, kRecovered };
    std::mutex mutex;
    std::condition_variable changed;
    bool hold_refresh = true;
    bool refresh_blocked = false;
    std::vector<Event> events;
    const std::function<void()> before_replace = [&] {
        std::unique_lock lock(mutex);
        if (!hold_refresh) return;
        if (!block_refresh) throw std::runtime_error("injected heartbeat replacement failure");
        refresh_blocked = true;
        changed.notify_all();
        changed.wait(lock, [&] { return !hold_refresh; });
    };
    const auto previous_level = chunkdb::GetLogLevel();
    chunkdb::SetLogLevel(chunkdb::LogLevel::kWarn);
    chunkdb::SetLogSinkForTests([&](const std::string& line) {
        std::lock_guard lock(mutex);
        if (line.find("failed to update writer heartbeat") != std::string::npos) events.push_back(Event::kFailed);
        if (line.find("writer heartbeat degraded") != std::string::npos) events.push_back(Event::kDegraded);
        if (line.find("writer heartbeat recovered") != std::string::npos) events.push_back(Event::kRecovered);
        changed.notify_all();
    });
    chunkdb::SetWriterHeartbeatBeforeReplaceHookForTests(&before_replace);
    {
        chunkdb::ProcessLock writer(directory.path());
        std::unique_lock lock(mutex);
        if (block_refresh)
            assert(changed.wait_for(lock, std::chrono::seconds(5), [&] { return refresh_blocked; }));
        const std::vector<Event> expected_before_release = block_refresh
            ? std::vector{Event::kDegraded} : std::vector{Event::kFailed, Event::kDegraded};
        assert(changed.wait_for(lock, std::chrono::seconds(15),
            [&] { return events.size() >= expected_before_release.size(); }));
        assert(events == expected_before_release);

        hold_refresh = false;
        changed.notify_all();
        assert(changed.wait_for(lock, std::chrono::seconds(5),
            [&] { return events.size() > expected_before_release.size(); }));
        auto expected = expected_before_release;
        expected.push_back(Event::kRecovered);
        assert(events == expected);
    }
    chunkdb::SetWriterHeartbeatBeforeReplaceHookForTests(nullptr);
    chunkdb::ResetLogSinkForTests();
    chunkdb::SetLogLevel(previous_level);
}

void TestBlockedLogSinkDoesNotStopHeartbeat() {
    chunkdb::test::ScopedTempDir directory("chunkdb-process-lock-blocked-log");
    std::mutex mutex;
    std::condition_variable changed;
    std::size_t attempts = 0U;
    bool sink_blocked = false;
    bool unblock = false;
    const std::function<void()> hook = [&] {
        std::lock_guard lock(mutex);
        ++attempts;
        changed.notify_all();
        if (attempts == 1U) throw std::runtime_error("fail the first heartbeat refresh");
    };
    const auto level = chunkdb::GetLogLevel();
    chunkdb::SetLogLevel(chunkdb::LogLevel::kWarn);
    chunkdb::SetLogSinkForTests([&](const std::string& line) {
        if (line.find("failed to update writer heartbeat") == std::string::npos) return;
        std::unique_lock lock(mutex);
        sink_blocked = true;
        changed.notify_all();
        changed.wait(lock, [&] { return unblock; });
    });
    chunkdb::SetWriterHeartbeatBeforeReplaceHookForTests(&hook);
    auto writer = std::make_unique<chunkdb::ProcessLock>(directory.path());
    {
        std::unique_lock lock(mutex);
        assert(changed.wait_for(lock, std::chrono::seconds(5), [&] { return sink_blocked && attempts >= 3U; }));
    }
    auto stopped = std::async(std::launch::async, [&] { writer.reset(); });
    assert(stopped.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    stopped.get();
    {
        std::lock_guard lock(mutex);
        unblock = true;
    }
    changed.notify_all();
    chunkdb::SetWriterHeartbeatBeforeReplaceHookForTests(nullptr);
    chunkdb::ResetLogSinkForTests();
    chunkdb::SetLogLevel(level);
}

// A regular file where the lock directory belongs (the lock of releases
// before 1.0) is refused and left as it is; it is not renamed or replaced.
void TestLockFileInPlaceOfLockDirectoryRefused() {
    const auto data_dir = TempDataDir("lock-file-refused");
    const auto lock_path = LockDir(data_dir);
    WriteTextFile(lock_path, "lock-file\n");

    bool refused = false;
    try {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
    } catch (const std::exception& ex) {
        refused = std::string(ex.what()).find("unsupported process lock path type") != std::string::npos;
    }
    assert(refused);
    assert(std::filesystem::is_regular_file(lock_path));
    std::size_t entries = 0;
    for (const auto& entry : std::filesystem::directory_iterator(data_dir)) {
        (void)entry;
        ++entries;
    }
    assert(entries == 1U);
    std::filesystem::remove_all(data_dir);
}

// A data directory reached through a symlink starts: the writer lock follows
// the link into the target directory, and a reopen through the link reads the
// same data.
void TestSymlinkedDataDirectoryStarts() {
    const auto target = TempDataDir("symlinked-root");
    const std::filesystem::path alias = target.string() + "-alias";
    std::filesystem::create_directories(target);
    std::error_code symlink_ec;
    std::filesystem::create_directory_symlink(target, alias, symlink_ec);
    if (symlink_ec) {
        // Symlink creation can be blocked by environment policy; skip deterministically.
        std::filesystem::remove_all(target);
        return;
    }
    {
        chunkdb::ChunkStore writer(BuildConfig(alias));
        writer.SetBlockBits(0, 0, "1010");
        assert(std::filesystem::is_directory(LockDir(target)));
        assert(std::filesystem::is_regular_file(LockDir(target) / "writer.meta"));
    }
    {
        chunkdb::ChunkStore reopened(BuildConfig(alias));
        assert(reopened.GetBlockBits(0, 0) == "1010");
    }
    std::filesystem::remove(alias);
    std::filesystem::remove_all(target);
}

#ifndef _WIN32
void TestUnsupportedLockPathTypeRejected() {
    const auto data_dir = TempDataDir("unsupported-lock-type");
    const auto lock_path = LockDir(data_dir);
    // Outside the data directory: anything else inside it would make the
    // store refuse to initialize before the lock path is examined.
    const std::filesystem::path target = data_dir.string() + "-lock-symlink-target";

    std::filesystem::create_directories(data_dir);
    WriteTextFile(target, "target\n");
    std::error_code symlink_ec;
    std::filesystem::create_symlink(target, lock_path, symlink_ec);
    if (symlink_ec) {
        // Symlink creation can be blocked by environment policy; skip deterministically.
        std::filesystem::remove_all(data_dir);
        std::filesystem::remove(target);
        return;
    }

    bool rejected = false;
    try {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
        (void)writer;
    } catch (const std::exception& ex) {
        const std::string msg = ex.what();
        rejected = msg.find("unsupported process lock path type") != std::string::npos;
    }
    assert(rejected);
    std::filesystem::remove_all(data_dir);
    std::filesystem::remove(target);
}
#endif

#ifndef _WIN32
// The lowest descriptor number the process can get; it is the same before and
// after an operation that closes every descriptor it opened.
int LowestFreeFd() {
    const int fd = ::open("/dev/null", O_RDONLY);
    assert(fd >= 0);
    ::close(fd);
    return fd;
}

// A lock error other than a held lock is reported as that error, not as an
// active writer, closes the lock file descriptor and leaves nothing that
// blocks the next open.
void TestLockErrorOtherThanContentionReported() {
    chunkdb::test::ScopedTempDir temp_dir("chunkdb-process-lock-test-lock-error");
    const auto& data_dir = temp_dir.path();
    constexpr const char* kFailpoint = "CHUNKDB_FAILPOINT_PROCESS_LOCK_FLOCK_FAIL_ONCE";
    const int lowest_free_fd_before = LowestFreeFd();
    setenv(kFailpoint, "1", 1);

    std::string message;
    try {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
    } catch (const std::exception& ex) {
        message = ex.what();
    }
    unsetenv(kFailpoint);
    assert(LowestFreeFd() == lowest_free_fd_before);
    assert(message.find("failed to lock writer lock file") != std::string::npos);
    assert(message.find(std::error_code(ENOLCK, std::generic_category()).message()) != std::string::npos);
    assert(message.find("active writer") == std::string::npos);

    chunkdb::ChunkStore writer(BuildConfig(data_dir));
    (void)writer;
}

[[noreturn]] void ChildWriterLoop(const std::filesystem::path& data_dir) {
    chunkdb::ChunkStore writer(BuildConfig(data_dir));
    writer.SetBlockBits(0, 0, "1010");

    while (true) {
        writer.SetBlockBits(0, 0, "1010");
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
    }
}

void TestKill9AndRestartAfterCrash(const char* argv0) {
    const auto data_dir = TempDataDir("kill9-restart");

    const pid_t child = fork();
    assert(child >= 0);

    if (child == 0) {
        execl(argv0, argv0, "--child-writer", data_dir.c_str(), nullptr);
        _exit(127);
    }

    const auto child_meta = WaitReadMeta(data_dir, std::chrono::milliseconds(4000));
    const std::string child_session = child_meta.at("session_id");
    assert(!child_session.empty());

    kill(child, SIGKILL);
    int status = 0;
    waitpid(child, &status, 0);
    assert(WIFSIGNALED(status));

    {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
        const auto meta = WaitReadMeta(data_dir);
        assert(meta.at("session_id") != child_session);
        writer.SetBlockBits(0, 0, "0101");
        assert(writer.GetBlockBits(0, 0) == "0101");
    }

    // Restart once more to ensure post-crash recovery is stable across another open cycle.
    {
        chunkdb::ChunkStore writer(BuildConfig(data_dir));
        writer.SetBlockBits(0, 1, "0011");
        assert(writer.GetBlockBits(0, 1) == "0011");
    }

    std::filesystem::remove_all(data_dir);
}
#endif

}  // namespace

int main(int argc, char** argv) {
#ifdef _WIN32
    (void)argc;
    (void)argv;
#else
    if (argc == 3 && std::string(argv[1]) == "--child-writer") {
        ChildWriterLoop(argv[2]);
    }
#endif

    TestSecondWriterBlockedAndReaderAllowed();
    TestStaleLockTakeover();
    TestSameHostDeadPidTakeover();
    TestMetadataWithoutHostTakeover();
    TestOtherHostFreshHeartbeatRefused();
    TestOtherHostHeartbeatRefusesTakeover("1");
    TestOtherHostHeartbeatRefusesTakeover("invalid");
    TestUnreadableWriterMetadataRefusesStartup();
    TestCleanShutdownReleasesWriterOwnership();
    TestOversizedWriterMetadataIsPreserved();
    TestHeartbeatDoesNotConsumeAtomicWriteFailpoints();
    TestWriterHeartbeatWatchdog(/*block_refresh=*/true);
    TestWriterHeartbeatWatchdog(/*block_refresh=*/false);
    TestBlockedLogSinkDoesNotStopHeartbeat();
    TestLockFileInPlaceOfLockDirectoryRefused();
    TestSymlinkedDataDirectoryStarts();

#ifndef _WIN32
    TestUnsupportedLockPathTypeRejected();
    TestLockErrorOtherThanContentionReported();
#endif

#ifndef _WIN32
    TestKill9AndRestartAfterCrash(argv[0]);
#endif

    return 0;
}
