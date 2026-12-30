#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <fstream>
#include <future>
#include <iostream>
#include "audit_log.hpp"
#include "chunkdb/logging.hpp"
#include "server_slots_test_utils.hpp"
#include "backup.hpp"
#include "backup_metadata_test_access.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/file_layout.hpp"
#include "feature_flags.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "verify.hpp"
#include "slot_watch.hpp"
#include "txn_test_utils.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::slot_socket_test;

// The first value of a block, or the reply that came instead.
std::uint64_t Value(const Reply& reply, const std::source_location& where = std::source_location::current()) {
    if (reply.items.empty())
        throw std::runtime_error(std::to_string(where.line()) + ": expected a block, got " + DescribeReply(reply));
    return Number(reply.items[0], &reply, where);
}
// Begins a transaction with its first statement, which takes the snapshot. A table
// that is busy at that moment asks for a new transaction.
Reply Begin(Client& client, std::string_view begin, std::string_view first) {
    const auto deadline = std::chrono::steady_clock::now() + 30s;
    for (;;) {
        client.Ok(begin);
        auto reply = client.Command(first);
        if (!reply.value.starts_with("ERR CONFLICT reason=snapshot_busy") || std::chrono::steady_clock::now() >= deadline)
            return reply;
        client.Ok("ROLLBACK");
    }
}
std::string Backup(const std::filesystem::path& path) {
    std::string quoted;
    for (const char c : path.string()) { quoted += c; if (c == '\'') quoted += c; }
    return "BACKUP TO '" + quoted + "'";
}
class CopyPause : public BackupTestHook {
  public:
    explicit CopyPause(Point point = Point::kBeforeCopy, std::string_view table = {}) : point_(point), table_(table) {}
    void Run(Point point, std::string_view table, std::uint64_t) override {
        if (point != point_ || (!table_.empty() && table != table_)) return;
        std::unique_lock lock(mutex_);
        if (entered_) return;
        entered_ = true; cv_.notify_all();
        if (!cv_.wait_for(lock, 10s, [&] { return released_; }))
            throw std::runtime_error("copy pause was not released");
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(cv_.wait_for(lock, 10s, [&] { return entered_; }));
    }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
  private:
    Point point_;
    std::string_view table_;
    std::mutex mutex_; std::condition_variable cv_;
    bool entered_ = false, released_ = false;
};
class AbortNotice : public CommandEngineTestHook {
  public:
    void Run(Point point, std::string_view) override {
        if (point != Point::kAfterBackupAborted) return;
        std::lock_guard lock(mutex_); ++aborts_; cv_.notify_all();
    }
    void Wait(std::size_t count = 1U) {
        std::unique_lock lock(mutex_);
        assert(cv_.wait_for(lock, 10s, [&] { return aborts_ >= count; }));
    }
    std::size_t Count() { std::lock_guard lock(mutex_); return aborts_; }
  private:
    std::mutex mutex_; std::condition_variable cv_; std::size_t aborts_ = 0U;
};
// Holds RESTORE TABLE after each progress report until the test releases it.
class RestoreProgressPause : public CommandEngineTestHook {
  public:
    void Run(Point point, std::string_view) override {
        if (point != Point::kAfterRestoreProgress) return;
        std::unique_lock lock(mutex_);
        const auto report = ++reports_;
        cv_.notify_all();
        if (!cv_.wait_for(lock, 10s, [&] { return released_ >= report; }))
            throw std::runtime_error("restore progress pause was not released");
    }
    void Wait(std::uint64_t report) {
        std::unique_lock lock(mutex_);
        assert(cv_.wait_for(lock, 10s, [&] { return reports_ >= report; }) && reports_ == report);
    }
    void Release(std::uint64_t report) { std::lock_guard lock(mutex_); released_ = report; cv_.notify_all(); }
  private:
    std::mutex mutex_; std::condition_variable cv_;
    std::uint64_t reports_ = 0U, released_ = 0U;
};
void Verify(const std::filesystem::path& root) {
    std::ostringstream output;
    const auto counters = VerifyDataDirectory(root, output);
    if (counters.errors || counters.warnings) std::cerr << output.str();
    assert(counters.errors == 0 && counters.warnings == 0);
}
std::vector<std::string> ReadBackupStream(Client& client) {
    const auto start = client.Read();
    assert(start.type == '+' && start.value == "BACKUP STREAM");
    std::vector<std::string> fragments;
    for (;;) {
        auto frame = client.Read();
        assert(frame.type == '$' && frame.value.size() <= kBackupStreamBlockBytes);
        if (frame.value.empty()) break;
        fragments.push_back(std::move(frame.value));
    }
    assert(!fragments.empty() && fragments.front().starts_with("CKST") && fragments.back().starts_with("CKBE"));
    return fragments;
}

void SaveStream(const std::filesystem::path& file, const std::vector<std::string>& fragments) {
    std::ofstream out(file, std::ios::binary);
    for (const auto& fragment : fragments) out.write(fragment.data(), static_cast<std::streamsize>(fragment.size()));
    out.close();
    assert(out);
}

void StreamRoundTrip(bool tls) {
    CopyPause pause(BackupTestHook::Point::kAfterCut, "other");
    Harness harness(tls, false);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, data bytes(131072)) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'");
    writer->Ok("ENABLE FEATURE 'shared_durability_log'");
    (void)Number(writer->Command("SET BLOCK 4 0 IN t n = 9"));
    {
        const auto lease = harness.catalog->Require("t")->Acquire();
        assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U);
        lease->store().CheckpointForTests(2, 0);
    }
    const std::string payload(131072U, '\xA1');
    writer->Send("SET BLOCK 0 0 IN t n = 7, data = $1\r\n$" + std::to_string(payload.size()) + "\r\n" + payload + "\r\n");
    const auto cut = Number(writer->Read());
    writer->Ok("CREATE TABLE other (n u8) CHUNK 2 x 2");
    const auto other_cut = Number(writer->Command("SET BLOCK -1 2 IN other n = 42"));
    auto reader = harness.Connect();
    harness.catalog->SetBackupHookForTests(&pause);
    reader->Line("BACKUP STREAM");
    pause.Wait();
    Error(writer->Command("BACKUP STREAM"), "BUSY");
    // Both writes follow the cut, although t's files have yet to be linked.
    const auto other_after = Number(writer->Command("SET BLOCK -1 2 IN other n = 43"));
    const auto after = Number(writer->Command("SET BLOCK 0 0 IN t n = 8"));
    assert(after > cut && other_after > other_cut);
    pause.Release();
    const auto fragments = ReadBackupStream(*reader);
    const auto bytes = [](const std::string& fragment) {
        return std::vector<std::uint8_t>(fragment.begin(), fragment.end());
    };
    const auto header = bytes(fragments.front());
    std::size_t descriptor_index = 1U + ReadLe32(header, 16U);
    bool marked_image = false, marked_wal = false;
    for (std::uint32_t i = 0U; i < ReadLe32(header, 20U); ++i) {
        const auto& fragment = fragments.at(descriptor_index++);
        const auto descriptor = bytes(fragment);
        const auto length = ReadLe32(descriptor, 0U);
        assert(descriptor.size() == 16U + length);
        const std::filesystem::path path(fragment.substr(4U, length));
        const auto components = std::distance(path.begin(), path.end());
        assert(components == 1 || components == 3 || components == 4);
        if (components == 4) {
            // Both released stream readers only admit large-chunk directories here.
            LargeChunkCoord coord;
            assert(ParseLargeChunkName(path.parent_path().filename().string(), 2U, &coord));
            if (path.parent_path().parent_path().filename() == "t") {
                marked_image |= path.extension() == ".chk";
                marked_wal |= path.extension() == ".wal";
            }
        }
        const auto size = ReadLe64(descriptor, 4U + length);
        descriptor_index += static_cast<std::size_t>(size / kBackupStreamBlockBytes + (size % kBackupStreamBlockBytes != 0U));
    }
    assert(descriptor_index + 1U == fragments.size() && marked_image && marked_wal);
    assert(reader->Command("PING").value == "PONG");
    harness.catalog->SetBackupHookForTests(nullptr);
    assert(std::any_of(fragments.begin(), fragments.end(), [](const auto& frame) {
        return frame.size() == kBackupStreamBlockBytes;
    }));
    assert(std::filesystem::is_empty(harness.directory.path() / kBackupStagingName));

    test::ScopedTempDir files("chunkdb-backup-stream");
    const auto file = files.path() / "snapshot.ckstream";
    const auto target = files.path() / "restored";
    SaveStream(file, fragments);
    RestoreBackup(file, target);
    Verify(target);
    const auto source_manifest = ReadDataDirManifest(harness.directory.path());
    const auto restored_manifest = ReadDataDirManifest(target);
    assert(source_manifest && source_manifest->commit_owner);
    assert(restored_manifest && restored_manifest->commit_owner);
    assert(restored_manifest->commit_owner->owner_id != source_manifest->commit_owner->owner_id);
    {
        TableCatalog catalog(feed_test::Config(target));
        auto table = catalog.Find("t");
        assert(table->lineage() && table->lineage()->fork_revision >= cut && table->lineage()->fork_revision < after);
        auto lease = table->Acquire();
        assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
        assert(std::get<std::uint64_t>(lease->store().GetBlock(4, 0)->front()) == 9U);
        std::vector<ColumnValue> expected;
        expected.reserve(2U);
        expected.emplace_back(std::uint64_t{7U});
        expected.emplace_back(BytesValue{std::vector<std::uint8_t>(payload.begin(), payload.end())});
        assert(lease->store().GetBlock(0, 0) == expected);
        auto other_table = catalog.Find("other");
        assert(other_table->lineage() && other_table->lineage()->fork_revision >= other_cut &&
            other_table->lineage()->fork_revision < other_after);
        auto other = other_table->Acquire();
        std::vector<ColumnValue> expected_other;
        expected_other.emplace_back(std::uint64_t{42U});
        assert(other->store().GetBlock(-1, 2) == expected_other);
    }

    const auto rejected_target = files.path() / "rejected";
    const auto reject = [&](const std::vector<std::string>& bad, std::string_view message) {
        SaveStream(file, bad);
        try {
            RestoreBackup(file, rejected_target);
            assert(false && "invalid backup stream restored");
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).find(message) != std::string_view::npos);
        }
        assert(!std::filesystem::exists(rejected_target));
        for (const auto& entry : std::filesystem::directory_iterator(files.path()))
            assert(!entry.path().filename().string().starts_with(".chunkdb.backup-input."));
    };
    auto bad = fragments;
    bad.back().pop_back();
    reject(bad, "truncated backup stream");
    bad = fragments;
    bad.back().back() ^= 1;
    reject(bad, "inventory digest mismatch");
    bad = fragments;
    // The first file descriptor follows the header and one descriptor per
    // table. Its data starts in the next bulk, even for this small index.
    const auto first_file = 1U + harness.catalog->TableCount();
    bad.at(first_file + 1U).at(0) ^= 1;
    reject(bad, "file checksum mismatch");
    bad = fragments;
    bad.at(first_file).at(4) = '/';
    reject(bad, "invalid backup inventory path");
    bad = fragments;
    bad.push_back("x");
    reject(bad, "trailing bytes");
}

class StreamPause : public CommandEngineTestHook {
  public:
    void Run(Point point, std::string_view text) override {
        if (point == Point::kAfterBackupAborted) notice.Run(point, text);
        if (point != Point::kAfterBackupStreamProgress || ++reports_ != 2U) return;
        std::unique_lock lock(mutex_);
        paused_ = true;
        changed_.notify_all();
        const auto stop = StatementStopToken();
        (void)changed_.wait_for(lock, stop, 10s, [] { return false; });
        assert(stop.stop_requested());
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, 10s, [&] { return paused_; }));
    }
    AbortNotice notice;
  private:
    std::mutex mutex_;
    std::condition_variable_any changed_;
    bool paused_ = false;
    std::size_t reports_ = 0U;
};

enum class StopStream { kCancel, kKill, kDisconnect, kTimeout };

void BufferedPipelineRefusesBackupStream() {
    // TLS sends both short requests in one record, so the second line is
    // already buffered when the worker starts the first.
    Harness harness(true, false);
    auto client = harness.Connect();
    client->Send("BACKUP STREAM\r\nPING\r\n");
    const auto reply = client->Read();
    assert(reply.type == '-' && reply.value == "ERR INVALID_ARGUMENT reason=backup_stream_pipeline "
        "BACKUP STREAM requires a connection without pipelined input");
    Closed(*client);
}

void PreparedStreamHonorsStopTokens() {
    test::ScopedTempDir files("chunkdb-prepared-stream-cancellation");
    TableCatalog catalog(feed_test::Config(std::filesystem::canonical(files.path())));
    (void)feed_test::CreateDefault(catalog);
    for (const bool shutdown : {false, true}) {
        std::stop_source caller, server;
        auto stream = catalog.BackupStream({.cancelled = caller.get_token(), .shutdown = server.get_token()});
        if (shutdown) {
            const auto [header, last] = stream->Next();
            assert(!last && header.size() == 24U);
            assert(std::string_view(reinterpret_cast<const char*>(header.data()), header.size()).starts_with("CKST"));
            server.request_stop();
        } else caller.request_stop();
        try {
            (void)stream->Next();
            assert(false && "cancelled backup produced another fragment");
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()) == "backup cancelled");
        }
    }
    assert(std::filesystem::is_empty(files.path() / kBackupStagingName));
}

void CancelBeforeStreamHeader(bool tls, bool send_input) {
    struct HeaderPause : CommandEngineTestHook {
        void Run(Point point, std::string_view detail) override {
            notice.Run(point, detail);
            if (point != Point::kAfterBackupStreamProgress) return;
            entered.set_value();
            assert(released.wait_for(30s) == std::future_status::ready);
        }
        AbortNotice notice;
        std::promise<void> entered, release;
        std::future<void> released = release.get_future();
    } header;
    struct PeerInput : FeedDeliveryTestHook {
        void Run(Point point, std::size_t id) override {
            if (id != reader_id) return;
            if (point == Point::kAfterBackupFailure) failed.set_value();
            if (point == Point::kAfterBackupPeerInput) observed.set_value();
        }
        std::uint64_t reader_id = 0U;
        std::promise<void> failed, observed;
    } guard;
    Harness harness(tls, false);
    auto admin = harness.Connect();
    Client reader(harness.port, tls);
    const auto id = Field(reader.Command("HELLO 3"), "connection_id").value;
    guard.reader_id = std::stoull(id);
    harness.engine().SetHookForTests(&header);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &guard);
    reader.Line("BACKUP STREAM");
    assert(header.entered.get_future().wait_for(10s) == std::future_status::ready);
    assert(Field(admin->Command("CANCEL " + id), "cancelled").value == "t");
    assert(guard.failed.get_future().wait_for(10s) == std::future_status::ready);
    if (send_input) {
        reader.Line("PING");
        // Require observation while the producer is still stopped at the header.
        assert(guard.observed.get_future().wait_for(10s) == std::future_status::ready);
    }
    header.release.set_value();
    header.notice.Wait();
    if (send_input) Closed(reader);
    else {
        Error(reader.Read(), "CANCELLED");
        assert(reader.Command("PING").value == "PONG");
    }
    assert(std::filesystem::is_empty(harness.directory.path() / kBackupStagingName));
    harness.engine().SetHookForTests(nullptr);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
}

void InputBeforeTerminalAdmission(bool tls) {
    struct TerminalPause : FeedDeliveryTestHook {
        void Run(Point point, std::size_t value) override {
            if (point != Point::kBeforeBackupTerminalDecision) return;
            entered.set_value(static_cast<server_detail::SocketHandle>(value));
            assert(released.wait_for(30s) == std::future_status::ready);
        }
        std::promise<server_detail::SocketHandle> entered;
        std::promise<void> release;
        std::future<void> released = release.get_future();
    } terminal;
    Harness harness(tls, false);
    auto reader = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &terminal);
    reader->Line("BACKUP STREAM");
    assert(reader->Read().value == "BACKUP STREAM");
    auto entered = terminal.entered.get_future();
    assert(entered.wait_for(10s) == std::future_status::ready);
    reader->Line("PING");
    assert(server_detail::WaitForSocketReady(entered.get(), true, false, 5s, nullptr) ==
        server_detail::SocketWaitResult::kReady);
    terminal.release.set_value();
    for (;;) {
        try {
            const auto frame = reader->Read();
            assert(frame.type == '$' && !frame.value.empty() && !frame.value.starts_with("CKBE"));
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).starts_with("socket closed while reading [client="));
            break;
        }
    }
    assert(std::filesystem::is_empty(harness.directory.path() / kBackupStagingName));
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
}

void StreamStopped(bool tls, StopStream stop) {
    StreamPause pause;
    Harness harness(tls, false);
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    (void)admin->Command("SET BLOCK 0 0 IN t n = 1");
    Client reader(harness.port, tls);
    const auto hello = reader.Command(stop == StopStream::kTimeout ?
        "HELLO 3 WITH statement_timeout_ms=5000" : "HELLO 3");
    assert(hello.type == '%');
    const auto id = Field(hello, "connection_id").value;
    harness.engine().SetHookForTests(&pause);
    reader.Line("BACKUP STREAM");
    assert(reader.Read().value == "BACKUP STREAM");
    pause.Wait();
    bool listed = false;
    for (const auto& item : admin->Command("SHOW CONNECTIONS").items) {
        if (Field(item, "id").value != id) continue;
        listed = true;
        assert(Field(item, "statement").value == "BACKUP" && Field(item, "state").value == "writing");
        const auto& progress = Field(item, "progress");
        assert(Number(Field(progress, "bytes_done")) > 0U);
        assert(Number(Field(progress, "bytes_done")) < Number(Field(progress, "bytes_total")));
        assert(Number(Field(progress, "files_done")) < Number(Field(progress, "files_total")));
    }
    assert(listed);
    if (stop == StopStream::kCancel)
        assert(Field(admin->Command("CANCEL " + id), "cancelled").value == "t");
    if (stop == StopStream::kKill)
        assert(Field(admin->Command("KILL CONNECTION " + id), "killed").value == "t");
    if (stop == StopStream::kDisconnect) reader.Close();
    pause.notice.Wait();
    harness.engine().SetHookForTests(nullptr);
    if (stop != StopStream::kDisconnect) {
        try {
            for (;;) {
                const auto frame = reader.Read(2s);
                assert(frame.type == '$' && !frame.value.empty() && !frame.value.starts_with("CKBE"));
            }
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).find("socket") != std::string_view::npos);
        }
    }
    assert(std::filesystem::is_empty(harness.directory.path() / kBackupStagingName));
    admin->Line("BACKUP STREAM");
    (void)ReadBackupStream(*admin);
}

void SlowStreamProducerDoesNotSpendWriteDeadline() {
    constexpr auto io_timeout = 1000ms;
    struct Pause : CommandEngineTestHook {
        explicit Pause(std::chrono::milliseconds timeout) : delay(timeout + 100ms) {}
        void Run(Point point, std::string_view) override {
            if (point != Point::kAfterBackupStreamProgress || ++reports != 2U) return;
            // The previous data buffer has been sent. Hold the producer here
            // longer than the socket interval while the client keeps reading.
            std::mutex mutex;
            std::condition_variable_any changed;
            std::unique_lock lock(mutex);
            (void)changed.wait_for(lock, StatementStopToken(), delay, [] { return false; });
            paused.store(true);
        }
        const std::chrono::milliseconds delay;
        std::size_t reports = 0U;
        std::atomic<bool> paused{false};
    } pause(io_timeout);
    Harness harness(false, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, {}, 60000ms, io_timeout);
    auto reader = harness.Connect();
    reader->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    (void)reader->Command("SET BLOCK 0 0 IN t n = 1");
    harness.engine().SetHookForTests(&pause);
    reader->Line("BACKUP STREAM");
    (void)ReadBackupStream(*reader);
    harness.engine().SetHookForTests(nullptr);
    assert(pause.paused.load());
    assert(reader->Command("PING").value == "PONG");
}

// Write callbacks carry either the connection id or the buffer cursor. Keep
// the id of the current write per thread so an admin reply cannot mask a stall.
class StreamWriteHook : public FeedDeliveryTestHook {
  public:
    std::uint64_t reader_id = 0U;
    bool HoldReplyWrite(std::uint64_t id) final {
        Writer() = id == reader_id ? this : nullptr;
        return IsStreamWrite() && HoldStreamWrite();
    }
  protected:
    bool IsStreamWrite() const { return Writer() == this; }
    virtual bool HoldStreamWrite() { return false; }
  private:
    static StreamWriteHook*& Writer() {
        static thread_local StreamWriteHook* writer = nullptr;
        return writer;
    }
};

void StreamOutputDeadline(bool tls) {
    struct DeadlineLog : StreamWriteHook {
        DeadlineLog() {
            SetLogLevel(LogLevel::kWarn);
            SetLogSinkForTests([this](const std::string& line) {
                if (line.find("phase=write reason=timeout") == std::string::npos) return;
                std::unique_lock lock(mutex);
                const auto expected = "reply progress deadline exceeded after " + std::to_string(offset) +
                    " of " + std::to_string(size) + " bytes in the current reply buffer";
                if (!blocked || size <= offset || line.find(expected) == std::string::npos) return;
                logged = true;
                changed.notify_all();
                changed.wait(lock, [&] { return released; });
            });
        }
        ~DeadlineLog() { ResetLogSinkForTests(); SetLogLevel(previous); }
        void Run(Point point, std::size_t bytes) override {
            if (!IsStreamWrite()) return;
            if (point == Point::kBeforeReplyBufferWrite) {
                std::lock_guard lock(mutex);
                size = bytes;
                blocked = false;
            } else if (point == Point::kAfterBlockedReplyWrite) {
                std::lock_guard lock(mutex);
                offset = bytes;
                blocked = true;
            }
        }
        void WaitForLog() {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, 10s, [&] { return logged; }));
        }
        void Release() {
            std::lock_guard lock(mutex);
            released = true;
            changed.notify_all();
        }
        const LogLevel previous = GetLogLevel();
        std::mutex mutex;
        std::condition_variable changed;
        std::size_t size = 0U, offset = 0U;
        bool blocked = false, logged = false, released = false;
    } log;
    AbortNotice notice;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, {}, 60000ms, 5000ms, {}, 64U, 1U);
    struct ReleaseLog { DeadlineLog& log; ~ReleaseLog() { log.Release(); } } release_log{log};
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE t (n u8, data bytes(524288)) CHUNK 2 x 2");
    {
        auto lease = harness.catalog->Find("t")->Acquire();
        std::vector<ColumnAssignment> value;
        value.push_back({"data", BytesValue{std::vector<std::uint8_t>(524288U, 0xA1)}});
        for (std::int64_t i = 0; i < 24; ++i) lease->store().SetBlock(2 * i, 0, value);
    }
    Client slow(harness.port, tls);
    slow.SetReceiveBuffer(1024);
    log.reader_id = std::stoull(Field(slow.Command("HELLO 3"), "connection_id").value);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &log);
    harness.engine().SetHookForTests(&notice);
    slow.Line("BACKUP STREAM");
    assert(slow.Read().value == "BACKUP STREAM");
    // Leave the peer open and do not drain its receive buffer.
    log.WaitForLog();
    // The sink is still blocked. Cleanup and a new HELLO and PING must finish.
    notice.Wait();
    assert(std::filesystem::is_empty(harness.directory.path() / kBackupStagingName));
    auto second = harness.Connect();
    assert(second->Command("PING").value == "PONG");
    log.Release();
    harness.engine().SetHookForTests(nullptr);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
}

enum class StalledStreamEnd { kCancel, kDisconnect, kPeerInput, kShutdown };

void StalledStreamReleasesWorker(bool tls, StalledStreamEnd end) {
    struct HoldStream : StreamWriteHook {
        void Run(Point point, std::size_t value) override {
            if (!IsStreamWrite()) return;
            if (point == Point::kBeforeReplyBufferWrite) size = value;
            if (point == Point::kAfterReplyBufferWrite && value == size) ++buffers;
        }
        bool HoldStreamWrite() override {
            // The start and container header share the first buffer. Let a
            // table descriptor through, then leave the next buffer pending.
            if (buffers < 2U) return false;
            if (!held) { held = true; stalled.set_value(); }
            return true;
        }
        std::size_t size = 0U, buffers = 0U;
        bool held = false;
        std::promise<void> stalled;
    } hold;
    struct CleanupAttempts : BackupTestHook {
        void Run(Point, std::string_view, std::uint64_t) override {}
        void StreamStagingCleanupAttempt(const std::filesystem::path& path) noexcept override {
            std::lock_guard lock(mutex);
            if (path == staging) ++count;
        }
        void Watch(std::filesystem::path path) {
            std::lock_guard lock(mutex);
            staging = std::move(path);
        }
        std::size_t Count() {
            std::lock_guard lock(mutex);
            return count;
        }
        std::mutex mutex;
        std::filesystem::path staging;
        std::size_t count = 0U;
    } attempts;
    AbortNotice notice;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, {}, 60000ms, 30s, {}, 64U, 1U);
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    (void)admin->Command("SET BLOCK 0 0 IN t n = 17");
    Client reader(harness.port, tls);
    const auto id = Field(reader.Command("HELLO 3"), "connection_id").value;
    hold.reader_id = std::stoull(id);
    auto stalled = hold.stalled.get_future();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &hold);
    harness.engine().SetHookForTests(&notice);
    harness.catalog->SetBackupHookForTests(&attempts);

    reader.Line("BACKUP STREAM");
    assert(reader.Read().value == "BACKUP STREAM");
    const auto header = reader.Read();
    assert(header.type == '$' && header.value.starts_with("CKST"));
    const auto descriptor = reader.Read();
    assert(descriptor.type == '$' && !descriptor.value.empty());
    assert(stalled.wait_for(10s) == std::future_status::ready);
    const auto staging = CanonicalBackupPath(harness.directory.path() / kBackupStagingName);
    {
        auto staged = std::filesystem::directory_iterator(staging);
        const auto past_end = std::filesystem::directory_iterator{};
        assert(staged != past_end);
        attempts.Watch(staged->path());
        ++staged;
        assert(staged == past_end);
    }
    assert(Value(admin->Command("GET BLOCK 0 0 FROM t")) == 17U);
    Error(admin->Command("BACKUP STREAM"), "BUSY");
    // The competing attempt also reports an abort. Count the active stream
    // separately and keep the hook installed until its cleanup is observable.
    assert(notice.Count() == 1U);
    if (end == StalledStreamEnd::kCancel)
        assert(Field(admin->Command("CANCEL " + id), "cancelled").value == "t");
    if (end == StalledStreamEnd::kDisconnect) reader.Close();
    if (end == StalledStreamEnd::kPeerInput) reader.Line("PING");
    if (end == StalledStreamEnd::kShutdown) harness.Restart();
    // A separate BACKUP STREAM can acquire the staging lease after teardown.
    // For a disconnected client, wait for the cleanup log rather than EOF.
    notice.Wait(2U);
    if (end != StalledStreamEnd::kDisconnect) Closed(reader);
    assert(std::filesystem::is_empty(staging));
    if (end == StalledStreamEnd::kShutdown) admin = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
    admin->Line("BACKUP STREAM");
    (void)ReadBackupStream(*admin);
    assert(admin->Command("PING").value == "PONG");
    assert(notice.Count() == 2U && std::filesystem::is_empty(staging));
    assert(attempts.Count() == 1U);
    harness.engine().SetHookForTests(nullptr);
    harness.catalog->SetBackupHookForTests(nullptr);
}

void CopyAndResync(bool tls) {
    CopyPause pause;
    test::ScopedTempDir destinations("chunkdb-backup-protocol");
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    const auto backup = std::filesystem::canonical(destinations.path()) / "it\'s-backup", restored = std::filesystem::canonical(destinations.path()) / "restored";
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    writer->Ok("CREATE SLOT 'consumer' ON t");
    const auto before = Number(writer->Command("SET BLOCK 0 0 IN t n = 7"));
    const auto old_epoch = StoreIdHex(harness.catalog->Find("t")->Info().store_id);
    auto client = harness.Connect();
    harness.catalog->SetBackupHookForTests(&pause);
    client->Line(Backup(backup.filename()));
    pause.Wait();
    const auto connections = writer->Command("SHOW CONNECTIONS");
    const auto copying = std::find_if(connections.items.begin(), connections.items.end(), [](const auto& item) {
        return Field(item, "statement").value == "BACKUP";
    });
    assert(copying != connections.items.end() && Field(*copying, "state").value == "running");
    assert(Field(*copying, "progress").type == '_');
    // Copy is held after the pin phase, and both data writes and DDL finish.
    const auto after = Number(writer->Command("SET BLOCK 0 0 IN t n = 8"));
    writer->Ok("ALTER TABLE t ADD COLUMN extra u16 DEFAULT 9");
    Error(writer->Command(Backup("busy")), "BUSY");
    assert(!std::filesystem::exists(std::filesystem::canonical(destinations.path()) / "busy"));
    pause.Release();
    const auto response = client->Read();
    harness.catalog->SetBackupHookForTests(nullptr);
    const auto record = ReadBackupRecord(backup);
    assert(Number(Field(response, "tables")) == record.tables.size());
    assert(Number(Field(response, "files")) == record.files.size());
    const auto& cuts = Field(response, "cuts");
    assert(cuts.type == '*' && cuts.items.size() == record.tables.size());
    std::uint64_t cut = 0;
    for (const auto& item : cuts.items) if (Field(item, "table").value == "t") {
        cut = Number(Field(item, "revision"));
        assert(Field(item, "epoch").value == old_epoch);
    }
    assert(cut >= before && after > cut);
    Verify(backup); RestoreBackup(backup, restored); Verify(restored);
    {
        auto config = feed_test::Config(restored);
        TableCatalog catalog(config);
        auto table = catalog.Find("t");
        assert(table->Info().schema.version == 1);
        { auto lease = table->Acquire(); assert(lease->store().GetBlock(0, 0) == std::vector<ColumnValue>{std::uint64_t{7U}}); }
        const auto slots = table->ListFeedSlots();
        assert(slots.size() == 1 && slots[0].position.revision == cut && StoreIdHex(slots[0].position.epoch) != old_epoch);
        auto shared_catalog = std::shared_ptr<TableCatalog>(&catalog, [](TableCatalog*) {});
        EngineConfig engine_config; engine_config.require_auth = false;
        CommandEngine engine(engine_config, shared_catalog); SessionState session;
        (void)engine.Execute(session, "HELLO 3");
        assert(cut > 0U);
        const auto start = engine.Execute(session, "WATCH t SLOT 'consumer' AFTER " + old_epoch + " " + std::to_string(cut - 1U));
        assert(start == "%2\r\n$5\r\nepoch\r\n$32\r\n" + StoreIdHex(slots[0].position.epoch) +
            "\r\n$8\r\nrevision\r\n:" + std::to_string(cut) + "\r\n");
        session.slot_watch->Activate(); session.slot_watch->WorkStep();
        const auto resync = session.slot_watch->Take(SIZE_MAX);
        assert(resync && resync->bytes->find("resync") != std::string::npos);
        assert(resync->bytes->find("$32\r\n" + old_epoch + "\r\n:" + std::to_string(cut) + "\r\n") != std::string::npos);
        session.slot_watch->Cancel(); session.slot_watch->WorkStep(); session.slot_watch.reset();
        // The restored slot is at the cut, not at its consumer's position.
        SessionState saved; (void)engine.Execute(saved, "HELLO 3");
        assert(engine.Execute(saved, "WATCH t SLOT 'consumer'") == start);
        saved.slot_watch->Activate(); saved.slot_watch->WorkStep();
        const auto moved = saved.slot_watch->Take(SIZE_MAX);
        assert(moved && moved->bytes->find("resync") != std::string::npos);
        saved.slot_watch->Cancel(); saved.slot_watch->WorkStep(); saved.slot_watch.reset();
        SessionState exact; (void)engine.Execute(exact, "HELLO 3");
        assert(engine.Execute(exact, "WATCH t SLOT 'consumer' AFTER " + old_epoch + " " + std::to_string(cut)) == start);
        exact.slot_watch->Activate(); exact.slot_watch->WorkStep();
        assert(!exact.slot_watch->Take(SIZE_MAX));
        assert(exact.slot_watch->position() == slots[0].position);
        exact.slot_watch->Cancel(); exact.slot_watch->WorkStep(); exact.slot_watch.reset();
    }
    assert(writer->Command("PING").value == "PONG");
}
void Rights(bool tls) {
    test::ScopedTempDir destinations("chunkdb-backup-rights");
    const auto audit = std::make_shared<AuditLog>(destinations.path() / "audit.jsonl");
    Harness harness(tls, true, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path(), 60000ms, 0ms, audit);
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE hidden (n u8) CHUNK 2 x 2");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT ADMIN ON * TO reader");
    Client reader(harness.port, tls); reader.Login("reader", "pw");
    Error(reader.Command(Backup("denied")), "PERMISSION_DENIED");
    Error(reader.Command("BACKUP STREAM"), "PERMISSION_DENIED");
    admin->Ok("GRANT BACKUP ON * TO reader");
    reader.Line("BACKUP STREAM");
    (void)ReadBackupStream(reader);
    assert(reader.Command("PING").value == "PONG");
    admin->Ok("REVOKE BACKUP ON * FROM reader");
    assert(!std::filesystem::exists(std::filesystem::canonical(destinations.path()) / "denied"));
    admin->Ok("ALTER USER reader MANAGES USERS");
    const auto reply = reader.Command(Backup("allowed"));
    assert(reply.type == '%' && Number(Field(reply, "tables")) == harness.catalog->TableCount());
    Verify(std::filesystem::canonical(destinations.path()) / "allowed");
    reader.Ok("BEGIN");
    Error(reader.Command(Backup("txn")), "INVALID_ARGUMENT");
    Error(reader.Command("BACKUP STREAM"), "INVALID_ARGUMENT");
    reader.Ok("ROLLBACK");
    std::ifstream events(audit->path());
    bool succeeded = false, denied = false;
    for (std::string line; std::getline(events, line);) {
        if (line.find("\"event\":\"backup\"") == std::string::npos ||
            line.find("\"change\":\"stream\"") == std::string::npos) continue;
        succeeded |= line.find("\"ok\":true") != std::string::npos;
        denied |= line.find("\"error_code\":\"PERMISSION_DENIED\"") != std::string::npos;
    }
    assert(succeeded && denied);
}
void Disconnect(bool tls, bool close_notify = false, bool half_close = false) {
    CopyPause pause;
    test::ScopedTempDir destinations("chunkdb-backup-disconnect");
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto writer = harness.Connect(); writer->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    (void)writer->Command("SET BLOCK 0 0 IN t n = 7");
    auto client = harness.Connect();
    harness.catalog->SetBackupHookForTests(&pause);
    const auto target = std::filesystem::canonical(destinations.path()) / "completed";
    client->Line(Backup("completed")); pause.Wait();
#ifdef CHUNKDB_WITH_OPENSSL
    if (close_notify) client->CloseTlsWrite();
    else
#else
    assert(!close_notify);
#endif
    if (half_close) client->CloseWrite();
    else {
        client->Line("PING");
        client.reset();
    }
    pause.Release();
    if (half_close) assert(client->Read().type == '%');
    const auto deadline = Clock::now() + 10s;
    while (!std::filesystem::exists(target / kBackupMarkerName) ||
           std::filesystem::exists(target / kBackupIncompleteName)) {
        assert(Clock::now() < deadline);
        std::this_thread::yield();
    }
    // Releasing the hook after server shutdown also waits for the worker's
    // final reply path, including a peer that has already disconnected.
    harness.server().Stop();
    harness.catalog->SetBackupHookForTests(nullptr);
    Verify(target);
}
void Shutdown(bool tls) {
    CopyPause pause; AbortNotice notice;
    test::ScopedTempDir destinations("chunkdb-backup-shutdown");
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto client = harness.Connect();
    harness.catalog->SetBackupHookForTests(&pause); harness.engine().SetHookForTests(&notice);
    client->Line(Backup("aborted")); pause.Wait();
    harness.server().Stop(); pause.Release(); notice.Wait();
    harness.catalog->SetBackupHookForTests(nullptr); harness.engine().SetHookForTests(nullptr);
    assert(std::filesystem::exists(destinations.path() / "aborted" / kBackupIncompleteName));
    assert(!std::filesystem::exists(destinations.path() / "aborted" / kBackupMarkerName));
}
void TargetPolicy(bool tls) {
    test::ScopedTempDir destinations("chunkdb-backup-policy");
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto client = harness.Connect();
    for (const auto& path : {std::string("../escape"), std::string("nested/../../escape"),
                            (destinations.path() / "absolute").string()})
        Error(client->Command(Backup(path)), "INVALID_ARGUMENT");
#ifndef _WIN32
    std::filesystem::create_directory_symlink(harness.directory.path(), destinations.path() / "alias");
    Error(client->Command(Backup("alias/escape")), "INVALID_ARGUMENT");
    assert(!std::filesystem::exists(harness.directory.path() / "escape"));
#endif
    const auto reply = client->Command(Backup("nested/snapshot")); assert(reply.type == '%');
    Verify(destinations.path() / "nested/snapshot");
    client.reset(); harness.Restart(); client = harness.Connect();
    assert(client->Command(Backup("restarted")).type == '%');
    Verify(destinations.path() / "restarted");
    EngineConfig config; config.require_auth = false;
    CommandEngine disabled(config, harness.catalog); SessionState session;
    (void)disabled.Execute(session, "HELLO 3");
    const auto error = disabled.Execute(session, Backup("disabled"));
    assert(error.starts_with("-ERR INVALID_ARGUMENT") && error.find("--backup-dir") != std::string::npos);
}

void DiskFullDuringBackupAndRestore() {
    struct DiskFullLog {
        const LogLevel previous = GetLogLevel();
        std::atomic<bool> replacement_paths{false};
        std::atomic<bool> restore_path{false};
        DiskFullLog() {
            SetLogLevel(LogLevel::kError);
            SetLogSinkForTests([this](const std::string& line) {
                constexpr std::string_view manifest = "table.manifest";
                const auto first_manifest = line.find(manifest);
                if (line.find("backup ran out of space") != std::string::npos &&
                    line.find(kBackupStagingName) != std::string::npos &&
                    line.find("table.manifest.tmp.") != std::string::npos &&
                    first_manifest != std::string::npos &&
                    line.find(manifest, first_manifest + manifest.size()) != std::string::npos)
                    replacement_paths.store(true, std::memory_order_release);
                if (line.find("table restore failed") != std::string::npos &&
                    line.find(".chunkdb.staging") != std::string::npos &&
                    line.find("backup copy write failed") != std::string::npos)
                    restore_path.store(true, std::memory_order_release);
            });
        }
        ~DiskFullLog() { ResetLogSinkForTests(); SetLogLevel(previous); }
    } log;
    test::ScopedTempDir destinations("chunkdb-backup-disk-full");
    Harness harness(false, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto client = harness.Connect();
    client->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    (void)client->Command("SET BLOCK 0 0 IN t n = 7");
    struct FullAtBoundary final : BackupTestHook {
        Point boundary;
        const char* failpoint;
        const std::filesystem::path destination;
        std::optional<txn_test::ScopedEnv> full;
        std::atomic<bool> armed{false};
        FullAtBoundary(Point boundary, const char* failpoint, const std::filesystem::path& destination)
            : boundary(boundary), failpoint(failpoint), destination(destination) {}
        void Run(Point point, std::string_view, std::uint64_t) override {
            if (point != boundary || full.has_value()) return;
            assert(LoadFile(destination / kBackupIncompleteName) ==
                (std::vector<std::uint8_t>{'C', 'K', 'B', 'I'}));
            full.emplace(failpoint, "1");
            armed.store(true, std::memory_order_release);
        }
    };
    using Point = BackupTestHook::Point;
    struct Failure {
        const char* name;
        const char* failpoint;
        Point boundary;
    };
    for (const auto& [name, failpoint, boundary] : {
             Failure{"write-full", "CHUNKDB_FAILPOINT_BACKUP_WRITE_DISK_FULL_ONCE", Point::kBeforeCopyCreate},
             Failure{"sync-full", "CHUNKDB_FAILPOINT_OWNER_FILE_SYNC_DISK_FULL_ONCE", Point::kBeforeCopyCreate},
             Failure{"replace-full", "CHUNKDB_FAILPOINT_ATOMIC_REPLACE_DISK_FULL_ONCE", Point::kAfterFlush}}) {
        const auto destination = destinations.path() / name;
        FullAtBoundary failure(boundary, failpoint, destination);
        harness.catalog->SetBackupHookForTests(&failure);
        const auto error = client->Command(Backup(name));
        harness.catalog->SetBackupHookForTests(nullptr);
        Error(error, "DISK_FULL");
        assert(error.value.find("reason=disk_full") != std::string::npos);
        assert(failure.armed.load(std::memory_order_acquire));
        assert(LoadFile(destination / kBackupIncompleteName) ==
            (std::vector<std::uint8_t>{'C', 'K', 'B', 'I'}));
        assert(!std::filesystem::exists(destination / kBackupMarkerName));
    }
    assert(log.replacement_paths.load(std::memory_order_acquire));
    assert(client->Command(Backup("complete")).type == '%');
    {
        txn_test::ScopedEnv full("CHUNKDB_FAILPOINT_BACKUP_WRITE_DISK_FULL_ONCE", "1");
        const auto error = client->Command("RESTORE TABLE t FROM 'complete' AS recovered");
        Error(error, "DISK_FULL");
        assert(error.value.find("reason=disk_full") != std::string::npos);
        assert(!harness.catalog->Find("recovered"));
        assert(log.restore_path.load(std::memory_order_acquire));
    }
    assert(client->Command("RESTORE TABLE t FROM 'complete' AS recovered").type == '%');
    assert(Value(client->Command("GET BLOCK 0 0 FROM recovered")) == 7U);
}
// DROP TABLE sent while a backup lists and pins its tables waits for it: the
// backup holds the table, and the drop then removes it.
void DropDuringListingAndPin(bool tls) {
    CopyPause pause(BackupTestHook::Point::kBeforeTablePin);
    test::ScopedTempDir destinations("chunkdb-backup-dropped-protocol");
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto writer = harness.Connect(); writer->Ok("CREATE TABLE a (n u8) CHUNK 2 x 2");
    auto backup = harness.Connect(); harness.catalog->SetBackupHookForTests(&pause);
    backup->Line(Backup("snapshot")); pause.Wait();
    writer->Line("DROP TABLE a");
    // Before pinning a multi-table cut, the backup holds feature admission exclusively.
    BackupTestAccess::WaitFeatureMetadataReader(*harness.catalog);
    pause.Release();
    const auto response = backup->Read(); harness.catalog->SetBackupHookForTests(nullptr);
    const auto dropped = writer->Read();
    assert(dropped.type == '+' && dropped.value == "OK");
    assert(harness.catalog->Find("a") == nullptr);
    const auto record = ReadBackupRecord(destinations.path() / "snapshot");
    assert(Number(Field(response, "tables")) == 2U && record.tables.size() == 2U);
    assert(Field(response, "cuts").items.size() == 2U);
    assert(std::filesystem::exists(destinations.path() / "snapshot/tables/a"));
    Verify(destinations.path() / "snapshot");
}
std::string Quoted(const std::string& text) {
    std::string quoted;
    for (const char c : text) { quoted += c; if (c == '\'') quoted += c; }
    return "'" + quoted + "'";
}
// RESTORE TABLE publishes the backup cut as a new table beside the live one.
void RestoreStatement() {
    test::ScopedTempDir destinations("chunkdb-restore-table-protocol");
    Harness harness(false, true, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    admin->Ok("CREATE SLOT 'consumer' ON t");
    const auto written = Number(admin->Command("SET BLOCK 0 0 IN t n = 7"));
    const auto backup = admin->Command(Backup("it's-snap"));
    std::uint64_t cut = 0U;
    for (const auto& item : Field(backup, "cuts").items) if (Field(item, "table").value == "t") cut = Number(Field(item, "revision"));
    assert(cut >= written);
    (void)admin->Command("SET BLOCK 0 0 IN t n = 8");
    const auto old_epoch = StoreIdHex(harness.catalog->Find("t")->store_id());

    const auto restore = "RESTORE TABLE t FROM " + Quoted("it's-snap");
    const auto reply = admin->Command(restore + " AS t_restored");
    assert(reply.type == '%' && Field(reply, "table").value == "t_restored");
    assert(Field(reply, "parent_epoch").value == old_epoch && Number(Field(reply, "fork_revision")) == cut);
    assert(Field(reply, "epoch").value == StoreIdHex(harness.catalog->Find("t_restored")->store_id()));
    assert(Field(reply, "epoch").value != old_epoch);
    assert(Number(Field(reply, "files")) > 0U && Number(Field(reply, "bytes")) > 0U);
    assert(Value(admin->Command("GET BLOCK 0 0 FROM t_restored")) == 7U);
    assert(Value(admin->Command("GET BLOCK 0 0 FROM t")) == 8U);
    const auto described = admin->Command("DESCRIBE t_restored");
    assert(Field(described, "epoch").value == Field(reply, "epoch").value);
    const auto slots = harness.catalog->Find("t_restored")->ListFeedSlots();
    assert(slots.size() == 1U && slots[0].name == "consumer" && slots[0].position.revision == cut);
    // The restored slot is at the cut, not at its consumer's position: a
    // watch without AFTER starts with resync.
    {
        auto watcher = harness.Connect();
        assert(Start(watcher->Command("WATCH t_restored SLOT 'consumer'")) == std::make_pair(Field(reply, "epoch").value, cut));
        const auto resync = watcher->Read();
        assert(resync.type == '>' && resync.items[0].value == "resync" && resync.items[1].value == Field(reply, "epoch").value);
        Unwatch(*watcher);
    }

    Error(admin->Command(restore + " AS t_restored"), "TABLE_EXISTS");
    Error(admin->Command(restore), "TABLE_EXISTS");
    Error(admin->Command("RESTORE TABLE absent FROM " + Quoted("it's-snap") + " AS other"), "INVALID_ARGUMENT");
    Error(admin->Command("RESTORE TABLE t FROM '../escape' AS other"), "INVALID_ARGUMENT");
    const auto missing = admin->Command("RESTORE TABLE t FROM 'missing' AS other");
    assert(missing.type == '-' &&
        missing.value == "ERR INVALID_ARGUMENT reason=invalid_argument backup 'missing' does not exist under --backup-dir");
    // A backup without its record, and one with a damaged file. The reply
    // names no file; the log does.
    std::filesystem::create_directory(destinations.path() / "no-marker");
    std::filesystem::copy(destinations.path() / "it's-snap", destinations.path() / "flipped",
        std::filesystem::copy_options::recursive);
    {
        std::fstream file(destinations.path() / "flipped" / "tables" / "t" / "table.manifest",
            std::ios::in | std::ios::out | std::ios::binary);
        file.seekp(4);
        file.put('\x7F');
        assert(file);
    }
    for (const std::string source : {"no-marker", "flipped"}) {
        const auto refused = admin->Command("RESTORE TABLE t FROM '" + source + "' AS other");
        assert(refused.type == '-' && refused.value.starts_with("ERR INVALID_ARGUMENT reason=backup_invalid "));
        assert(refused.value.find(destinations.path().filename().string()) == std::string::npos &&
            refused.value.find(source) == std::string::npos && refused.value.find("manifest") == std::string::npos);
    }
    assert(harness.catalog->Find("other") == nullptr);
    admin->Ok("BEGIN");
    Error(admin->Command(restore + " AS other"), "INVALID_ARGUMENT");
    admin->Ok("ROLLBACK");
    assert(harness.catalog->Find("other") == nullptr);

    // ADMIN on `*`, or MANAGES USERS, may restore; ADMIN on one table may not.
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER operator VERIFIER '" + verifier + "'");
    admin->Ok("GRANT ADMIN ON t TO operator");
    admin->Ok("GRANT READ ON by_table_admin TO operator");
    Client user(harness.port, false); user.Login("operator", "pw");
    {
        const auto denied = user.Command(restore + " AS by_table_admin");
        assert(denied.type == '-' && denied.value == "ERR PERMISSION_DENIED reason=permission_denied "
            "right=MANAGES%20USERS%20or%20ADMIN%20on%20*%20or%20(BACKUP%20and%20ADMIN%20on%20table) table=by_table_admin "
            "BACKUP, MANAGES USERS or ADMIN on *; ask an administrator to grant this right");
        admin->Ok("GRANT BACKUP ON * TO operator");
        const auto missing_admin = user.Command(restore + " AS by_table_admin");
        assert(missing_admin.type == '-' && missing_admin.value == "ERR PERMISSION_DENIED reason=permission_denied "
            "right=ADMIN table=by_table_admin ADMIN on by_table_admin; ask an administrator to grant this right");
        admin->Ok("REVOKE BACKUP ON * FROM operator");
    }
    admin->Ok("GRANT ADMIN ON * TO operator");
    assert(user.Command(restore + " AS by_admin").type == '%');
    admin->Ok("REVOKE ADMIN ON * FROM operator");
    admin->Ok("ALTER USER operator MANAGES USERS");
    assert(user.Command(restore + " AS by_manager").type == '%');
    assert(harness.catalog->Find("by_table_admin") == nullptr);
    assert(harness.catalog->Find("by_admin") && harness.catalog->Find("by_manager"));

    // Without --backup-dir, and on a read-only server, it is refused.
    EngineConfig config; config.require_auth = false;
    CommandEngine disabled(config, harness.catalog); SessionState session;
    (void)disabled.Execute(session, "HELLO 3");
    const auto error = disabled.Execute(session, restore + " AS other");
    assert(error.starts_with("-ERR INVALID_ARGUMENT") && error.find("--backup-dir") != std::string::npos);
    auto read_only_config = feed_test::Config(std::filesystem::canonical(destinations.path()) / "it's-snap");
    read_only_config.access_mode = AccessMode::kReadOnly;
    auto read_only = std::make_shared<TableCatalog>(read_only_config);
    config.backup_dir = destinations.path();
    CommandEngine reader(config, read_only); SessionState reading;
    (void)reader.Execute(reading, "HELLO 3");
    const auto refused = reader.Execute(reading, restore + " AS other");
    assert(refused.starts_with("-ERR INVALID_ARGUMENT") && refused.find("read-only") != std::string::npos);
    Verify(std::filesystem::canonical(destinations.path()) / "it's-snap");
}
// A running RESTORE TABLE lists the files and bytes it copied in SHOW CONNECTIONS.
void RestoreProgress() {
    RestoreProgressPause pause;
    test::ScopedTempDir destinations("chunkdb-restore-progress-protocol");
    Harness harness(false, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    (void)admin->Command("SET BLOCK 0 0 IN t n = 7");
    (void)admin->Command(Backup("snap"));
    auto restorer = harness.Connect();
    // The progress of the one connection running RESTORE.
    const auto restoring = [&] {
        const auto listing = admin->Command("SHOW CONNECTIONS");
        ExpectType(listing, '*');
        const Reply* found = nullptr;
        for (const auto& item : listing.items) {
            if (Field(item, "statement").value != "RESTORE") continue;
            assert(found == nullptr);
            found = &item;
        }
        assert(found != nullptr && Field(*found, "state").value == "running");
        return Field(*found, "progress");
    };
    harness.engine().SetHookForTests(&pause);
    restorer->Line("RESTORE TABLE t FROM 'snap' AS t_progress");
    // The totals come before the first file is copied.
    pause.Wait(1U);
    auto progress = restoring();
    assert(progress.type == '%' && progress.items.size() == 8U);
    assert(Number(Field(progress, "files_done")) == 0U && Number(Field(progress, "bytes_done")) == 0U);
    const auto files = Number(Field(progress, "files_total"));
    const auto bytes = Number(Field(progress, "bytes_total"));
    assert(files > 0U && bytes > 0U);
    std::uint64_t copied = 0U;
    for (std::uint64_t file = 1U; file <= files; ++file) {
        assert(harness.catalog->Find("t_progress") == nullptr);
        pause.Release(file);
        pause.Wait(file + 1U);
        progress = restoring();
        assert(Number(Field(progress, "files_done")) == file && Number(Field(progress, "files_total")) == files);
        const auto done = Number(Field(progress, "bytes_done"));
        assert(done >= copied && done <= bytes && Number(Field(progress, "bytes_total")) == bytes);
        copied = done;
    }
    assert(copied == bytes);
    pause.Release(files + 1U);
    const auto reply = restorer->Read();
    harness.engine().SetHookForTests(nullptr);
    assert(reply.type == '%' && Number(Field(reply, "files")) == files && Number(Field(reply, "bytes")) == bytes);
    assert(harness.catalog->Find("t_progress") != nullptr);
    // The next statement on the connection reports no progress.
    assert(restorer->Command("PING").value == "PONG");
    for (const auto& item : admin->Command("SHOW CONNECTIONS").items) assert(Field(item, "progress").type == '_');
}
// SWAP TABLES exchanges the names; open transactions on either end with CONFLICT.
void SwapStatement() {
    test::ScopedTempDir destinations("chunkdb-swap-tables-protocol");
    Harness harness(false, true, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    admin->Ok("CREATE SLOT 'consumer' ON t");
    (void)admin->Command("SET BLOCK 0 0 IN t n = 7");
    (void)admin->Command(Backup("snap"));
    (void)admin->Command("SET BLOCK 0 0 IN t n = 8");
    const auto restored = Field(admin->Command("RESTORE TABLE t FROM 'snap' AS t_restored"), "epoch").value;
    const auto live = StoreIdHex(harness.catalog->Find("t")->store_id());
    // The live table's slot is consumed and acknowledged under its own name.
    auto watcher = harness.Connect();
    (void)Start(watcher->Command("WATCH t SLOT 'consumer'"));
    const auto acked = Number(admin->Command("SET BLOCK 1 1 IN t n = 3"));
    while (Change(NextChange(*watcher)) < acked) {}
    watcher->Line("ACK " + std::to_string(acked));
    Unwatch(*watcher);
    WaitAck(*admin, "t", "consumer", acked);

    auto txn = harness.Connect();
    assert(Value(Begin(*txn, "BEGIN", "GET BLOCK 0 0 FROM t")) == 8U);
    auto baseline = harness.Connect();
    const auto snapshot = Begin(*baseline, "BEGIN READ ONLY", "DESCRIBE t");
    assert(Field(snapshot, "epoch").value == live && Number(Field(snapshot, "revision")) == acked);
    assert(Value(baseline->Command("GET BLOCK 0 0 FROM t")) == 8U);
    admin->Ok("SWAP TABLES t, t_restored");
    Error(txn->Command("SET BLOCK 0 0 IN t n = 9"), "CONFLICT");
    txn->Ok("ROLLBACK");
    const auto replacement = admin->Command("DESCRIBE t");
    assert(Field(replacement, "epoch").value == restored);
    assert(Number(Field(replacement, "version")) == Number(Field(snapshot, "version")));
    const auto publish = baseline->Command("COMMIT");
    Error(publish, "CONFLICT");
    assert(publish.value.find("reason=table_changed") != std::string::npos);
    assert(Field(admin->Command("DESCRIBE t_restored"), "epoch").value == live);
    assert(Value(admin->Command("GET BLOCK 0 0 FROM t")) == 7U);
    assert(Value(admin->Command("GET BLOCK 0 0 FROM t_restored")) == 8U);

    // Each name now reaches another table's slot, so a watch without AFTER
    // resyncs, until the consumer acknowledges a change after the resync.
    for (const auto& [table, epoch] : {std::pair{std::string("t"), restored}, std::pair{std::string("t_restored"), live}}) {
        assert(Start(watcher->Command("WATCH " + table + " SLOT 'consumer'")).first == epoch);
        const auto resync = watcher->Read();
        assert(resync.type == '>' && resync.items[0].value == "resync" && resync.items[1].value == epoch);
        Unwatch(*watcher);
    }
    assert(Start(watcher->Command("WATCH t_restored SLOT 'consumer'")) == std::make_pair(live, acked));
    assert(watcher->Read().items.at(0).value == "resync");
    const auto after_swap = Number(admin->Command("SET BLOCK 1 1 IN t_restored n = 4"));
    assert(Change(NextChange(*watcher)) == after_swap);
    watcher->Line("ACK " + std::to_string(after_swap));
    Unwatch(*watcher);
    WaitAck(*admin, "t_restored", "consumer", after_swap);
    assert(Start(watcher->Command("WATCH t_restored SLOT 'consumer'")) == std::make_pair(live, after_swap));
    const auto resumed = Number(admin->Command("SET BLOCK 1 1 IN t_restored n = 5"));
    assert(Change(NextChange(*watcher)) == resumed);
    Unwatch(*watcher);
    // A consumer naming its own position keeps it: the exact fork continues.
    const auto fork = Start(watcher->Command("WATCH t SLOT 'consumer' AFTER " + live + " " +
        std::to_string(harness.catalog->Find("t")->lineage()->fork_revision)));
    assert(fork.first == restored);
    const auto on_restored = Number(admin->Command("SET BLOCK 1 1 IN t n = 6"));
    assert(Change(NextChange(*watcher)) == on_restored);
    Unwatch(*watcher);

    Error(admin->Command("SWAP TABLES t, t"), "INVALID_ARGUMENT");
    Error(admin->Command("SWAP TABLES t, absent"), "NO_TABLE");
    admin->Ok("BEGIN");
    Error(admin->Command("SWAP TABLES t, t_restored"), "INVALID_ARGUMENT");
    admin->Ok("ROLLBACK");

    // Grants stay with names, so the user needs ADMIN on both.
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER operator VERIFIER '" + verifier + "'");
    admin->Ok("GRANT ADMIN ON t TO operator");
    admin->Ok("GRANT READ ON t_restored TO operator");
    Client user(harness.port, false); user.Login("operator", "pw");
    Error(user.Command("SWAP TABLES t, t_restored"), "PERMISSION_DENIED");
    admin->Ok("GRANT ADMIN ON t_restored TO operator");
    user.Ok("SWAP TABLES t_restored, t");
    assert(Field(admin->Command("DESCRIBE t"), "epoch").value == live);

    // A separate reader's grant stays on its name as the data moves again.
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    Client reader(harness.port, false); reader.Login("reader", "pw");
    assert(Value(reader.Command("GET BLOCK 0 0 FROM t")) == 8U);
    user.Ok("SWAP TABLES t, t_restored");
    assert(Value(reader.Command("GET BLOCK 0 0 FROM t")) == 7U);
    Error(reader.Command("GET BLOCK 0 0 FROM t_restored"), "NO_TABLE");
}
// ALTER TABLE ... RENAME TO keeps the epoch and the slot position under the
// new name; open transactions end with CONFLICT and the old name is gone.
void RenameStatement() {
    test::ScopedTempDir destinations("chunkdb-rename-table-protocol");
    Harness harness(false, true, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, destinations.path());
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE r (n u8) CHUNK 2 x 2");
    admin->Ok("CREATE SLOT 'consumer' ON r");
    const auto epoch = StoreIdHex(harness.catalog->Find("r")->store_id());
    auto watcher = harness.Connect();
    (void)Start(watcher->Command("WATCH r SLOT 'consumer'"));
    const auto acked = Number(admin->Command("SET BLOCK 1 1 IN r n = 3"));
    while (Change(NextChange(*watcher)) < acked) {}
    watcher->Line("ACK " + std::to_string(acked));
    Unwatch(*watcher);
    WaitAck(*admin, "r", "consumer", acked);

    auto txn = harness.Connect();
    assert(Value(Begin(*txn, "BEGIN", "GET BLOCK 1 1 FROM r")) == 3U);
    admin->Ok("ALTER TABLE r RENAME TO r_old");
    Error(txn->Command("SET BLOCK 0 0 IN r n = 9"), "CONFLICT");
    txn->Ok("ROLLBACK");
    Error(admin->Command("DESCRIBE r"), "NO_TABLE");
    assert(Field(admin->Command("DESCRIBE r_old"), "epoch").value == epoch);
    assert(Value(admin->Command("GET BLOCK 1 1 FROM r_old")) == 3U);
    // The slot is reached by its new name at its saved position, without resync.
    assert(Start(watcher->Command("WATCH r_old SLOT 'consumer'")) == std::make_pair(epoch, acked));
    const auto after = Number(admin->Command("SET BLOCK 1 1 IN r_old n = 4"));
    assert(Change(NextChange(*watcher)) == after);
    Unwatch(*watcher);

    Error(admin->Command("ALTER TABLE r_old RENAME TO r_old"), "INVALID_ARGUMENT");
    Error(admin->Command("ALTER TABLE r RENAME TO r_new"), "NO_TABLE");
    admin->Ok("CREATE TABLE r (n u8) CHUNK 2 x 2");
    Error(admin->Command("ALTER TABLE r_old RENAME TO r"), "TABLE_EXISTS");
    admin->Ok("BEGIN");
    Error(admin->Command("ALTER TABLE r_old RENAME TO r_new"), "INVALID_ARGUMENT");
    admin->Ok("ROLLBACK");
}
} // namespace
int main() {
    RestoreStatement();
    RestoreProgress();
    SwapStatement();
    RenameStatement();
    std::cout << "restore, swap and rename protocol groups passed\n";
    StreamStopped(false, StopStream::kTimeout);
    SlowStreamProducerDoesNotSpendWriteDeadline();
    PreparedStreamHonorsStopTokens();
    for (const bool tls : {false, true}) {
#ifndef CHUNKDB_WITH_OPENSSL
        if (tls) continue;
#endif
        CopyAndResync(tls); Rights(tls); Disconnect(tls); Shutdown(tls); TargetPolicy(tls); DropDuringListingAndPin(tls);
        StreamRoundTrip(tls);
        CancelBeforeStreamHeader(tls, false);
        CancelBeforeStreamHeader(tls, true);
        InputBeforeTerminalAdmission(tls);
        StreamOutputDeadline(tls);
        for (const auto end : {StalledStreamEnd::kCancel, StalledStreamEnd::kDisconnect,
            StalledStreamEnd::kPeerInput, StalledStreamEnd::kShutdown}) StalledStreamReleasesWorker(tls, end);
        StreamStopped(tls, StopStream::kCancel);
        StreamStopped(tls, StopStream::kKill);
        StreamStopped(tls, StopStream::kDisconnect);
        if (!tls) Disconnect(false, false, true);
        if (tls) BufferedPipelineRefusesBackupStream();
#ifdef CHUNKDB_WITH_OPENSSL
        if (tls) Disconnect(true, true);
#endif
        std::cout << (tls ? "TLS" : "plain") << " backup protocol groups passed\n";
    }
    DiskFullDuringBackupAndRestore();
}
