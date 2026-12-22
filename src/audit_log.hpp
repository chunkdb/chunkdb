#pragma once

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include "chunkdb/wal_append_stream.hpp"
#include "bounded_output_queue.hpp"

namespace chunkdb {

// The audit log (--audit-log): JSON Lines, one object per event, appended to
// an owner-only file and flushed after each line without fsync. Only names,
// addresses and outcomes are written: never passwords, verifiers, parameter
// values or block data.
class AuditLog {
  public:
    // Opens `path` for appending, creating it owner-only; throws when it
    // cannot.
    explicit AuditLog(std::filesystem::path path);
    AuditLog(const AuditLog&) = delete;
    AuditLog& operator=(const AuditLog&) = delete;

    struct Event {
        std::string_view event;
        std::uint64_t connection = 0;
        std::string_view user;
        std::string_view peer;
        bool ok = true;
        // Empty fields are left out.
        std::string_view error_code{};
        std::string_view reason{};
        std::string_view table{};
        std::string_view target_user{};
        std::string_view slot{};
        std::string_view migration{};
        // The ALTER USER form, e.g. "add_verifier", or BACKUP's "stream".
        std::string_view change{};
        std::optional<std::uint64_t> target_connection{};
    };
    // Appends one line; a failure is logged, never thrown.
    void Write(const Event& event) noexcept;
    // Transport events are copied to a bounded queue. New events are
    // dropped on overflow and the output thread reports the number dropped.
    void Enqueue(const Event& event) noexcept;
    void DrainPendingForTests() { pending_.Drain(); }
#if defined(CHUNKDB_FAILPOINTS)
    void SetBeforeWriteHookForTests(const std::function<void()>* hook) noexcept {
        before_write_hook_.store(hook, std::memory_order_release);
    }
#endif

    // Closes the file and opens `path` again, so a renamed file stops
    // growing (log rotation). Throws when the file cannot be opened; the
    // log then keeps writing to the file it had.
    void Reopen();

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

  private:
    void WriteLine(std::string_view line);
    const std::filesystem::path path_;
    std::mutex mutex_;
    std::unique_ptr<WalAppendStream> stream_;
    bool write_failed_ = false;
    // Whether an event dropped because its line could not be built was logged.
    std::atomic<bool> drop_logged_{false};
#if defined(CHUNKDB_FAILPOINTS)
    std::atomic<const std::function<void()>*> before_write_hook_{nullptr};
#endif
    BoundedOutputQueue<std::string, 256U> pending_;
};

// Appends `text` to `out` as a JSON string, quotes included.
void AppendJsonString(std::string& out, std::string_view text);

}  // namespace chunkdb
