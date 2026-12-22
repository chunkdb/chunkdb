#pragma once

#include <array>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include "commit_group_format.hpp"
#include "commit_request_fingerprint.hpp"

namespace chunkdb {

// The retained results of commits with an ID (docs/storage-format/request-ids.md).
inline constexpr auto kTxnRequestsFile = "chunkdb.requests";
inline constexpr std::size_t kTxnRequestsHeaderBytes = 64U;
inline constexpr std::size_t kMaxRequestIdBytes = 64U;
// What the byte bound charges for one result besides its record.
inline constexpr std::size_t kTxnRequestOverheadBytes = 256U;

// The checked records of one inventory file, oldest first.
struct TxnRequestsExtent {
    // The end of the last complete record, and the measured file size.
    std::uint64_t bytes = 0U;
    std::uint64_t file_bytes = 0U;
    std::uint64_t last_txn = 0U;
    // Where the last complete record starts, or the end of the header.
    std::uint64_t last_offset = 0U;
};
using TxnRequestVisitor = std::function<void(std::vector<std::uint8_t>&& record, CommitGroupDecision&& result)>;

// The result a decision leaves: its request, transaction and versions.
[[nodiscard]] CommitGroupDecision RetainedTxnRequest(const CommitGroupDecision& decision);
// Without a file: nothing. Stops at the first record that is not complete,
// which the caller admits only as an interrupted append.
[[nodiscard]] std::optional<TxnRequestsExtent> ReadTxnRequests(const std::filesystem::path& path,
    const CommitGroupId& directory_id, const TxnRequestVisitor& visit = {});
[[nodiscard]] std::vector<std::uint8_t> EncodeTxnRequests(const CommitGroupId& directory_id,
    std::span<const std::vector<std::uint8_t>> records);
// Durably adds one record after `extent`, cutting an interrupted append.
void AppendTxnRequest(const std::filesystem::path& path, const CommitGroupId& directory_id,
    const std::optional<TxnRequestsExtent>& extent, const std::vector<std::uint8_t>& record);

// The statements of an open BEGIN ID.
struct SessionTxnRequest {
    std::string id;
    CommitRequestFingerprint transcript{};
    // The connection announced a statement that is not in the transcript yet.
    // One that is refused before it runs, by a rate limit or a timeout in the
    // queue, never gets there, so the next one finds the transcript incomplete.
    bool announced = false;
    bool incomplete = false;
    void Announce(bool compared) noexcept {
        incomplete = incomplete || announced;
        announced = compared;
    }
    [[nodiscard]] bool comparable() const noexcept { return !incomplete && transcript.complete(); }
};

class TxnRequestLedger;

// One admitted ID: its retained result, or the only right to commit it until
// this is destroyed.
class TxnRequestHold {
  public:
    // The user, empty without authentication, and the ID bytes.
    using Key = std::pair<std::string, std::string>;
    TxnRequestHold(TxnRequestHold&& other) noexcept;
    TxnRequestHold(const TxnRequestHold&) = delete;
    TxnRequestHold& operator=(const TxnRequestHold&) = delete;
    TxnRequestHold& operator=(TxnRequestHold&&) = delete;
    ~TxnRequestHold();
    [[nodiscard]] const CommitRequestBinding& request() const noexcept { return request_; }
    [[nodiscard]] const std::optional<CommitGroupDecision>& retained() const noexcept { return retained_; }

  private:
    friend class TxnRequestLedger;
    TxnRequestHold(CommitRequestBinding request, std::optional<CommitGroupDecision> retained)
        : request_(std::move(request)), retained_(std::move(retained)) {}
    CommitRequestBinding request_;
    std::optional<CommitGroupDecision> retained_;
    TxnRequestLedger* ledger_ = nullptr;
    std::set<Key>::iterator entry_{};
};

// The IDs a data directory's writer knows. A result enters it only with a
// synced record of a decided commit, so an ID and its write are never apart.
class TxnRequestLedger {
  public:
    using Key = TxnRequestHold::Key;
    using Deadline = std::chrono::steady_clock::time_point;
    TxnRequestLedger(std::filesystem::path file, std::chrono::milliseconds window, std::size_t max_bytes);
    TxnRequestLedger(const TxnRequestLedger&) = delete;
    TxnRequestLedger& operator=(const TxnRequestLedger&) = delete;

    // Before the directory serves, after its pending decision is settled.
    void Load(const CommitGroupId& directory_id);
    // Waits for the commit that holds this ID; callers hold no table lease.
    [[nodiscard]] TxnRequestHold Admit(CommitRequestBinding request, Deadline deadline, std::stop_token stop);
    [[nodiscard]] std::optional<CommitGroupDecision> Find(const Key& key, Deadline deadline, std::stop_token stop);

    // The commit steps of the one running group: Begin refuses a result over
    // the byte bound before any change, Append makes it durable and visible
    // after the decision, Fail leaves the ID's outcome to the next start.
    void Begin(const CommitGroupDecision& decision);
    void Append();
    void Fail() noexcept;

    // A replication group's results come from its log. RequireRoom refuses one
    // over the byte bound before it is staged. Retain adds an applied one,
    // which the log keeps until the inventory file is published. Retained
    // answers an ID without waiting for the caller's own hold on it.
    void RequireRoom(const CommitGroupDecision& decision) const;
    void Retain(const CommitGroupDecision& decision);
    [[nodiscard]] std::optional<CommitGroupDecision> Retained(const CommitRequestBinding& request);

    // The newest retained transaction, and the live records, oldest first.
    [[nodiscard]] std::uint64_t LastTxn() const;
    [[nodiscard]] std::vector<std::vector<std::uint8_t>> Records();

  private:
    friend class TxnRequestHold;
    struct Entry {
        Key key;
        std::vector<std::uint8_t> record;
        std::uint64_t created_ms = 0U;
        std::uint64_t txn = 0U;
        std::size_t charged = 0U;
    };
    using Entries = std::list<Entry>;
    using Index = std::map<Key, Entries::iterator>;

    void Stage(Entry entry);
    void AdoptLocked() noexcept;
    void DropLocked(Entries::iterator entry) noexcept;
    void ExpireLocked(std::uint64_t now_ms) noexcept;
    [[nodiscard]] bool Expired(const Entry& entry, std::uint64_t now_ms) const noexcept;
    void WaitLocked(std::unique_lock<std::mutex>& lock, const Key& key, Deadline deadline, const std::stop_token& stop);
    [[nodiscard]] std::optional<CommitGroupDecision> FindLocked(const Key& key);

    const std::filesystem::path file_;
    const std::uint64_t window_ms_;
    const std::size_t max_bytes_;
    mutable std::mutex mutex_;
    std::condition_variable_any changed_;
    CommitGroupId directory_id_{};
    Entries entries_;
    Index index_;
    std::set<Key> in_flight_;
    // The running group's result, built before its decision so that adding it
    // afterwards allocates nothing. It stays after a failed group.
    Entries pending_;
    Index pending_index_;
    bool uncertain_ = false;
    std::size_t charged_ = 0U;
    std::uint64_t live_bytes_ = 0U;
    std::optional<TxnRequestsExtent> extent_;
};

}  // namespace chunkdb
