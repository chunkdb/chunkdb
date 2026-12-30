#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>

#include "chunkdb/chunk_store.hpp"
#include "replication_election.hpp"
#include "replication_log_entry.hpp"

namespace chunkdb {

// Statements behind AFTER (docs/design/READ_POSITIONS.md).

// One committed entry of one replication group.
struct ReadPosition {
    StoreId group{};
    DirectoryLogPosition entry{};
    friend bool operator==(const ReadPosition&, const ReadPosition&) = default;
};

// `1:<group ID in hex>:<term>:<index>`. The first number is the version of the
// form. Clients keep the text as it is, so a later version can add fields.
[[nodiscard]] std::string FormatReadPosition(const ReadPosition& position);
// Throws TableArgumentError with position_version for another version, and with
// position_invalid for any other text that is no position.
[[nodiscard]] ReadPosition ParseReadPosition(std::string_view text);

inline constexpr std::chrono::milliseconds kDefaultReadWait{5000};

// What a statement must see: everything through a position, or without one
// everything that was acknowledged before the statement arrived.
struct ReadRequirement {
    std::optional<ReadPosition> position{};
    std::chrono::milliseconds within{kDefaultReadWait};
};

struct ReadPrefix {
    ReadRequirement requirement{};
    // Its length in the line. The statement follows.
    std::size_t bytes = 0U;
};
// Reads AFTER at the start of a line. Throws cql::ParseError, and what
// ParseReadPosition throws.
[[nodiscard]] ReadPrefix TakeReadPrefix(std::string_view line);

// The statement did not run, because this member cannot show it such a state.
class ReadRefused : public std::runtime_error {
  public:
    // `reason` is a string literal. `applied` is the last applied entry here.
    ReadRefused(std::string_view reason, std::string leader, std::string endpoint, std::uint64_t applied);
    [[nodiscard]] std::string_view reason() const noexcept { return reason_; }
    [[nodiscard]] const std::string& leader() const noexcept { return leader_; }
    [[nodiscard]] const std::string& endpoint() const noexcept { return endpoint_; }
    [[nodiscard]] std::uint64_t applied() const noexcept { return applied_; }

  private:
    std::string_view reason_;
    std::string leader_;
    std::string endpoint_;
    std::uint64_t applied_;
};

// The statements that wait for an entry, or for a quorum that confirms the
// leadership first. Its mutex is held for a few steps only and never while
// another one is taken, so the I/O thread may drop a ticket.
class ReadWaits {
  public:
    struct Wait {
        // Set once, after `refusal`.
        std::atomic<bool> done{false};
        // A string literal, empty if the entry is applied.
        std::string_view refusal{};
        // Of an unconfirmed wait: the leadership it belongs to.
        std::uint64_t term = 0U;
        bool confirmed = true;
        // It ends with the confirmation and needs no entry.
        bool leadership_only = false;
        // The entry, or the round while unconfirmed. Then a number of its own.
        std::pair<std::uint64_t, std::uint64_t> key{};
        // Runs once at the end, without any lock, unless Enter found the end
        // already. The owner can have left by then.
        std::function<void()> notify{};

        // Before Enter: a quorum has to answer this round first.
        void Ask(const ElectionRead& read) {
            term = read.term;
            confirmed = false;
            key.first = read.round;
        }
    };
    using Queue = std::map<std::pair<std::uint64_t, std::uint64_t>, std::shared_ptr<Wait>>;

    // The waits that a call ended. Pass them to Notify without a lock.
    static void Notify(const Queue& ended);

    // The caller holds the mutex that orders these calls with the changes of
    // `applied`, the last entry that the tables have.
    void Enter(const std::shared_ptr<Wait>& wait, std::uint64_t applied);
    // The number of unconfirmed waits.
    [[nodiscard]] std::size_t Confirming() const;
    // Tells the unconfirmed waits so far from later ones. 0 without any.
    [[nodiscard]] std::uint64_t Unconfirmed() const;
    // A quorum confirmed the leadership in `term` for every round through
    // `round`. `committed` is the commit index read after that. Without a
    // leadership `term` is 0. Unconfirmed waits of other terms end, but only
    // those from before `mark`: the caller looked at the leadership after it
    // got the mark, so a later wait can belong to a later leadership.
    [[nodiscard]] Queue Confirm(std::uint64_t mark, std::uint64_t term, std::uint64_t round,
        std::optional<std::uint64_t> committed, std::uint64_t applied);

    // The tables have every entry through this one.
    [[nodiscard]] Queue Settle(std::uint64_t applied);
    // Ends every wait, and each later one at once.
    [[nodiscard]] Queue Close(std::string_view refusal);
    void Leave(Wait& wait) noexcept;

    // Exact under the mutex of Enter.
    [[nodiscard]] bool any() const noexcept { return count_.load(std::memory_order_relaxed) != 0U; }
    [[nodiscard]] bool Confirmed(const Wait& wait) const;
    // Until the wait is done, the deadline or the stop.
    void Await(const Wait& wait, std::chrono::steady_clock::time_point deadline, std::stop_token stop);

  private:
    void End(Queue& queue, Queue::iterator wait, std::string_view refusal, Queue& ended);

    mutable std::mutex mutex_;
    std::condition_variable_any changed_;
    // By the entry they wait for, and by round.
    Queue entries_{};
    Queue unconfirmed_{};
    std::uint64_t next_ = 1U;
    std::string_view closed_{};
    std::atomic<std::size_t> count_{0U};
};

// One waiting statement. The wait ends with it.
class ReadTicket {
  public:
    ReadTicket(std::shared_ptr<ReadWaits> owner, std::shared_ptr<ReadWaits::Wait> wait, ReadRequirement requirement);
    ~ReadTicket();
    ReadTicket(const ReadTicket&) = delete;
    ReadTicket& operator=(const ReadTicket&) = delete;

    // Neither takes a lock.
    [[nodiscard]] bool done() const noexcept { return wait_->done.load(std::memory_order_acquire); }
    [[nodiscard]] std::chrono::steady_clock::time_point deadline() const noexcept { return deadline_; }

    [[nodiscard]] const std::optional<ReadPosition>& position() const noexcept { return position_; }
    // Once done.
    [[nodiscard]] std::string_view refusal() const noexcept { return wait_->refusal; }
    // Whether a wait that is not done only needs its entry.
    [[nodiscard]] bool Confirmed() const { return owner_->Confirmed(*wait_); }
    void Await(std::stop_token stop) const { owner_->Await(*wait_, deadline_, std::move(stop)); }

  private:
    const std::shared_ptr<ReadWaits> owner_;
    const std::shared_ptr<ReadWaits::Wait> wait_;
    const std::optional<ReadPosition> position_;
    const std::chrono::steady_clock::time_point deadline_;
};

}  // namespace chunkdb
