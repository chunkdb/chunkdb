#include "replication_reads.hpp"

#include <utility>

#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "cql_lexer.hpp"
#include "decimal.hpp"
#include "replication_push.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

constexpr std::uint64_t kMaxReadWaitMs = 60'000U;
constexpr std::uint64_t kPositionVersion = 1U;

bool IsWord(const cql::lexer::Token& token, std::string_view word) {
    return token.kind == cql::lexer::TokenKind::kWord && cql::lexer::Lower(token.text) == word;
}

std::string_view RefusalText(std::string_view reason) {
    if (reason == "not_leader") return "this member is not the leader";
    if (reason == "no_quorum") return "no quorum confirmed the leadership of this member in time";
    if (reason == "position_timeout") return "this member did not reach the position in time";
    if (reason == "position_unknown") return "the group never committed this position";
    return "this member failed, stops or has left the group";
}

}  // namespace

std::string FormatReadPosition(const ReadPosition& position) {
    return std::to_string(kPositionVersion) + ':' + StoreIdHex(position.group) + ':' +
        std::to_string(position.entry.term) + ':' + std::to_string(position.entry.index);
}

ReadPosition ParseReadPosition(std::string_view text) {
    bool more = true;
    const auto field = [&] {
        const auto end = text.find(':');
        const auto value = text.substr(0U, end);
        more = end != std::string_view::npos;
        text.remove_prefix(more ? end + 1U : text.size());
        return value;
    };
    const auto version = ParseDecimal<std::uint64_t>(field());
    if (version && *version != kPositionVersion)
        throw TableArgumentError("position_version", "this server does not know version " + std::to_string(*version) +
            " of a position; use a member that runs a newer version");
    const auto group = ParseEpochHex(field());
    const auto term = ParseDecimal<std::uint64_t>(field());
    const bool complete = more;
    const auto index = ParseDecimal<std::uint64_t>(field());
    // Before its first entry a group is at term 0 and index 0.
    if (!version || !group || !term || !complete || !index || more || (*term == 0U) != (*index == 0U))
        throw TableArgumentError("position_invalid", "the text is no position; send one as an earlier reply gave it");
    return ReadPosition{*group, {*term, *index}};
}

ReadPrefix TakeReadPrefix(std::string_view line) {
    using cql::lexer::Lex;
    using cql::lexer::TokenKind;
    while (!line.empty() && (line.back() == '\n' || line.back() == '\r')) line.remove_suffix(1U);
    ReadPrefix prefix;
    auto& at = prefix.bytes;
    if (const auto after = Lex(line, &at); !IsWord(after, "after"))
        cql::lexer::Fail(after.column, "expected AFTER, got " + cql::lexer::Quote(after));
    const auto kind = Lex(line, &at);
    if (IsWord(kind, "position")) {
        const auto text = Lex(line, &at);
        if (text.kind != TokenKind::kText)
            cql::lexer::Fail(text.column, "expected a position in quotes, got " + cql::lexer::Quote(text));
        prefix.requirement.position = ParseReadPosition(text.text);
    } else if (!IsWord(kind, "latest")) {
        cql::lexer::Fail(kind.column, "expected POSITION or LATEST, got " + cql::lexer::Quote(kind));
    }
    auto next = at;
    if (IsWord(Lex(line, &next), "within")) {
        const auto limit = Lex(line, &next);
        const auto ms = limit.kind == TokenKind::kInteger ? ParseDecimal<std::uint64_t>(limit.text) : std::nullopt;
        if (!ms || *ms > kMaxReadWaitMs)
            cql::lexer::Fail(limit.column, "expected 0 to " + std::to_string(kMaxReadWaitMs) + " milliseconds, got " +
                cql::lexer::Quote(limit));
        prefix.requirement.within = std::chrono::milliseconds(*ms);
        at = next;
    }
    return prefix;
}

ReadRefused::ReadRefused(std::string_view reason, std::string leader, std::string endpoint, std::uint64_t applied)
    : std::runtime_error("the statement did not run: " + std::string(RefusalText(reason))),
      reason_(reason), leader_(std::move(leader)), endpoint_(std::move(endpoint)), applied_(applied) {}

void ReadWaits::Notify(const Queue& ended) {
    for (const auto& item : ended)
        if (item.second->notify) item.second->notify();
}

void ReadWaits::Enter(const std::shared_ptr<Wait>& wait, std::uint64_t applied) {
    std::lock_guard lock(mutex_);
    if (!closed_.empty() || (wait->confirmed && wait->key.first <= applied)) {
        wait->refusal = closed_;
        wait->done.store(true, std::memory_order_release);
        return;
    }
    wait->key.second = next_++;
    (wait->confirmed ? entries_ : unconfirmed_).emplace(wait->key, wait);
    count_.fetch_add(1U, std::memory_order_relaxed);
}

void ReadWaits::End(Queue& queue, Queue::iterator wait, std::string_view refusal, Queue& ended) {
    wait->second->refusal = refusal;
    wait->second->done.store(true, std::memory_order_release);
    ended.insert(queue.extract(wait));
    count_.fetch_sub(1U, std::memory_order_relaxed);
    changed_.notify_all();
}

std::size_t ReadWaits::Confirming() const {
    std::lock_guard lock(mutex_);
    return unconfirmed_.size();
}

std::uint64_t ReadWaits::Unconfirmed() const {
    std::lock_guard lock(mutex_);
    return unconfirmed_.empty() ? 0U : next_;
}

ReadWaits::Queue ReadWaits::Confirm(std::uint64_t mark, std::uint64_t term, std::uint64_t round,
    std::optional<std::uint64_t> committed, std::uint64_t applied) {
    Queue ended;
    std::lock_guard lock(mutex_);
    for (auto next = unconfirmed_.begin(); next != unconfirmed_.end();) {
        const auto item = next++;
        auto& wait = *item->second;
        if (wait.key.second >= mark) continue;
        if (wait.term != term) {
            End(unconfirmed_, item, "not_leader", ended);
        } else if (committed && wait.key.first <= round) {
            if (wait.leadership_only || *committed <= applied) {
                End(unconfirmed_, item, {}, ended);
                continue;
            }
            auto node = unconfirmed_.extract(item);
            node.key().first = *committed;
            wait.key = node.key();
            wait.confirmed = true;
            entries_.insert(std::move(node));
        }
    }
    return ended;
}

ReadWaits::Queue ReadWaits::Settle(std::uint64_t applied) {
    Queue ended;
    std::lock_guard lock(mutex_);
    while (!entries_.empty() && entries_.begin()->first.first <= applied) End(entries_, entries_.begin(), {}, ended);
    return ended;
}

ReadWaits::Queue ReadWaits::Close(std::string_view refusal) {
    Queue ended;
    std::lock_guard lock(mutex_);
    closed_ = refusal;
    while (!entries_.empty()) End(entries_, entries_.begin(), refusal, ended);
    while (!unconfirmed_.empty()) End(unconfirmed_, unconfirmed_.begin(), refusal, ended);
    return ended;
}

void ReadWaits::Leave(Wait& wait) noexcept {
    std::lock_guard lock(mutex_);
    if (wait.done.load(std::memory_order_relaxed)) return;
    if ((wait.confirmed ? entries_ : unconfirmed_).erase(wait.key) != 0U)
        count_.fetch_sub(1U, std::memory_order_relaxed);
}


bool ReadWaits::Confirmed(const Wait& wait) const {
    std::lock_guard lock(mutex_);
    return wait.confirmed;
}

void ReadWaits::Await(const Wait& wait, std::chrono::steady_clock::time_point deadline, std::stop_token stop) {
    std::unique_lock lock(mutex_);
    (void)changed_.wait_until(lock, stop, deadline, [&] { return wait.done.load(std::memory_order_relaxed); });
}

ReadTicket::ReadTicket(std::shared_ptr<ReadWaits> owner, std::shared_ptr<ReadWaits::Wait> wait,
    ReadRequirement requirement)
    : owner_(std::move(owner)), wait_(std::move(wait)), position_(std::move(requirement.position)),
      deadline_(std::chrono::steady_clock::now() + requirement.within) {}

ReadTicket::~ReadTicket() { owner_->Leave(*wait_); }

}  // namespace chunkdb
