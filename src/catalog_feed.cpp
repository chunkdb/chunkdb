#include "catalog_feed.hpp"

#include <algorithm>
#include <chrono>
#include <new>
#include <stdexcept>
#include <utility>

#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

[[nodiscard]] std::string_view KindName(CatalogKind kind) noexcept {
    switch (kind) {
        case CatalogKind::kTable: return "table";
        case CatalogKind::kUser: return "user";
        case CatalogKind::kSlot: return "slot";
    }
    return "?";
}

[[nodiscard]] std::uint64_t NowMs() {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());
}

}  // namespace

CatalogFeed::CatalogFeed(Reader reader, std::size_t buffer_bytes, std::unique_ptr<CatalogClock> clock)
    : reader_(std::move(reader)), buffer_bytes_(buffer_bytes), clock_(std::move(clock)) {
    if (!clock_) throw std::invalid_argument("a catalog feed needs a clock");
}

void CatalogFeed::Begin() { clock_->Begin(); }

std::string CatalogFeed::Push(std::uint64_t revision, std::string_view user, const std::vector<Event>& events, bool whole) const {
    std::string out = ">9\r\n";
    Protocol::AppendBulk(out, "catalog");
    Protocol::AppendBulk(out, StoreIdHex(clock_->epoch()));
    Protocol::AppendInteger(out, revision);
    Protocol::AppendInteger(out, NowMs());
    if (user.empty()) Protocol::AppendNull(out);
    else Protocol::AppendBulk(out, user);
    Protocol::AppendArrayHeader(out, events.size());
    for (const auto& event : events) {
        Protocol::AppendMapHeader(out, 5U);
        Protocol::AppendBulk(out, "kind");
        Protocol::AppendBulk(out, KindName(event.key->kind));
        Protocol::AppendBulk(out, "action");
        Protocol::AppendBulk(out, event.action);
        Protocol::AppendBulk(out, "name");
        Protocol::AppendBulk(out, event.key->kind == CatalogKind::kTable ? event.key->table : event.key->name);
        Protocol::AppendBulk(out, "table");
        if (event.key->kind == CatalogKind::kSlot) Protocol::AppendBulk(out, event.key->table);
        else Protocol::AppendNull(out);
        Protocol::AppendBulk(out, "data");
        if (event.data != nullptr) out += *event.data;
        else Protocol::AppendNull(out);
    }
    // Catalog changes belong to no transaction.
    Protocol::AppendNull(out);
    Protocol::AppendBoolean(out, whole && whole_complete_);
    Protocol::AppendBulk(out, whole ? (whole_complete_ ? "snapshot" : "incomplete") : "delta");
    return out;
}

std::shared_ptr<const std::string> CatalogFeed::Whole(bool users) {
    if (!whole_full_ || whole_revision_ != revision_) {
        std::vector<Event> full, limited;
        for (const auto& [key, value] : records_) {
            full.push_back(Event{.key = &key, .action = "create", .data = &value.full});
            if (value.limited) limited.push_back(Event{.key = &key, .action = "create", .data = &*value.limited});
        }
        whole_full_ = std::make_shared<const std::string>(Push(revision_, {}, full, true));
        whole_limited_ = std::make_shared<const std::string>(Push(revision_, {}, limited, true));
        whole_revision_ = revision_;
    }
    return users ? whole_full_ : whole_limited_;
}

void CatalogFeed::ClearLocked() noexcept {
    built_ = false;
    whole_complete_ = false;
    whole_tables_read_ = false;
    known_ = revision_;
    records_.clear();
    history_.clear();
    history_bytes_ = 0U;
    dropped_through_ = revision_;
    whole_full_.reset();
    whole_limited_.reset();
}

void CatalogFeed::TrimLocked() noexcept {
    std::uint64_t needed = revision_ + 1U;
    for (const auto* subscription : subscriptions_)
        if (!subscription->whole_ && !subscription->failed_) needed = std::min(needed, subscription->next_);
    while (!history_.empty() && (history_.front().revision < needed || history_bytes_ > buffer_bytes_)) {
        dropped_through_ = history_.front().revision;
        history_bytes_ -= history_.front().bytes;
        history_.pop_front();
    }
}

void CatalogFeed::RetryLocked(const CatalogState& state) {
    retry_.clear();
    retry_.insert(state.unknown_tables.begin(), state.unknown_tables.end());
    retry_.insert(state.unknown_slots.begin(), state.unknown_slots.end());
}

void CatalogFeed::SetWholeCompleteLocked(bool complete) {
    if (whole_complete_ == complete) return;
    whole_complete_ = complete;
    whole_full_.reset();
    whole_limited_.reset();
}

std::vector<std::function<void()>> CatalogFeed::NotifiesLocked() const {
    std::vector<std::function<void()>> notifies;
    notifies.reserve(subscriptions_.size());
    for (const auto* subscription : subscriptions_)
        if (!subscription->failed_ && subscription->notify_) notifies.push_back(subscription->notify_);
    return notifies;
}

void CatalogFeed::NotifyFailed() noexcept {
    for (;;) {
        std::function<void()> notify;
        {
            std::lock_guard lock(mutex_);
            for (auto* subscription : subscriptions_) {
                if (!subscription->failed_ || !subscription->notify_) continue;
                // A failed subscription only needs one final wake. Take it
                // without allocating or invoking the callback under a lock.
                notify.swap(subscription->notify_);
                break;
            }
        }
        if (!notify) return;
        notify();
    }
}

void CatalogFeed::Refresh(const CatalogScope& scope, std::string_view user, bool decided, bool uncertain) noexcept {
    std::vector<std::function<void()>> notifies;
    bool failed = false;
    {
        std::lock_guard refresh(refresh_mutex_);
        try {
          // Returns leave only this step; the wakes below always run.
          const auto publish = [&] {
            // Under refresh_mutex_: revisions are published in the order they are taken.
            if (uncertain) {
                clock_->Hold(true);
                (void)clock_->End(false);
                unresolved_index_tables_.insert(scope.tables.begin(), scope.tables.end());
                std::lock_guard lock(mutex_);
                whole_tables_read_ = false;
                SetWholeCompleteLocked(false);
                return;
            }
            const std::uint64_t revision = clock_->End(decided);
            if (!decided && !pending_all_) {
                // A provisional decision can overlap a read and then be
                // cancelled. Once it ends, the snapshot can be used if no
                // table record was missing and no other decision overlaps it.
                const bool settled = !clock_->HasRunning();
                std::lock_guard lock(mutex_);
                if (settled && built_) SetWholeCompleteLocked(whole_tables_read_);
                return;
            }
            {
                std::lock_guard lock(mutex_);
                if (!built_ && !pending_all_ && unresolved_index_tables_.empty() && retry_.empty()) return;
            }
            const auto defer = [&] {
                clock_->Hold(true);
                pending_all_ = true;
                std::lock_guard lock(mutex_);
                SetWholeCompleteLocked(false);
            };
            // End and Subscribe serialize on refresh_mutex_. If any other
            // decision could have changed the records during our read, fold
            // both scopes into a later read of the settled catalog.
            if (clock_->HasRunning()) {
                defer();
                return;
            }
            const bool combined = pending_all_;
            // Tables a previous read could not read are read again.
            CatalogScope read = combined ? CatalogScope{.tables = {}, .all_tables = true} : scope;
            if (!read.all_tables) {
                read.tables.insert(read.tables.end(), retry_.begin(), retry_.end());
                read.tables.insert(read.tables.end(), unresolved_index_tables_.begin(), unresolved_index_tables_.end());
            }
            CatalogState state = reader_(read);
            if (state.topology_unresolved || clock_->HasRunning()) {
                defer();
                return;
            }
            pending_all_ = false;
            std::erase_if(unresolved_index_tables_, [&](const auto& name) { return !state.unknown_tables.contains(name); });
            // Before anything is published under this revision: a start must not
            // let a consumer resume where tables could not be read.
            const bool complete = unresolved_index_tables_.empty() && state.unknown_tables.empty();
            // The snapshot marker certifies table names and epochs. Unread
            // slots still hold the durable catalog revision open.
            const bool unread = !complete || !state.unknown_slots.empty();
            clock_->Hold(unread);
            if (!unread) clock_->Settle(revision);
            std::lock_guard lock(mutex_);
            RetryLocked(state);
            // The last subscription left while the state was read.
            if (!built_) return;
            const std::set<std::string, std::less<>> tables(read.tables.begin(), read.tables.end());
            const auto in_scope = [&](const CatalogKey& key) {
                return key.kind == CatalogKind::kUser || read.all_tables || tables.contains(key.table);
            };
            std::vector<CatalogKey> removed;
            for (const auto& entry : records_) {
                const auto& key = entry.first;
                if (!in_scope(key) || state.records.contains(key)) continue;
                if (key.kind == CatalogKind::kTable && state.unknown_tables.contains(key.table)) continue;
                if (key.kind == CatalogKind::kSlot && state.unknown_slots.contains(key.table)) continue;
                removed.push_back(key);
            }
            std::vector<Event> full, limited;
            for (const auto& key : removed) {
                const auto at = records_.find(key);
                full.push_back(Event{.key = &at->first, .action = "drop", .data = nullptr});
                if (at->second.limited) limited.push_back(Event{.key = &at->first, .action = "drop", .data = nullptr});
            }
            for (const auto& [key, value] : state.records) {
                const auto at = records_.find(key);
                if (at == records_.end()) {
                    full.push_back(Event{.key = &key, .action = "create", .data = &value.full});
                    if (value.limited) limited.push_back(Event{.key = &key, .action = "create", .data = &*value.limited});
                    continue;
                }
                if (at->second.full != value.full) full.push_back(Event{.key = &key, .action = "alter", .data = &value.full});
                // A record's visibility follows its kind, so only its value can differ.
                if (value.limited && at->second.limited != value.limited)
                    limited.push_back(Event{.key = &key, .action = "alter", .data = &*value.limited});
            }
            whole_tables_read_ = complete;
            SetWholeCompleteLocked(complete);
            // Watches told of an earlier revision receive it as progress, or
            // the push under it: known_ moves with the history, never ahead.
            notifies = NotifiesLocked();
            if (full.empty()) {
                known_ = revision;
                return;
            }
            auto full_frame = std::make_shared<const std::string>(Push(revision, combined ? std::string_view{} : user, full));
            // Who ran a statement is user information: only MANAGES USERS sees it.
            std::shared_ptr<const std::string> limited_frame =
                limited.empty() ? nullptr : std::make_shared<const std::string>(Push(revision, {}, limited));
            const std::size_t bytes = full_frame->size() + (limited_frame ? limited_frame->size() : 0U);
            history_.push_back(Entry{.revision = revision, .full = std::move(full_frame),
                .limited = std::move(limited_frame), .bytes = bytes});
            history_bytes_ += bytes;
            for (const auto& key : removed) records_.erase(key);
            for (auto& [key, value] : state.records) records_.insert_or_assign(key, std::move(value));
            revision_ = revision;
            known_ = revision;
            TrimLocked();
          };
          publish();
        } catch (const std::exception& error) {
            // The published records may no longer match the catalog: every
            // watch ends with INTERNAL, and a new one starts from the whole
            // catalog again. Nothing may leave this noexcept function.
            {
                std::lock_guard lock(mutex_);
                for (auto* subscription : subscriptions_) subscription->failed_ = true;
                ClearLocked();
                retry_.clear();
                pending_all_ = false;
                failed = true;
            }
            try {
                LogMessage(LogLevel::kError, LogComponent::kServer, "catalog feed failed", {{"error", error.what()}});
            } catch (const std::bad_alloc&) {
                // Terminal delivery must still be signaled if logging runs out of memory.
            }
        }
    }
    if (failed) NotifyFailed();
    else for (const auto& notify : notifies) notify();
}

std::shared_ptr<CatalogSubscription> CatalogFeed::Subscribe(
    bool users, std::function<void()> notify, std::optional<FeedPosition> after) {
    std::lock_guard refresh(refresh_mutex_);
    // Held from here until the watch is registered, except while the catalog
    // is read: the last Unsubscribe drops the records under it alone, so
    // records found built stay built for this watch.
    std::unique_lock lock(mutex_);
    if (!built_) {
        lock.unlock();
        auto state = reader_(CatalogScope{.tables = {}, .all_tables = true});
        const bool tables_read = !state.topology_unresolved && unresolved_index_tables_.empty() && state.unknown_tables.empty();
        clock_->Hold(!tables_read || !state.unknown_slots.empty());
        // Taken after the read. A statement ends only under refresh_mutex_, so
        // none ended during it; with none running the read saw the catalog of
        // the current revision, else the clock gives a new one.
        const std::uint64_t revision = clock_->Snapshot();
        // A table topology snapshot can temporarily omit unreadable slots.
        const bool complete = tables_read && !clock_->HasRunning();
        lock.lock();
        revision_ = revision;
        known_ = revision;
        ClearLocked();
        records_ = std::move(state.records);
        RetryLocked(state);
        pending_all_ = state.topology_unresolved;
        whole_tables_read_ = tables_read;
        SetWholeCompleteLocked(complete);
        built_ = true;
    }
#ifdef CHUNKDB_FAILPOINTS
    if (before_registration_) before_registration_();
#endif
    // A consumer at a revision of this epoch the history covers continues
    // from it: every later change is still here. Revisions after revision_ up
    // to known_ changed nothing.
    const bool resume = after && after->epoch == clock_->epoch() && after->revision <= known_ &&
        after->revision >= dropped_through_;
    try {
        std::shared_ptr<CatalogSubscription> subscription(
            new CatalogSubscription(shared_from_this(), users, resume ? after->revision : revision_, std::move(notify)));
        subscription->told_ = resume ? after->revision : revision_;
        subscription->whole_ = !resume;
        subscription->resync_ = after.has_value() && !resume;
        subscriptions_.insert(subscription.get());
        subscription->registered_ = true;
        return subscription;
    } catch (const std::bad_alloc&) {
        // As after the last Unsubscribe: nothing is kept without a watch.
        if (subscriptions_.empty()) ClearLocked();
        throw;
    }
}

void CatalogFeed::Unsubscribe(CatalogSubscription* subscription) noexcept {
    std::lock_guard lock(mutex_);
    subscriptions_.erase(subscription);
    // Nothing is kept without a subscription; the next one reads the catalog again.
    if (subscriptions_.empty()) ClearLocked();
    else TrimLocked();
}

CatalogSubscription::CatalogSubscription(
    std::shared_ptr<CatalogFeed> feed, bool users, std::uint64_t start, std::function<void()> notify)
    : feed_(std::move(feed)), users_(users), start_(start), notify_(std::move(notify)), next_(start + 1U) {}

CatalogSubscription::~CatalogSubscription() {
    if (registered_) feed_->Unsubscribe(this);
}

std::optional<CatalogSubscription::Frame> CatalogSubscription::Next() {
    std::lock_guard lock(feed_->mutex_);
    if (ended_) return std::nullopt;
    if (failed_) {
        ended_ = true;
        return Frame{.bytes = std::make_shared<const std::string>(
                         Protocol::Error("INTERNAL", "the catalog feed failed; watch the catalog again",
                             {{"reason", "watch_feed_failed"}})),
            .close = true};
    }
    // The next change left the history, or AFTER named a position it does not
    // hold: the consumer rebuilds its catalog from the whole-catalog push that
    // follows.
    if (resync_ || (!whole_ && next_ <= feed_->dropped_through_)) {
        resync_ = false;
        whole_ = true;
        std::string out = ">5\r\n";
        Protocol::AppendBulk(out, "resync");
        Protocol::AppendBulk(out, StoreIdHex(feed_->epoch()));
        Protocol::AppendInteger(out, feed_->revision_);
        Protocol::AppendNull(out);
        Protocol::AppendNull(out);
        return Frame{.bytes = std::make_shared<const std::string>(std::move(out)), .close = false};
    }
    if (whole_) {
        auto bytes = feed_->Whole(users_);
        whole_ = false;
        next_ = feed_->revision_ + 1U;
        told_ = feed_->revision_;
        feed_->TrimLocked();
        return Frame{.bytes = std::move(bytes), .close = false};
    }
    const auto& history = feed_->history_;
    // Entries in revision order, possibly with gaps.
    auto at = std::lower_bound(history.begin(), history.end(), next_,
        [](const CatalogFeed::Entry& entry, std::uint64_t revision) { return entry.revision < revision; });
    for (; at != history.end(); ++at) {
        const auto& entry = *at;
        next_ = entry.revision + 1U;
        if (const auto& bytes = users_ ? entry.full : entry.limited) {
            told_ = entry.revision;
            return Frame{.bytes = bytes, .close = false};
        }
    }
    // Later revisions changed nothing this watch sees: its catalog is the
    // catalog of the last one.
    if (told_ < feed_->known_) {
        told_ = feed_->known_;
        next_ = told_ + 1U;
        std::string out = ">3\r\n";
        Protocol::AppendBulk(out, "progress");
        Protocol::AppendBulk(out, StoreIdHex(feed_->epoch()));
        Protocol::AppendInteger(out, told_);
        return Frame{.bytes = std::make_shared<const std::string>(std::move(out)), .close = false};
    }
    return std::nullopt;
}

}  // namespace chunkdb
