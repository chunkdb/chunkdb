#include "server_feed.hpp"
#include "server_idle.hpp"
#include "server_tls.hpp"
#include "feed_protocol.hpp"
#include "cql.hpp"
#include "user_registry.hpp"
#include "catalog_feed.hpp"
#include "chunkdb/logging.hpp"
#include <algorithm>
#include <climits>
#include <iterator>
#include <limits>
#include <unordered_map>
#include <utility>
#ifdef CHUNKDB_WITH_OPENSSL
#include <openssl/err.h>
#endif
#ifndef _WIN32
#include <sys/uio.h>
#include <unistd.h>
#endif
namespace chunkdb {
using namespace server_detail;
namespace {
using Clock = std::chrono::steady_clock;

bool WouldBlock(int error) {
#ifdef _WIN32
    return error == WSAEWOULDBLOCK;
#else
    return error == EAGAIN || error == EWOULDBLOCK;
#endif
}
std::shared_ptr<const std::string> Frame(const std::shared_ptr<const FeedEntry>& entry) {
    if (entry->protocol_frame) return entry->protocol_frame;
    return std::make_shared<const std::string>(EncodeFeedEntry(*entry));
}
}
FeedIo::FeedIo(ChunkServer& server) : server_(server), poller_(server.config_.max_watches) {}
std::size_t FeedIo::PlainBatchSize() noexcept {
#ifndef _WIN32
    const auto maximum = sysconf(_SC_IOV_MAX);
    if (maximum > 0) return std::min(static_cast<std::size_t>(maximum), SlotWatch::kReadyBatch);
#endif
    return SlotWatch::kDeliveryBatch;
}
void FeedDeliveryTestAccess::SetHook(ChunkServer& server, FeedDeliveryTestHook* hook) {
    InstallHook(server, hook, true);
}
void FeedDeliveryTestAccess::SetObserverHook(ChunkServer& server, FeedDeliveryTestHook* hook) {
    InstallHook(server, hook, false);
}
void FeedDeliveryTestAccess::SetFeedIoObserverHook(ChunkServer& server, FeedDeliveryTestHook* hook) {
    auto io = server.FeedIoHandle();
    if (!io) throw std::logic_error("a feed I/O observer needs the server's transports");
    io->hook_.store(hook, std::memory_order_release);
}
void FeedDeliveryTestAccess::SetPendingObserverHook(ChunkServer& server, FeedDeliveryTestHook* hook) {
    {
        std::lock_guard lock(server.pending_clients_mutex_);
        server.delivery_test_hook_.store(hook, std::memory_order_release);
        for (auto* worker : server.parked_workers_) worker->pending_ready.notify_one();
    }
    server.pending_clients_cv_.notify_all();
}
std::shared_ptr<StatementControl> FeedDeliveryTestAccess::CurrentStatement(ChunkServer& server, std::uint64_t id) {
    std::lock_guard lock(server.connections_mutex_);
    const auto found = server.connections_.find(id);
    if (found == server.connections_.end()) return {};
    const auto connection = found->second.lock();
    if (!connection) return {};
    std::lock_guard state_lock(connection->record->mutex);
    return connection->record->statement;
}
bool FeedDeliveryTestAccess::ConnectionStillOwned(ChunkServer& server, std::uint64_t id) {
    std::lock_guard lock(server.connections_mutex_);
    const auto found = server.connections_.find(id);
    return found != server.connections_.end() && !found->second.expired();
}
std::optional<bool> FeedDeliveryTestAccess::SocketNonBlocking(ChunkServer& server, std::uint64_t id) {
#ifdef _WIN32
    (void)server; (void)id;
    return std::nullopt;
#else
    std::shared_ptr<ServerConnection> connection;
    {
        std::lock_guard lock(server.connections_mutex_);
        const auto found = server.connections_.find(id);
        if (found != server.connections_.end()) connection = found->second.lock();
    }
    if (!connection || connection->socket == kInvalidSocket) return std::nullopt;
    const int flags = fcntl(connection->socket, F_GETFL, 0);
    if (flags < 0) return std::nullopt;
    return (flags & O_NONBLOCK) != 0;
#endif
}
std::optional<std::pair<long, long>> FeedDeliveryTestAccess::SocketTimeouts(ChunkServer& server, std::uint64_t id) {
#ifdef _WIN32
    (void)server; (void)id;
    return std::nullopt;
#else
    std::shared_ptr<ServerConnection> connection;
    {
        std::lock_guard lock(server.connections_mutex_);
        const auto found = server.connections_.find(id);
        if (found != server.connections_.end()) connection = found->second.lock();
    }
    if (!connection || connection->socket == kInvalidSocket) return std::nullopt;
    const auto read = [&](int option) -> std::optional<long> {
        timeval value{};
        socklen_t size = sizeof(value);
        if (getsockopt(connection->socket, SOL_SOCKET, option, &value, &size) != 0) return std::nullopt;
        return static_cast<long>(value.tv_sec) * 1000L + static_cast<long>(value.tv_usec) / 1000L;
    };
    const auto receive = read(SO_RCVTIMEO), send = read(SO_SNDTIMEO);
    if (!receive || !send) return std::nullopt;
    return std::make_pair(*receive, *send);
#endif
}
void FeedDeliveryTestAccess::WakeTransport(ChunkServer& server) {
    if (auto io = server.IdleIoHandle()) io->Wake();
}
std::shared_ptr<void> FeedDeliveryTestAccess::ReserveReplyCredit(ChunkServer& server, std::size_t bytes) {
    if (auto io = server.IdleIoHandle()) return io->data_output_credit_->TryAcquire(bytes);
    return {};
}
std::shared_ptr<void> FeedDeliveryTestAccess::ReservePipelineReplyCredit(ChunkServer& server, std::size_t bytes) {
    if (auto io = server.IdleIoHandle()) return io->pipeline_output_credit_->TryAcquire(bytes);
    return {};
}
std::shared_ptr<void> FeedDeliveryTestAccess::ReserveListingReplyCredit(ChunkServer& server, std::size_t bytes) {
    if (auto io = server.IdleIoHandle()) return io->listing_output_credit_->TryAcquire(bytes);
    return {};
}
std::optional<std::size_t> FeedDeliveryTestAccess::RequestLineCapacity(ChunkServer& server, std::uint64_t id) {
    std::lock_guard lock(server.connections_mutex_);
    const auto found = server.connections_.find(id);
    const auto connection = found == server.connections_.end() ? nullptr : found->second.lock();
    if (!connection) return std::nullopt;
    return connection->request_line.capacity();
}
void FeedDeliveryTestAccess::InstallHook(ChunkServer& server, FeedDeliveryTestHook* hook, bool wake) {
    // The feed I/O exists from when Run starts its transports, after the
    // listener is published, until Stop; a hook installed outside that window
    // would not reach it. Clearing a hook needs no transports.
    auto io = server.FeedIoHandle();
    if (!io && hook != nullptr)
        throw std::logic_error("a delivery hook needs the server's transports: install it once a request has been answered");
    server.delivery_test_hook_.store(hook, std::memory_order_release);
    if (!io) return;
    {
        std::lock_guard lock(io->catchup_mutex_);
        io->hook_.store(hook, std::memory_order_release);
        for (const auto& entry : io->slots_) entry.second.state->hook_.store(hook, std::memory_order_release);
    }
    if (wake) io->Wake();
}
FeedIo::~FeedIo() {
    Stop();
}
void FeedIo::Start() {
    for (std::size_t i = 0U; i < archive_threads_.size(); ++i)
        archive_threads_[i] = std::thread([this, i] { OpenSlotArchives(i); });
    catchup_thread_ = std::thread([this] { CatchUp(); });
    thread_ = std::thread([this] { Run(); });
}
void FeedIo::Stop() {
    Wake();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kBeforeIoJoin, 0U);
    if (thread_.joinable()) thread_.join();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterIoJoin, 0U);
    { std::lock_guard lock(catchup_mutex_); catchup_stop_ = true; }
    catchup_cv_.notify_one();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kBeforeCatchUpJoin, 0U);
    if (catchup_thread_.joinable()) catchup_thread_.join();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterCatchUpJoin, 0U);
    {
        std::lock_guard lock(archive_mutex_);
        archive_stop_ = true;
        archive_jobs_.clear();
    }
    archive_cv_.notify_all();
    for (auto& worker : archive_threads_) if (worker.joinable()) worker.join();
}
void FeedIo::WakeCatchUp() noexcept {
    // A skipped signal precedes the worker's clear, so its next scan sees it.
    if (slot_count_.load(std::memory_order_acquire) == 0U ||
        catchup_signaled_.exchange(true, std::memory_order_acq_rel)) return;
    { std::lock_guard lock(catchup_mutex_); catchup_wake_ = true; }
    catchup_cv_.notify_one();
}
void FeedIo::Wake() noexcept {
    WakeCatchUp();
    WakePoll();
}
void FeedIo::WakePoll() noexcept {
    io_scan_.store(true, std::memory_order_release);
    poller_.Wake();
}
void FeedIo::WakeSlotSocket(SlotWatch& slot) noexcept {
    if (!slot.io_pending_.exchange(true, std::memory_order_acq_rel)) {
        slot.Count(SlotDeliveryMetrics::kSocketWakes);
        poller_.Wake();
    }
}
void FeedIo::WakeSlotWork(const SlotWatch& slot, SlotWatch::WorkSignal reason) noexcept {
    bool signal;
    {
        std::lock_guard lock(catchup_mutex_);
        using Signal = SlotWatch::WorkSignal;
        const auto target = reason == Signal::kPoolTurn ? slots_.end() : slots_.find(slot.work_token_);
        const auto table = reason == Signal::kLocal ? slot_tables_.end() : slot_tables_.find(slot.table_.get());
        if (target == slots_.end() && table == slot_tables_.end()) return;
        if (target != slots_.end()) target->second.pending = true;
        if (table != slot_tables_.end()) {
            if (reason == Signal::kCredit) table->second.credit = true;
            else table->second.pool_turn = true;
        }
        signal = !std::exchange(catchup_pending_, true);
    }
    if (signal) catchup_cv_.notify_one();
}
void FeedIo::QueueSlotArchive(SlotWatch& slot, const std::shared_ptr<SlotWatch::ArchiveOpen>& request) {
    {
        std::lock_guard lock(archive_mutex_);
        archive_jobs_.push_back({slot.work_token_, slot.table_.get(), slot.weak_from_this(), request});
    }
    archive_cv_.notify_one();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kSlotArchiveQueued, static_cast<std::size_t>(slot.work_token_));
}
void FeedIo::RetireSlotFeed(std::list<SlotWatch::RetiredFeed>& feed) noexcept {
    {
        std::lock_guard lock(archive_mutex_);
        retired_feeds_.splice(retired_feeds_.end(), feed);
    }
    archive_cv_.notify_one();
}
void FeedIo::OpenSlotArchives(std::size_t worker) {
    const auto busy = [&](const Table* table, bool only_retiring) {
        return std::any_of(active_archives_.begin(), active_archives_.end(), [&](const auto& job) {
            return job.table == table && (!only_retiring || job.retiring);
        });
    };
    for (;;) {
        SlotWatch::RetiredFeed feed;
        ArchiveJob job;
        std::shared_ptr<SlotWatch::ArchiveOpen> request;
        {
            std::unique_lock lock(archive_mutex_);
            // ReleaseFeed takes exclusive admission. Let same-table discovery
            // finish before teardown can block its neighbors' status checks.
            const auto retired = std::find_if(retired_feeds_.begin(), retired_feeds_.end(),
                [&](const auto& item) { return !busy(item.table.get(), false); });
            if (retired != retired_feeds_.end()) {
                feed = std::move(*retired);
                retired_feeds_.erase(retired);
                active_archives_[worker] = {feed.table.get(), true};
            } else if (!archive_jobs_.empty() && !busy(archive_jobs_.front().table, true)) {
                job = std::move(archive_jobs_.front());
                archive_jobs_.pop_front();
                request = job.request.lock();
                if (!request) continue;
                active_archives_[worker] = {job.table, false};
            } else {
                if (archive_stop_ && retired_feeds_.empty()) return;
                archive_cv_.wait(lock);
                continue;
            }
        }
        if (feed.subscription) feed.subscription.reset();
        else {
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeSlotArchiveOpen, static_cast<std::size_t>(job.token));
            request->Read();
            if (request->name.empty()) {
                std::lock_guard lock(catchup_mutex_);
                if (const auto table = slot_tables_.find(job.table); table != slot_tables_.end()) {
                    table->second.archive_ready = true;
                    if (!std::exchange(catchup_pending_, true)) catchup_cv_.notify_one();
                }
            } else if (const auto watch = job.watch.lock()) WakeSlotWork(*watch, SlotWatch::WorkSignal::kLocal);
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kSlotArchiveReady, static_cast<std::size_t>(job.token));
        }
        { std::lock_guard lock(archive_mutex_); active_archives_[worker] = {}; }
        archive_cv_.notify_all();
    }
}
bool FeedIo::Add(std::shared_ptr<ServerConnection> connection) {
    { std::lock_guard lock(mutex_);
      if (!server_.running_.load()) return false;
      incoming_.push_back(std::move(connection)); }
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterIoAdd, 0U);
    Wake();
    return true;
}
class FeedIo::ReservedSlot final : public SlotWatchReservation {
  public:
    explicit ReservedSlot(std::shared_ptr<FeedIo> io) : io_(std::move(io)) {
        // Allocate both nodes before binding the slot owner or deciding a member join.
        decltype(io_->slots_) slots;
        slot_ = slots.extract(slots.try_emplace(0U).first);
        decltype(io_->slot_tables_) tables;
        table_ = tables.extract(tables.try_emplace(nullptr).first);
        table_.mapped().history = std::make_shared<SlotWatch::ArchiveHistory>();
    }
    ~ReservedSlot() override {
        if (!io_) return;
        std::lock_guard lock(io_->catchup_mutex_);
        --io_->reserved_slots_;
    }
    void Publish(std::shared_ptr<SlotWatch> state) noexcept override {
        const auto io = std::move(io_);
        std::lock_guard lock(io->catchup_mutex_);
        --io->reserved_slots_;
        // If shutdown already drained the worker, the connection owns
        // cleanup. The worker never sees a watch whose bind is in flight.
        if (io->catchup_stop_) return;
        const auto token = ++io->next_slot_token_;
        state->member_transport_ = !state->member_generation().empty();
        const auto hook = io->hook_.load(std::memory_order_acquire);
        state->hook_.store(hook, std::memory_order_release);
        if (hook) state->metrics_ = hook->ObserveSlot(state->claim_->name);
        state->work_token_ = token;
        state->notifier_ = io;
        table_.key() = state->table_.get();
        auto& table = io->slot_tables_.insert(std::move(table_)).position->second;
        ++table.watches;
        state->archive_history_ = table.history;
        slot_.key() = token;
        slot_.mapped().state = std::move(state);
        slot_.mapped().deadline.emplace(token);
        io->slots_.insert(std::move(slot_));
        io->slot_count_.store(io->slots_.size(), std::memory_order_release);
    }
  private:
    std::shared_ptr<FeedIo> io_;
    decltype(FeedIo::slots_)::node_type slot_;
    decltype(FeedIo::slot_tables_)::node_type table_;
};

std::unique_ptr<SlotWatchReservation> FeedIo::ReserveSlot() {
    std::lock_guard lock(catchup_mutex_);
    const auto used = slots_.size() + reserved_slots_;
    if (!server_.running_.load() || used >= server_.config_.max_watches) return {};
    auto reservation = std::make_unique<ReservedSlot>(shared_from_this());
    ++reserved_slots_;
    return reservation;
}
void FeedIo::CatchUp() {
    const auto sweep_interval = [&] {
        constexpr auto interval = std::chrono::milliseconds(100);
        if (const auto* hook = hook_.load(std::memory_order_acquire)) return hook->SlotSweepInterval(interval);
        return interval;
    };
    auto sweep_at = Clock::now() + sweep_interval();
    ConnectionDeadlines deadlines;
    // Only this worker erases entries. Other threads can insert while it works.
    std::vector<std::pair<std::uint64_t, SlotWork*>> work;
    std::vector<std::shared_ptr<SlotWatch::ArchiveHistory>> offers;
    const auto fail = [&](const std::exception& error) {
        LogMessage(LogLevel::kError, LogComponent::kServer, "slot catch-up terminated", {{"error", error.what()}});
        server_.Stop();
    };
    try {
    bool batch_exhausted = false;
    std::uint64_t last_served = 0U;
    std::vector<SlotWork*> resume;
    for (;;) {
        bool stop;
        bool sweep;
        std::size_t due_count = 0U;
        {
            if (!batch_exhausted) {
                if (auto* hook = hook_.load(std::memory_order_acquire))
                    hook->Run(FeedDeliveryTestHook::Point::kBeforeCatchUpWait, 0U);
            }
            std::unique_lock lock(catchup_mutex_);
            if (!resume.empty()) {
                for (auto* slot : resume) slot->pending = true;
                resume.clear();
                catchup_pending_ = true;
            }
            const auto due = std::min(sweep_at, deadlines.Next().value_or(Clock::time_point::max()));
            if (!batch_exhausted)
                catchup_cv_.wait_until(lock, due, [&] { return catchup_stop_ || catchup_wake_ || catchup_pending_; });
            stop = catchup_stop_;
            const auto now = Clock::now();
            bool archive_delivery = false;
            // A decoded revision that needs room waits while ready watches
            // consume the retained entries. A watch that blocks on credit
            // gives up its turn and can reopen after the window advances.
            for (const auto& entry : slot_tables_) {
                const auto& history = entry.second.history;
                if (history->staged) {
                    history->offering = true;
                    history->offer_more = false;
                    offers.push_back(history);
                }
                archive_delivery |= history->offering || history->resume_offer;
            }
            sweep = std::exchange(catchup_wake_, false) || stop || now >= sweep_at;
            if (sweep) {
                // Still sweep deferred ACK persistence and terminal state.
                // Notifications share the same full pass as a periodic sweep.
                catchup_signaled_.exchange(false, std::memory_order_acq_rel);
                for (auto& [token, slot] : slots_) {
                    slot.pending = false;
                    work.emplace_back(token, &slot);
                }
            } else {
                while (const auto token = deadlines.TakeDue(now)) {
                    work.emplace_back(*token, &slots_.at(*token));
                    ++due_count;
                }
                if (catchup_pending_ || archive_delivery) {
                    for (auto& [token, slot] : slots_) {
                        const auto& state = *slot.state;
                        bool selected = std::exchange(slot.pending, false);
                        if (!selected && (archive_delivery || state.waiting_table_credit_ ||
                            state.waiting_pool_turn_ || state.waiting_archive_)) {
                            const auto& table = slot_tables_.at(state.table_.get());
                            selected = table.history->offering || table.history->resume_offer ||
                                (state.waiting_table_credit_ && table.credit) ||
                                (state.waiting_pool_turn_ && table.pool_turn) ||
                                (state.waiting_archive_ && table.archive_ready);
                        }
                        if (selected)
                            work.emplace_back(token, &slot);
                    }
                }
                if (due_count != 0U && work.size() > 1U) {
                    std::sort(work.begin(), work.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
                    work.erase(std::unique(work.begin(), work.end()), work.end());
                }
            }
            if (std::exchange(catchup_pending_, false))
                for (auto& entry : slot_tables_)
                    entry.second.credit = entry.second.pool_turn = entry.second.archive_ready = false;
            if (archive_delivery)
                for (const auto& entry : slot_tables_) entry.second.history->resume_offer = false;
        }
        if (due_count != 0U)
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kSlotDeadlineDue, due_count);
        if (auto* hook = hook_.load(std::memory_order_acquire); hook && !work.empty()) {
            using Point = FeedDeliveryTestHook::Point;
            hook->Run(sweep ? Point::kSlotSweep : Point::kSlotTargetedWork, work.size());
        }
        batch_exhausted = false;
        // A resumed watch goes behind ready peers, including ones that
        // became ready while its previous turn was running.
        const auto next = std::upper_bound(work.begin(), work.end(), last_served,
            [](auto token, const auto& item) { return token < item.first; });
        std::rotate(work.begin(), next, work.end());
        for (const auto& [token, slot] : work) {
            last_served = token;
            const auto state = slot->state;
            if (stop) state->Cancel();
            // An idle step waits for the wake of the event it needs, or the sweep.
            const bool more = state->WorkBatch();
            if (state->Finished()) {
                deadlines.Remove(*slot->deadline);
                {
                    std::lock_guard lock(archive_mutex_);
                    // A shared open can outlive its initiating watch.
                    if (std::erase_if(archive_jobs_, [](const auto& job) { return job.request.expired(); }) != 0U)
                        archive_cv_.notify_all();
                }
                std::shared_ptr<SlotWatch::ArchiveHistory> retired_history;
                {
                    std::lock_guard lock(catchup_mutex_);
                    slots_.erase(token);
                    const auto table = slot_tables_.find(state->table_.get());
                    if (--table->second.watches == 0U) {
                        retired_history = std::move(table->second.history);
                        slot_tables_.erase(table);
                    }
                    slot_count_.store(slots_.size(), std::memory_order_release);
                }
            } else if (!stop) {
                if (more) {
                    const auto& history = state->archive_history_;
                    // Another bounded turn can offer more of the old window
                    // to a watch that used its whole work slice.
                    if (history->offering && state->HasArchiveOffer()) history->offer_more = true;
                    batch_exhausted = true;
                    resume.push_back(slot);
                }
                const auto progress = state->progress_wait_.value_or(Clock::time_point::max());
                deadlines.Set(*slot->deadline, std::min(progress, state->AckDeadline().value_or(Clock::time_point::max())));
            }
        }
        if (stop) return;
        for (const auto& history : offers) {
            history->offering = false;
            if (!history->offer_more) {
                const auto evicted = history->PublishStaged();
                if (evicted != 0U)
                    if (auto* hook = hook_.load(std::memory_order_acquire))
                        hook->Run(FeedDeliveryTestHook::Point::kSlotArchiveEvicted, evicted);
                history->resume_offer = true;
            }
            batch_exhausted = true;
        }
        offers.clear();
        work.clear();
        if (sweep) sweep_at = Clock::now() + sweep_interval();
    }
    } catch (const std::bad_alloc& error) { fail(error); }
      catch (const std::logic_error& error) { fail(error); }
      catch (const std::runtime_error& error) { fail(error); }
    decltype(slots_) states;
    { std::lock_guard lock(catchup_mutex_); catchup_stop_ = true; states.swap(slots_); slot_tables_.clear(); slot_count_.store(0U, std::memory_order_release); }
    for (const auto& entry : states) { entry.second.state->Cancel(); entry.second.state->WorkStep(); }
}
void FeedIo::Queue(Watch& watch, std::shared_ptr<const std::string> bytes, std::optional<std::uint64_t> revision, bool charged, bool excess) {
    watch.output.push_back({std::move(bytes), revision, charged, excess});
    watch.bytes += watch.output.back().bytes->size();
    // A reader that stops cannot hold the excess pool or a group assignment
    // indefinitely, even before a complete mutation starts an ACK deadline.
    if (excess) ++watch.excess_frames;
    if (!watch.write_progress && (excess || watch.IsMember())) watch.write_progress = std::chrono::steady_clock::now();
}
std::optional<std::chrono::steady_clock::time_point> FeedIo::WriteDeadline(const Watch& watch) const {
    if (watch.dead || watch.closing || !watch.write_progress) return std::nullopt;
    const auto& slot = watch.connection->session.slot_watch;
    if (slot && slot->Rebalancing() && !watch.return_ready && !watch.close) return std::nullopt;
    return *watch.write_progress + std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
}
bool FeedIo::ExpireStalledWrite(Watch& watch, std::chrono::steady_clock::time_point now) {
    const auto deadline = WriteDeadline(watch);
    if (!deadline || now < *deadline) return false;
    LogMessage(LogLevel::kWarn, LogComponent::kServer, "slot watch made no write progress",
        {{"unsent_bytes", std::to_string(watch.bytes)}, {"timeout_ms", std::to_string(server_.config_.client_io_timeout_ms)}});
    watch.dead = true;
    return true;
}
void FeedIo::ReleaseOutput(Watch& watch, const std::shared_ptr<SlotWatch>& slot) {
    // A dropped queue is never written; release its slot charges now.
    std::size_t released = 0U;
    if (slot) {
        auto offset = watch.offset;
        for (const auto& output : watch.output) {
            if (output.charged) released += output.bytes->size() - offset;
            offset = 0U;
        }
    }
    watch.output.clear(); watch.bytes = 0U; watch.offset = 0U; watch.excess_frames = 0U;
    watch.write_progress.reset();
    if (released != 0U) {
        slot->Consumed(released);
        WakeSlotWork(*slot, SlotWatch::WorkSignal::kCredit);
    }
}
bool FeedIo::ReadyToEnd(Watch& watch) {
    const auto& slot = watch.connection->session.slot_watch;
    if (!slot || slot->Finished()) { watch.closing = false; return true; }
    // Only the catch-up worker can destroy the archive/subscription and stage
    // the accepted ACK. Its completion wakes I/O after releasing the claim.
    if (!watch.closing) { watch.closing = true; slot->Cancel(); }
    return false;
}
void FeedIo::Reject(Watch& watch, std::string message) {
    watch.close = true;
    Queue(watch, std::make_shared<const std::string>(Protocol::Error("PROTOCOL", message,
        {{"reason", "watch_protocol"}})));
}
bool FeedIo::Permitted(Watch& watch) {
    if (watch.right_lost) return false;
    const auto& right = watch.connection->session.watch_right;
    if (!right) return true;
    const auto state = right->Check();
    if (state == ReadRightCheck::State::kHeld) [[likely]] return true;
    // Every frame pulled after the change is still queued here: drop all
    // that the socket has not started, as on an ACK timeout. A started
    // frame or a pinned TLS retry cannot take an error; close instead.
    watch.right_lost = true;
    if (watch.offset != 0U || watch.write_size != 0) { watch.dead = true; return false; }
    if (const auto& slot = watch.connection->session.slot_watch)
        for (const auto& output : watch.output)
            if (output.charged) slot->Consumed(output.bytes->size());
    watch.output.clear(); watch.bytes = 0U; watch.excess_frames = 0U;
    watch.write_progress.reset();
    Queue(watch, std::make_shared<const std::string>(
        right->catalog() ? CommandEngine::LostCatalogWatchReply(state == ReadRightCheck::State::kNoUser, right->missing_catalog_right())
            : right->replication() ? CommandEngine::LostReplicationWatchReply(state == ReadRightCheck::State::kNoUser)
            : CommandEngine::LostWatchReply(state == ReadRightCheck::State::kNoUser, right->table())));
    watch.close = true;
    watch.close_immediate = true; // One best-effort nonblocking terminal write, then close.
    return false;
}
void FeedIo::AdvanceOrdinary(Watch& watch, WireBatch frames, std::size_t written) {
    // Only unsent frames need queue nodes. A short write can finish several
    // pushes and pin the next one at an offset, including across a resync.
    if (written != 0U) {
        auto* observer = watch.observe_writes ? hook_.load(std::memory_order_acquire) : nullptr;
        const auto sent_at = observer ? Clock::now() : Clock::time_point{};
        while (!frames.empty() && written >= frames.front().bytes->size()) {
            written -= frames.front().bytes->size();
            if (observer) observer->ObserveOrdinaryFrame(FeedDeliveryTestHook::OrdinaryFrameStage::kSent,
                frames.front().revision, sent_at);
            frames.front().bytes.reset();
            frames = frames.subspan(1U);
        }
    }
    for (auto& frame : frames)
        Queue(watch, std::move(frame.bytes), watch.observe_writes ? std::optional{frame.revision} : std::nullopt);
    if (written != 0U) Advance(watch, written);
}
void FeedIo::Pull(Watch& watch, std::size_t share, WireBatch* direct) {
    if (watch.close || watch.dead) return;
    if (const auto& slot = watch.connection->session.slot_watch) {
        const bool takeover = slot->TakingOver();
        const bool rebalance = slot->Rebalancing();
        if ((takeover || rebalance) && !slot->Finished()) return;
        if (slot->AckTimedOut() || takeover || rebalance) {
            // A dead consumer cannot be allowed to hold the connection while
            // buffered mutations drain. Never inject an error inside a partial
            // RESP frame or replace SSL_write's pinned retry buffer.
            if (watch.return_ready) return;
            if (watch.offset != 0U || watch.write_size != 0) { watch.dead = true; return; }
            ReleaseOutput(watch, slot);
            if (takeover) {
                Queue(watch, std::make_shared<const std::string>(Protocol::Error("KILLED", "slot ownership was taken over",
                    {{"reason", "slot_takeover"}})), {}, false);
            } else if (auto terminal = slot->Take(std::numeric_limits<std::size_t>::max(), true)) {
                Queue(watch, std::move(terminal->bytes), terminal->revision, terminal->charged);
                if (rebalance && terminal->resume) {
                    watch.unwatch = true;
                    watch.return_ready = true;
                    return;
                }
            }
            watch.close = true;
            watch.close_immediate = true; // One best-effort nonblocking terminal write, then close.
            return;
        }
        // Admission bounds all charged output, including what this queue
        // already holds, and frames accepted before another watch reduced the
        // share. Take accepted output whenever it is ready; Read bounds the
        // uncharged replies queued beside it.
        const auto limit = watch.connection->tls ? SlotWatch::kDeliveryBatch : plain_batch_;
        const auto batch = std::span{pulled_slot_output_}.first(limit);
        const auto taken = slot->TakeBatch(batch, share > 128U ? share - 128U : share);
        if (taken != 0U) {
            slot->Count(SlotDeliveryMetrics::kPulls);
            slot->Count(SlotDeliveryMetrics::kPulledFrames, taken);
            if (!watch.slot_work) watch.slot_work = SlotWatch::WorkSignal::kLocal;
        }
        for (auto& entry : batch.first(taken)) {
            watch.close = entry.close;
            watch.return_ready = entry.resume;
            Queue(watch, std::move(entry.bytes), entry.revision, entry.charged, entry.excess);
        }
        watch.pull_again = taken == limit && !watch.close && !watch.return_ready;
        return;
    }
    if (watch.unwatch) return;
    if (const auto& catalog = watch.connection->session.catalog_watch) {
        for (std::size_t i = 0U; i < 64U; ++i) {
            // A push waits in the feed while this queue holds its share; one
            // push larger than the share is queued alone.
            if (!watch.output.empty() && watch.bytes >= share) { watch.pull_again = true; return; }
            auto frame = catalog->Next();
            if (!frame) return;
            watch.close = frame->close;
            Queue(watch, std::move(frame->bytes));
            if (watch.close) return;
        }
        watch.pull_again = true;
        return;
    }
    const auto resync = [&] {
        watch.merge.Clear(); watch.held.reset();
        // Finish an in-progress frame, preserving SSL_write's exact retry.
        const bool pinned = !watch.output.empty() && (watch.offset != 0U || watch.write_size != 0);
        // Only pushes are dropped: a reply to a line read on the stream, such
        // as WATCH AREA, is still owed and keeps its place.
        std::deque<Watch::Output> kept;
        for (auto& output : watch.output)
            if ((pinned && kept.empty()) || output.bytes->front() != '>') kept.push_back(std::move(output));
        watch.output = std::move(kept);
        watch.bytes = 0U;
        for (const auto& output : watch.output) watch.bytes += output.bytes->size();
        watch.bytes -= watch.offset;
        Queue(watch, std::make_shared<const std::string>(watch.connection->session.watch->ResyncFrame()));
    };
    if (watch.area_reply) {
        if (!watch.output.empty()) return;
        // Finish the old area's buffered pushes without pulling from the
        // subscription, which now uses the new areas.
        bool overflow = false;
        if (!watch.merge.empty() || watch.held) {
            auto bytes = Frame(!watch.merge.empty() ? watch.merge.Take() : std::exchange(watch.held, nullptr));
            if (bytes->size() <= share) {
                Queue(watch, std::move(bytes));
                return;
            }
            overflow = true;
        }
        Queue(watch, std::exchange(watch.area_reply, nullptr));
        watch.read_again = true;
        if (overflow) { resync(); return; }
    }
    constexpr std::size_t kBatchSize = 64U;
    const auto& subscription = watch.connection->session.watch;
    const auto defer_progress = [&] {
        watch.next_progress = Clock::now() + std::chrono::milliseconds(server_.config_.feed_progress_ms);
    };
    const auto progress_if_due = [&] {
        // The subscription has passed the merged pushes; no progress before their frame.
        if (!watch.merge.empty()) return;
        const auto now = Clock::now();
        if (now < watch.next_progress) return;
        watch.next_progress = now + std::chrono::milliseconds(server_.config_.feed_progress_ms);
        const auto position = subscription->Progress();
        if (!position) return;
        FeedEntry progress; progress.kind = FeedEntry::Kind::kProgress; progress.position = *position;
        auto frame = std::make_shared<const std::string>(EncodeFeedEntry(progress));
        // A full queue waits for its socket; a timer never discards data.
        if (frame->size() <= share && watch.bytes <= share - frame->size()) Queue(watch, std::move(frame));
    };
    if (!watch.held && watch.merge.empty()) {
        const auto frames = std::span{pulled_ordinary_output_}.first(watch.connection->tls ? kBatchSize : plain_batch_);
        const auto available = share - std::min(share, watch.bytes);
        // Let a plain socket try the fitting prefix before checking for
        // overflow on the next turn. A writable socket can free its share.
        const auto batch_bytes = watch.connection->tls ? std::numeric_limits<std::size_t>::max() :
            std::min(available, SlotWatch::kDeliveryBatchBytes);
        if (const auto batch = subscription->TakeFrames(frames, available, batch_bytes)) {
            if (batch->changed) defer_progress();
            if (batch->overflow) {
                for (auto& frame : frames.first(batch->count)) frame.bytes.reset();
                resync();
                return;
            }
            if (batch->count != 0U) {
                auto* hook = hook_.load(std::memory_order_acquire);
                watch.observe_writes = hook && hook->ObserveOrdinaryFrames();
                // A mutation batch defers progress, so no later output can
                // overtake it before Serve checks permissions and writes.
                if (direct && batch->changed && !watch.connection->tls && watch.output.empty() && !watch.write_blocked)
                    *direct = frames.first(batch->count);
                else AdvanceOrdinary(watch, frames.first(batch->count), 0U);
                if (watch.observe_writes) {
                    const auto queued_at = Clock::now();
                    for (std::size_t i = 0U; i < batch->count; ++i)
                        hook->ObserveOrdinaryFrame(FeedDeliveryTestHook::OrdinaryFrameStage::kQueued, frames[i].revision, queued_at);
                }
                if (hook) hook->Run(FeedDeliveryTestHook::Point::kAfterOrdinaryFeedBatch, batch->count);
            }
            if (batch->more || batch->count == frames.size()) watch.pull_again = true;
            else if (!batch->changed) progress_if_due();
            return;
        }
    }
    // A CHUNKS watch lags while its socket has not taken earlier output. Its
    // pushes then merge, and their frame is queued once that output is sent.
    bool lagging = !watch.output.empty();
    if (!lagging && !watch.merge.empty()) {
        auto bytes = Frame(watch.merge.Take());
        if (bytes->size() > share) { resync(); return; }
        Queue(watch, std::move(bytes));
        lagging = true;
    }
    std::size_t scan_budget = kBatchSize;
    for (std::size_t i = 0; i < kBatchSize && scan_budget != 0U; ++i) {
        auto entry = watch.held ? std::exchange(watch.held, nullptr) : subscription->NextAvailable(scan_budget);
        if (!entry) {
            if (scan_budget == 0U) watch.pull_again = true; // More ring entries may already be ready.
            progress_if_due();
            return;
        }
        if (entry->kind == FeedEntry::Kind::kChange || entry->kind == FeedEntry::Kind::kChunks ||
            entry->kind == FeedEntry::Kind::kReplication || entry->kind == FeedEntry::Kind::kCollect ||
            entry->kind == FeedEntry::Kind::kCompact)
            defer_progress();
        if (entry->kind == FeedEntry::Kind::kResync) watch.merge.Clear(); // It replaces the merged pushes.
        else if (entry->kind == FeedEntry::Kind::kChunks) {
            const auto size = entry->protocol_frame ? entry->protocol_frame->size() : FeedChunksEncodedBytes(*entry);
            const bool fits = size <= share && watch.bytes <= share - size;
            if (lagging || !watch.merge.empty() || (!fits && !watch.output.empty())) {
                if (watch.merge.Add(entry, share)) continue;
                // Another schema version or a full merge: it waits for the merged frame.
                if (!watch.merge.empty()) { watch.held = std::move(entry); return; }
                // A push larger than the share alone resyncs below.
            }
        } else if (entry->kind != FeedEntry::Kind::kEnd && !watch.merge.empty()) {
            watch.held = std::move(entry); // A schema push follows the merged changes.
            return;
        }
        auto bytes = Frame(entry);
        if (entry->kind == FeedEntry::Kind::kEnd) {
            watch.close = true;
            Queue(watch, std::move(bytes));
            return;
        }
        if (bytes->size() > share || watch.bytes > share - bytes->size()) {
            resync(); return;
        }
        Queue(watch, std::move(bytes));
    }
    watch.pull_again = true; // Fair batches; entries still in the ring must not be stranded.
}
void FeedIo::Read(Watch& watch) {
    const auto& slot = watch.connection->session.slot_watch;
    if (watch.unwatch || watch.close || watch.dead || watch.area_reply ||
        (slot && (slot->TakingOver() || slot->Rebalancing()))) return;
    auto& connection = *watch.connection;
    for (std::size_t i = 0; i < 64U; ++i) {
        // Reserve room for a bounded invalid-ACK reply before accepting more
        // input. Pausing POLLIN lets output drain without a busy poll loop.
        if (watch.bytes > std::max<std::size_t>(watch.share, 128U) - 128U) {
            watch.read_paused = true;
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kFeedInputBackpressure, watch.bytes);
            return;
        }
        watch.read_paused = false;
        std::string line;
        bool has_line;
        try { has_line = connection.pending.extract_line(&line, server_.config_.max_line_bytes); }
        catch (const std::runtime_error& error) { Reject(watch, error.what()); return; }
        if (has_line) {
            if (auto refused = server_.engine_->AdmitUserStatement(connection.session, line)) {
                Queue(watch, std::make_shared<const std::string>(std::move(*refused)));
                if (auto* hook = hook_.load(std::memory_order_acquire))
                    hook->Run(FeedDeliveryTestHook::Point::kAfterFeedReplyQueue, watch.bytes);
                continue;
            }
            try {
                auto parsed = cql::Parse(line.substr(0, line.find_first_of("\r\n")));
                if (const auto* ack = std::get_if<cql::Ack>(&parsed.statement); ack && connection.session.slot_watch) {
                    if (auto* hook = hook_.load(std::memory_order_acquire))
                        hook->Run(FeedDeliveryTestHook::Point::kBeforeSlotAck, 0U);
                    // The last check before the ACK is accepted: a change
                    // applied before it refuses the ACK.
                    if (!Permitted(watch)) return;
                    try {
                        // The worker may have queued a terminal error after
                        // the last change was sent. Drain that cause before
                        // handling any more controls on the ended stream.
                        const auto result = connection.session.slot_watch->Ack(ack->revision, ack->generation);
                        if (result == SlotWatch::AckResult::kTerminal) {
                            WakeSlotWork(*connection.session.slot_watch, SlotWatch::WorkSignal::kLocal);
                            return;
                        }
                        if (result == SlotWatch::AckResult::kStaleGeneration)
                            Queue(watch, std::make_shared<const std::string>(Protocol::Error("INVALID_ARGUMENT",
                                "ACK generation does not match the watch", {{"reason", "slot_generation"}})));
                        else if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(FeedDeliveryTestHook::Point::kAfterSlotAck, 0U);
                    }
                    catch (const std::invalid_argument& error) {
                        Queue(watch, std::make_shared<const std::string>(Protocol::Error("INVALID_ARGUMENT", error.what())));
                    }
                    watch.slot_work = SlotWatch::WorkSignal::kCredit;
                    continue;
                }
                if (const auto* replace = std::get_if<cql::Watch>(&parsed.statement); replace && !replace->catalog && replace->table.empty()) {
                    if (!Permitted(watch)) return;
                    auto reply = std::make_shared<const std::string>(server_.engine_->ReplaceWatchAreas(connection.session, replace->areas));
                    if (reply->front() == '%' && (!watch.merge.empty() || watch.held)) {
                        watch.area_reply = std::move(reply);
                        return;
                    }
                    Queue(watch, std::move(reply));
                    continue;
                }
                if (!std::holds_alternative<cql::Unwatch>(parsed.statement)) {
                    Reject(watch, "only UNWATCH, WATCH AREA and a slot's ACK are accepted while watching"); return;
                }
            } catch (const cql::ParseError&) {
                Reject(watch, "only UNWATCH, WATCH AREA and a slot's ACK are accepted while watching"); return;
            }
            watch.unwatch = true;
            if (const auto& slot = connection.session.slot_watch) { slot->Unwatch(); WakeSlotWork(*slot, SlotWatch::WorkSignal::kLocal); }
            else {
                // Establish removal and the linger policy before acknowledging
                // UNWATCH. Queued frames own their bytes and still precede OK.
                connection.session.watch.reset();
                connection.session.catalog_watch.reset();
                watch.merge.Clear(); watch.held.reset();
                watch.return_ready = true;
                Queue(watch, std::make_shared<const std::string>(Protocol::SimpleString("OK")));
            }
            return;
        }
        int result;
#ifdef CHUNKDB_WITH_OPENSSL
        if (connection.tls) {
            ERR_clear_error();
            result = SSL_read(connection.tls, watch.input.data(), static_cast<int>(watch.input.size()));
            if (result <= 0) {
                const auto error = SSL_get_error(connection.tls, result);
                if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE) {
                    watch.read_wait = error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT; return;
                }
                watch.dead = true; return;
            }
            watch.read_wait = POLLIN;
        } else
#endif
        {
            result = static_cast<int>(recv(connection.socket, watch.input.data(), static_cast<int>(watch.input.size()), 0));
            if (result < 0 && IsSocketInterruptedError(CurrentSocketErrorCode())) continue;
            if (result < 0 && WouldBlock(CurrentSocketErrorCode())) { watch.read_wait = POLLIN; return; }
            if (result <= 0) { watch.dead = true; return; }
        }
        connection.pending.append(watch.input.data(), static_cast<std::size_t>(result));
        try { connection.pending.enforce_partial_line_limit(server_.config_.max_line_bytes); }
        catch (const std::runtime_error& error) { Reject(watch, error.what()); return; }
    }
    watch.read_again = true;
}
void FeedIo::Write(Watch& watch) {
    watch.write_blocked = false;
#ifdef CHUNKDB_WITH_OPENSSL
    if (!watch.connection->tls) { WritePlain(watch); return; }
    auto remaining = watch.connection->session.slot_watch ? SlotWatch::kDeliveryBatchBytes : std::numeric_limits<std::size_t>::max();
    for (std::size_t i = 0; i < 64U && remaining != 0U && !watch.output.empty(); ++i) {
        const auto& bytes = *watch.output.front().bytes;
        // One TLS record per call: every completed call is write progress.
        if (watch.write_size == 0)
            watch.write_size = static_cast<int>(std::min({bytes.size() - watch.offset, std::size_t{16384U}, remaining}));
        ERR_clear_error();
        const auto result = SSL_write(watch.connection->tls, bytes.data() + watch.offset, watch.write_size);
        if (result <= 0) {
            const auto error = SSL_get_error(watch.connection->tls, result);
            if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE) {
                watch.write_wait = error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
                watch.write_blocked = true;
                if (error == SSL_ERROR_WANT_WRITE)
                    if (auto* hook = hook_.load(std::memory_order_acquire))
                        hook->Run(FeedDeliveryTestHook::Point::kAfterBlockedFeedWrite, 0U);
                return;
            }
            watch.dead = true; return;
        }
        Advance(watch, static_cast<std::size_t>(result));
        remaining -= static_cast<std::size_t>(result);
        watch.write_size = 0;
        watch.write_wait = POLLOUT;
    }
#else
    WritePlain(watch);
#endif
}
void FeedIo::Advance(Watch& watch, std::size_t bytes) {
    const auto& slot = watch.connection->session.slot_watch;
    auto* const observer = watch.observe_writes ? hook_.load(std::memory_order_acquire) : nullptr;
    Clock::time_point sent_at{};
    if (slot) slot->Count(SlotDeliveryMetrics::kWrittenBytes, bytes);
    std::size_t released = 0U;
    std::optional<std::uint64_t> sent;
    watch.bytes -= bytes;
    while (bytes != 0U) {
        const auto take = std::min(bytes, watch.output.front().bytes->size() - watch.offset);
        if (watch.output.front().charged && slot) released += take;
        watch.offset += take;
        bytes -= take;
        if (watch.offset == watch.output.front().bytes->size()) {
            if (const auto revision = watch.output.front().revision) {
                if (slot) {
                    if (slot->options_.ack_timeout_ms) slot->Sent(*revision);
                    else if (!sent || *sent < *revision) sent = revision;
                } else if (observer) {
                    if (sent_at == Clock::time_point{}) sent_at = Clock::now();
                    observer->ObserveOrdinaryFrame(FeedDeliveryTestHook::OrdinaryFrameStage::kSent, *revision, sent_at);
                }
            }
            if (watch.output.front().excess) --watch.excess_frames;
            watch.output.pop_front();
            watch.offset = 0U;
        }
    }
    if (watch.write_progress) {
        if (watch.excess_frames != 0U || (watch.IsMember() && !watch.output.empty()))
            watch.write_progress = std::chrono::steady_clock::now();
        else watch.write_progress.reset();
    }
    // The worker must see the receipt's send time as well as the released bytes.
    if (released != 0U || sent) slot->AdvanceOutput(released, sent);
    if (released != 0U) watch.slot_work = SlotWatch::WorkSignal::kCredit;
    if (watch.offset != 0U)
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterPartialFeedWrite, watch.offset);
}
void FeedIo::WritePlain(Watch& watch, WireBatch direct) {
    const auto offered = direct.empty() ? watch.output.size() : direct.size();
    if (offered == 0U) return;
#ifdef _WIN32
    std::array<WSABUF, SlotWatch::kDeliveryBatch> buffers;
#else
    std::array<iovec, SlotWatch::kReadyBatch> buffers;
#endif
    const auto& slot = watch.connection->session.slot_watch;
    const auto frame_limit = plain_batch_;
    auto* hook = hook_.load(std::memory_order_acquire);
    auto limit = slot ? SlotWatch::kDeliveryBatchBytes : static_cast<std::size_t>(INT_MAX);
    if (slot && hook) limit = std::clamp(hook->PlainSlotWriteLimit(limit), std::size_t{1U}, limit);
    std::size_t count = 0U, total = 0U;
    while (count < offered && count < frame_limit && total < limit) {
        const auto& bytes = direct.empty() ? watch.output[count].bytes : direct[count].bytes;
        const auto offset = count == 0U ? watch.offset : 0U;
        const auto size = std::min(bytes->size() - offset, limit - total);
#ifdef _WIN32
        buffers[count] = {static_cast<ULONG>(size), const_cast<char*>(bytes->data() + offset)};
#else
        buffers[count] = {const_cast<char*>(bytes->data() + offset), size};
#endif
        total += size;
        ++count;
    }
    // Send shared frames directly, up to the socket turn's frame and byte limits.
    // A partial scatter write advances across complete frames and pins only
    // the actually started front frame for subsequent resync.
    if (hook) hook->Run(FeedDeliveryTestHook::Point::kBeforePlainFeedWrite, count);
    if (slot) {
        slot->Count(SlotDeliveryMetrics::kWrites);
        slot->Count(SlotDeliveryMetrics::kOfferedFrames, count);
    }
    for (;;) {
#ifdef _WIN32
        DWORD written = 0U;
        const auto status = WSASend(watch.connection->socket, buffers.data(), static_cast<DWORD>(count),
                                   &written, 0U, nullptr, nullptr);
        const auto result = status == 0 ? static_cast<int>(written) : -1;
#else
        const auto result = writev(watch.connection->socket, buffers.data(), static_cast<int>(count));
#endif
        if (result < 0 && IsSocketInterruptedError(CurrentSocketErrorCode())) continue;
        if (result < 0 && WouldBlock(CurrentSocketErrorCode())) {
            if (slot) slot->Count(SlotDeliveryMetrics::kWriteBlocked);
            if (!direct.empty()) AdvanceOrdinary(watch, direct, 0U);
            watch.write_wait = POLLOUT;
            watch.write_blocked = true;
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterBlockedFeedWrite, 0U);
            return;
        }
        if (result <= 0) { watch.dead = true; return; }
        if (direct.empty()) Advance(watch, static_cast<std::size_t>(result));
        else AdvanceOrdinary(watch, direct, static_cast<std::size_t>(result));
        watch.write_wait = POLLOUT;
        return;
    }
}
bool FeedIo::Serve(Watch& watch, std::uint64_t token, short ready) {
    auto& connection = *watch.connection;
    const auto& slot = connection.session.slot_watch;
    const bool hangup = (ready & POLLHUP) != 0;
    if ((ready & (POLLERR | POLLNVAL)) || (hangup && connection.tls)) watch.dead = true;
    if (connection.record->killed.load()) {
        if (slot) {
            slot->Cancel();
            if (slot->Finished()) watch.dead = true;
        } else watch.dead = true;
    }
    const auto can_read = [&] {
        return !watch.unwatch && !watch.close && !watch.read_paused && !watch.area_reply &&
            (!connection.tls || watch.write_size == 0) &&
            (!slot || (!slot->TakingOver() && !slot->Rebalancing()));
    };
    if (!watch.dead) {
        // Winsock can report a plain read-side shutdown with unread controls.
        // Let recv observe EOF after those controls. A TLS write WANT_* must
        // finish before another TLS operation.
        if (!connection.record->killed.load() && can_read() && (watch.read_again || (ready & watch.read_wait) || hangup)) {
            watch.read_again = false;
            Read(watch);
        }
        const auto feed_error = [&](const std::exception& error) {
            LogMessage(LogLevel::kError, LogComponent::kServer, "watch feed terminated", {{"error", error.what()}});
            watch.close = true;
            Queue(watch, std::make_shared<const std::string>(Protocol::Error("INTERNAL", error.what(),
                {{"reason", "watch_feed_failed"}})));
        };
        watch.pull_again = false;
        WireBatch direct;
        try {
            Pull(watch, watch.share, &direct);
        } catch (const std::logic_error& error) { feed_error(error); }
          catch (const std::runtime_error& error) { feed_error(error); }
        // After Pull and before Write: a frame pulled after a rights change is never written.
        if (!watch.dead) (void)Permitted(watch);
        // Release the slot before a terminal reply or EOF can prompt a reconnect.
        const bool close_wait = (watch.close || watch.dead) && !ReadyToEnd(watch);
        const bool rebalance = slot && slot->Rebalancing();
        const bool handoff_wait = slot && ((slot->TakingOver() && !slot->Finished()) ||
            (rebalance && !watch.return_ready && !watch.close));
        const bool send_rebalance = rebalance && watch.return_ready;
        const auto write_deadline = WriteDeadline(watch);
        // Give deadline-covered output its last nonblocking attempt before expiring it,
        // even if the socket became writable just after the wait returned.
        if (!direct.empty() && !watch.dead && !watch.close) {
            WritePlain(watch, direct);
        } else if (!watch.dead && !close_wait && !handoff_wait && !watch.output.empty() &&
            (!connection.tls || watch.read_wait != POLLOUT) &&
            (!watch.write_blocked || (ready & watch.write_wait) || watch.close_immediate || send_rebalance ||
             (write_deadline && Clock::now() >= *write_deadline))) {
            Write(watch);
        }
        if (watch.dead || watch.close) for (auto& frame : direct) frame.bytes.reset();
        // One worker wake covers ACKs, producer queue space and returned
        // byte credit. A blocked send still reports the space freed by Pull.
        if (slot)
            if (const auto signal = std::exchange(watch.slot_work, std::nullopt)) WakeSlotWork(*slot, *signal);
        // A hangup with neither readable input nor a writable output path
        // cannot make progress. Avoid polling it repeatedly on blocked output.
        if (hangup && watch.write_blocked && !(ready & watch.write_wait) && !can_read()) watch.dead = true;
        // A stalled rebalance control cannot hold the next member's assignment.
        if (send_rebalance && !watch.output.empty()) watch.dead = true;
        if (watch.close_immediate && !close_wait) watch.dead = true;
        if (watch.write_progress) (void)ExpireStalledWrite(watch, Clock::now());
        if (watch.read_paused && watch.bytes <= std::max<std::size_t>(watch.share, 128U) - 128U) {
            watch.read_paused = false;
            watch.read_again = true;
        }
#ifdef CHUNKDB_WITH_OPENSSL
        if (can_read() && watch.read_wait == POLLIN && connection.tls && SSL_pending(connection.tls) > 0)
            watch.read_again = true;
#endif
    }
    if (!watch.dead && !((watch.close || (watch.unwatch && watch.return_ready)) && watch.output.empty()))
        return true;

    if (!watch.dead && !watch.close && watch.unwatch && watch.return_ready && server_.running_.load()) {
        // The idle thread may use or close this socket as soon as it is returned.
        if (!RemoveInterest(watch, token)) return CloseWatch(watch, token);
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kBeforeReturnClient, connection.session.connection_id);
        server_.ReturnClient(std::move(watch.connection));
        return false;
    }
    return CloseWatch(watch, token);
}

bool FeedIo::RemoveInterest(Watch& watch, std::uint64_t token) {
    const auto fail = [&](const std::exception& error) {
        watch.dead = true;
        try { LogMessage(LogLevel::kWarn, LogComponent::kServer, "cannot remove watch socket interest", {{"error", error.what()}}); }
        catch (const std::bad_alloc&) { /* Continue closing the watch. */ }
    };
    try { poller_.Remove(token); return true; }
    catch (const std::bad_alloc& error) { fail(error); }
    catch (const std::runtime_error& error) { fail(error); }
    return false;
}

bool FeedIo::CloseWatch(Watch& watch, std::uint64_t token) {
    const auto slot = watch.connection->session.slot_watch;
    const bool ack_timeout_closed = slot && slot->AckTimedOut();
    if (!ReadyToEnd(watch)) {
        // Wait for the worker to release the claim before closing the socket.
        watch.dead = true;
        return true;
    }
    // The socket closes before its unwritten charges are released.
    server_.CloseClient(*watch.connection);
    poller_.Forget(token);
    ReleaseOutput(watch, slot);
    watch.connection.reset();
    if (ack_timeout_closed)
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterAckTimeoutClose, 0U);
    return false;
}

short FeedIo::Interest(const Watch& watch) const {
    if (watch.closing || watch.dead) return 0;
    const auto& connection = *watch.connection;
    const auto& slot = connection.session.slot_watch;
    if (slot && (slot->TakingOver() || slot->Rebalancing())) return 0;
    if (connection.tls && watch.write_size != 0) return watch.write_wait;
    short events = (watch.unwatch || watch.close || watch.read_paused || watch.area_reply ||
        connection.record->killed.load()) ? 0 : watch.read_wait;
    if (!watch.output.empty()) events |= watch.write_wait;
    return events;
}

ConnectionDeadlines::TimePoint FeedIo::Deadline(const Watch& watch) const {
    auto due = Clock::time_point::max();
    if (watch.closing || watch.dead) return due;
    // While a merge or replacement waits behind queued output, its next
    // chance to advance is socket progress, not the ordinary progress timer.
    if (watch.connection->session.watch && !watch.unwatch && !watch.close && !watch.area_reply && watch.merge.empty())
        due = watch.next_progress;
    if (const auto deadline = WriteDeadline(watch)) due = std::min(due, *deadline);
    return due;
}

void FeedIo::Run() {
    struct Owned {
        explicit Owned(std::uint64_t token) : deadline(token) {}
        Watch watch;
        ConnectionDeadlines::Entry deadline;
        short ready = 0;
        short interest = 0;
    };
    // Stable addresses for heap entries and ownership tokens which are never
    // reused when a socket returns to IdleIo or a descriptor is recycled.
    std::map<std::uint64_t, Owned> watches;
    std::unordered_map<Table*, std::size_t> counts;
    ConnectionDeadlines deadlines;
    std::uint64_t next_token = 0U;
    bool shares_dirty = false;
    std::vector<std::uint64_t> serve, again;
    std::vector<ReadinessPoller::Ready> ready;
    const auto fail = [&](const std::exception& error) {
        LogMessage(LogLevel::kError, LogComponent::kServer, "feed I/O terminated", {{"error", error.what()}});
        server_.Stop();
    };
    const auto update_share = [&](Watch& watch) {
        const auto& session = watch.connection->session;
        // An ordinary UNWATCH keeps its last budget until its output drains.
        watch.buffer_bytes = session.slot_watch ? session.slot_watch->budget()
            : watch.unwatch ? watch.buffer_bytes
            : session.catalog_watch ? session.catalog_watch->buffer_bytes() : session.watch->buffer_bytes();
        const auto share = std::max<std::size_t>(1U, watch.buffer_bytes / counts.at(session.table.get()));
        if (watch.share == share) return;
        watch.share = share;
        if (watch.read_paused && watch.bytes <= std::max<std::size_t>(share, 128U) - 128U) {
            watch.read_paused = false;
            watch.read_again = true;
        }
        if (const auto& slot = session.slot_watch) {
            slot->SetQuota(share > 128U ? share - 128U : share);
            WakeSlotWork(*slot, SlotWatch::WorkSignal::kLocal);
        }
    };
    const auto step = [&](auto found) {
        const auto token = found->first;
        auto& owned = found->second;
        auto& watch = owned.watch;
        const auto count = counts.find(watch.connection->session.table.get());
        const auto erase = [&] {
            deadlines.Remove(owned.deadline);
            if (--count->second == 0U) counts.erase(count);
            else shares_dirty = true;
            return watches.erase(found);
        };
        if (!Serve(watch, token, std::exchange(owned.ready, 0))) return erase();
        const auto interest = Interest(watch);
        if (interest != owned.interest) {
            bool registered = false;
            const auto fail_registration = [&](const std::exception& error) {
                try { LogMessage(LogLevel::kWarn, LogComponent::kServer, "cannot register watch socket interest", {{"error", error.what()}}); }
                catch (const std::bad_alloc&) { /* Continue closing the watch. */ }
            };
            try {
                if (auto* hook = hook_.load(std::memory_order_acquire); hook && hook->FailFeedRegistration())
                    throw std::runtime_error("injected feed registration failure");
                poller_.Set(token, watch.connection->socket, interest);
                registered = true;
            } catch (const std::bad_alloc& error) { fail_registration(error); }
              catch (const std::logic_error& error) { fail_registration(error); }
              catch (const std::runtime_error& error) { fail_registration(error); }
            if (!registered) {
                deadlines.Remove(owned.deadline);
                if (!CloseWatch(watch, token)) return erase();
                // A partial registration can still report events while the worker cleans up.
                if (RemoveInterest(watch, token)) owned.interest = 0;
                return std::next(found);
            }
            owned.interest = interest;
        }
        deadlines.Set(owned.deadline, Deadline(watch));
        if (!watch.dead && !watch.closing) {
            const bool read_buffered = watch.read_again && !watch.unwatch && !watch.close && !watch.area_reply &&
                !watch.read_paused && watch.write_size == 0 && interest != 0 &&
                !watch.connection->record->killed.load();
            const bool pull_buffered = watch.output.empty() && (watch.area_reply || watch.held || !watch.merge.empty());
            const bool pull_again = watch.pull_again && (!watch.connection->session.catalog_watch ||
                watch.output.empty() || watch.bytes < watch.share);
            if (read_buffered || pull_buffered || pull_again) again.push_back(token);
        }
        return std::next(found);
    };
    try {
        while (server_.running_.load()) {
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeIoDrain, 0U);
            const bool woke = poller_.DrainWake();
            const bool published = woke && io_scan_.exchange(false, std::memory_order_acq_rel);
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeIoScan, 0U);
            if (published) {
                std::lock_guard lock(mutex_);
                for (auto& connection : incoming_) {
                    const auto token = ++next_token;
                    auto& watch = watches.try_emplace(token, token).first->second.watch;
                    watch.connection = std::move(connection);
                    ++counts[watch.connection->session.table.get()];
                    watch.next_progress = Clock::now() + std::chrono::milliseconds(server_.config_.feed_progress_ms);
                    shares_dirty = true;
                }
                incoming_.clear();
            }
            const bool shares_changed = std::exchange(shares_dirty, false);
            if (shares_changed || published) {
                for (auto& entry : watches) {
                    auto& watch = entry.second.watch;
                    if (const auto& slot = watch.connection->session.slot_watch)
                        (void)slot->io_pending_.exchange(false, std::memory_order_acq_rel);
                    update_share(watch);
                }
                // A newly activated slot may deliver immediately, with the current share.
                if (shares_changed)
                    for (const auto& entry : watches)
                        if (const auto& slot = entry.second.watch.connection->session.slot_watch)
                            if (slot->Activate()) WakeSlotWork(*slot, SlotWatch::WorkSignal::kLocal);
                for (auto it = watches.begin(); it != watches.end();) it = step(it);
            } else {
                if (woke) {
                    for (const auto& [token, owned] : watches)
                        if (const auto& slot = owned.watch.connection->session.slot_watch;
                            slot && slot->io_pending_.exchange(false, std::memory_order_acq_rel))
                            serve.push_back(token);
                }
                if (deadlines.Next()) {
                    const auto now = Clock::now();
                    while (const auto token = deadlines.TakeDue(now)) serve.push_back(*token);
                }
                std::sort(serve.begin(), serve.end());
                serve.erase(std::unique(serve.begin(), serve.end()), serve.end());
                for (const auto token : serve) {
                    const auto found = watches.find(token);
                    update_share(found->second.watch);
                    (void)step(found);
                }
            }
            serve.clear();
            serve.swap(again);
            int timeout = -1;
            if (!serve.empty() || shares_dirty) timeout = 0;
            else if (const auto deadline = deadlines.Next()) {
                const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(*deadline - Clock::now()).count();
                timeout = static_cast<int>(std::clamp<std::int64_t>(remaining, 0, INT_MAX));
            }
            // Stop may have raced with DrainWake and had its coalesced wake consumed.
            if (!server_.running_.load()) break;
            if (auto* hook = hook_.load(std::memory_order_acquire)) {
                const auto polled = std::count_if(watches.begin(), watches.end(), [](const auto& entry) {
                    return entry.second.interest != 0;
                });
                hook->Run(FeedDeliveryTestHook::Point::kBeforeIoPoll, static_cast<std::size_t>(polled));
            }
            (void)poller_.Wait(timeout, ready);
            for (const auto& reported : ready) {
                const auto found = watches.find(reported.token);
                if (found == watches.end()) continue;
                // kqueue can report input and output separately for one token.
                found->second.ready |= reported.events;
                serve.push_back(reported.token);
            }
        }
    } catch (const std::bad_alloc& error) { fail(error); }
      catch (const std::logic_error& error) { fail(error); }
      catch (const std::runtime_error& error) { fail(error); }
    for (const auto& entry : watches) if (entry.second.watch.connection) server_.CloseClient(*entry.second.watch.connection);
    std::lock_guard lock(mutex_);
    for (const auto& connection : incoming_) if (connection) server_.CloseClient(*connection);
    incoming_.clear();
}
bool ChunkServer::HandOff(const std::shared_ptr<ServerConnection>& connection) {
    if (!running_.load()) return false;
    std::string error;
    if (!SetSocketNonBlocking(connection->socket, true, &error)) {
        LogMessage(LogLevel::kWarn, LogComponent::kServer, "WATCH hand-off failed", {{"error", error}});
        return false;
    }
    try {
        if (FeedIoHandle()->Add(connection)) return true;
    }
    catch (const std::bad_alloc& error) {
        LogMessage(LogLevel::kError, LogComponent::kServer, "WATCH hand-off failed", {{"error", error.what()}});
    }
    return false;
}
void ChunkServer::ReturnClient(std::shared_ptr<ServerConnection> connection) {
    if (connection->session.slot_watch && !connection->session.slot_watch->ReleaseConnectionForReturn()) {
        CloseClient(*connection);
        return;
    }
    if (connection->session.slot_watch) connection->session.slot_watch->Cancel();
    connection->session.slot_watch.reset();
    connection->session.watch.reset();
    connection->session.catalog_watch.reset();
    connection->session.watch_right.reset();
    connection->watch_slot = false;
    watch_count_.fetch_sub(1);
    connection->phase = ServerConnection::Phase::kInput;
    // UNWATCH was answered just now: the connection is idle from here, not
    // from the WATCH reply, whose idle deadline a long watch has passed.
    connection->idle_deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(config_.idle_connection_timeout_ms);
    { std::lock_guard lock(connection->record->mutex); connection->record->state = "idle"; }
    connection->read_ready = true;
    if (ParkClient(connection)) return;
    CloseClient(*connection);
}
void ChunkServer::CloseClient(ServerConnection& connection) {
    if (connection.socket == kInvalidSocket) return;
    std::shared_ptr<StatementControl> statement;
    {
        std::lock_guard lock(connection.record->mutex);
        statement = connection.record->statement;
        connection.record->state = "closing";
    }
    if (statement) (void)statement->Complete();
    if (connection.handshake_slot) {
        ReleaseHandshake(connection.handshake_source);
        connection.handshake_slot = false;
    }
    const auto slot = connection.session.slot_watch;
    if (connection.watch_slot) { watch_count_.fetch_sub(1); connection.watch_slot = false; }
    connection.session.watch.reset();
    connection.session.catalog_watch.reset();
    if (connection.session.slot_watch) connection.session.slot_watch->Cancel();
    connection.session.slot_watch.reset();
    connection.session.transaction.reset();
    connection.session.user_ticket.reset();
    connection.session.pending_login.reset();
    connection.session.user_rights.reset();
    connection.session.table.reset();
    {
        std::lock_guard lock(connections_mutex_);
        connections_.erase(connection.session.connection_id);
    }
    connection.read_ticket.reset();
    connection.read_waiting = false;
    connection.read_credit.reset();
    connection.parameters.clear();
    connection.frames.reset();
    connection.reply_continuation.reset();
    connection.response_prefix.reset();
    std::string{}.swap(connection.response);
    std::string{}.swap(connection.request_line);
    std::string{}.swap(connection.pending.bytes);
    connection.pending.cursor = 0U;
    connection.payload = {};
    connection.payload_credit.reset();
    connection.line_credit.reset();
    connection.started_statement.reset();
    connection.reply_credit.reset();
#ifdef CHUNKDB_WITH_OPENSSL
    if (connection.tls) { SSL_free(connection.tls); connection.tls = nullptr; }
#endif
    { std::lock_guard lock(active_clients_mutex_);
      const auto it = std::find(active_clients_.begin(), active_clients_.end(), connection.socket);
      if (it != active_clients_.end()) active_clients_.erase(it); }
    CloseSocket(connection.socket);
    connection.socket = kInvalidSocket;
    if (slot) {
        slot->SocketClosed();
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterSlotSocketClose, 0U);
        if (slot->TakingOver())
            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterTakeoverClose, 0U);
    }
    engine_->metrics()->DecActiveConnections();
}
}
