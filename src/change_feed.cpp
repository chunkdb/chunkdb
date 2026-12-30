#include "change_feed.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <type_traits>
#include <utility>

#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunk_store_internal.hpp"
#include "commit_txn.hpp"
#include "populated_index_format.hpp"
#include "wal_replay.hpp"
#include "feed_protocol.hpp"
#include "typed_chunk_form.hpp"

namespace chunkdb {

// Wire readers use only the immutable header and protocol_frame. A typed
// reader (including a projection) expands the packed rows once, outside the
// ring lock, before the entry can escape to a caller. Charge room for both
// representations up front so even a late AFTER reader needs no extra credit.
struct LiveFeedEntry : FeedEntry {
    struct Rows : PackedFeedRows {
        std::once_flag expanded;
        std::size_t expanded_bytes = 0U;
    };
    std::unique_ptr<Rows> packed;

    // All value bytes have passed WAL replay. For one non-nullable,
    // byte-aligned fixed column, raw equality also preserves float bits.
    bool Pack(const GeometryConfig& geometry, ChunkCoord chunk, ColumnType type,
              const ChunkState& before, const ChunkState& after, std::size_t first, std::size_t end,
              std::size_t available) {
        packed = std::make_unique<Rows>();
        packed->geometry = geometry;
        packed->chunk = chunk;
        packed->type = type;
        const auto size = type.size / 8U;
        const auto row_bytes = sizeof(ColumnValue) + (type.kind == ColumnKind::kBits ? type.size + sizeof(std::string) : 0U);
        for (std::size_t b = first; b < end; ++b) {
            const auto mask = 1U << (b % 8U);
            const bool was = (before.presence_bitmap[b / 8U] & mask) != 0U;
            const bool now = (after.presence_bitmap[b / 8U] & mask) != 0U;
            const auto* old_value = before.payload.data() + b * size;
            const auto* new_value = after.payload.data() + b * size;
            if (was == now && (!was || std::memcmp(old_value, new_value, size) == 0)) continue;
            const auto bytes = sizeof(FeedBlockChange) + (was ? row_bytes : 0U) + (now ? row_bytes : 0U);
            if (bytes > available - packed->expanded_bytes) return false;
            packed->expanded_bytes += bytes;
            auto& block = end - first == 1U ? packed->point : packed->blocks.emplace_back();
            block.index = b;
            if (was) std::copy_n(old_value, size, block.before.emplace().data());
            if (now) std::copy_n(new_value, size, block.after.emplace().data());
        }
        return true;
    }

    void Expand() {
        if (!packed) return;
        std::call_once(packed->expanded, [&] {
            Column column;
            column.type = packed->type;
            std::vector<FeedBlockChange> result;
            const auto changes = packed->Changes();
            result.reserve(changes.size());
            const auto decode = [&](const PackedFeedRows::Value& value, auto& row) {
                if (value) row.emplace().push_back(DecodeColumnValue(column, value->data()));
            };
            std::size_t bytes = result.capacity() * sizeof(FeedBlockChange);
            for (const auto& source : changes) {
                auto& block = result.emplace_back(FeedBlockAt(packed->geometry, packed->chunk, source.index));
                decode(source.before, block.before);
                decode(source.after, block.after);
                bytes += FeedRowRetainedBytes(block.before) + FeedRowRetainedBytes(block.after);
            }
            if (bytes > packed->expanded_bytes) throw std::logic_error("expanded feed rows exceed reserved bytes");
            blocks = std::move(result);
            decltype(packed->blocks){}.swap(packed->blocks);
        });
    }
};

namespace {
std::atomic<std::uint64_t> g_feed_id{0};
thread_local std::string_view g_write_user;
thread_local const WriteMetadata* g_write_metadata = nullptr;

template <typename Change>
std::size_t BlockValuesBytes(const Change& block) {
    const auto before = FeedRowRetainedBytes(block.before), after = FeedRowRetainedBytes(block.after);
    if (after > std::numeric_limits<std::size_t>::max() - before) throw std::length_error("feed row memory size overflows");
    return before + after;
}
std::size_t EntryBytes(const LiveFeedEntry& entry) {
    auto bytes = FeedEntryRetainedBytes(entry);
    const auto charge = [&](std::size_t extra) {
        if (extra > std::numeric_limits<std::size_t>::max() - bytes)
            throw std::length_error("feed entry memory size overflows");
        bytes += extra;
    };
    charge(sizeof(LiveFeedEntry) - sizeof(FeedEntry));
    if (entry.packed) {
        charge(sizeof(LiveFeedEntry::Rows));
        charge(entry.packed->blocks.capacity() * sizeof(PackedFeedRows::Block));
        charge(entry.packed->expanded_bytes);
    }
    return bytes;
}

std::shared_ptr<LiveFeedEntry> ReplicationEntry(const FeedEntry& source, FeedEntry::Kind kind, std::string frame) {
    auto entry = std::make_shared<LiveFeedEntry>();
    entry->kind = kind;
    entry->position = source.position;
    entry->dims = source.dims;
    entry->schema_version = source.schema_version;
    entry->commit_time_ms = source.commit_time_ms;
    entry->protocol_frame = std::make_shared<const std::string>(std::move(frame));
    return entry;
}

bool SameValues(const std::optional<std::vector<ColumnValue>>& a,
                const std::optional<std::vector<ColumnValue>>& b) {
    if (a.has_value() != b.has_value()) return false;
    if (!a) return true;
    return SameFeedValues(*a, *b);
}
}  // namespace

ScopedWriteUser::ScopedWriteUser(std::string_view user) noexcept : previous_(g_write_user) { g_write_user = user; }
ScopedWriteUser::~ScopedWriteUser() { g_write_user = previous_; }
std::string_view CurrentWriteUser() noexcept { return g_write_user; }
ScopedWriteMetadata::ScopedWriteMetadata(WriteMetadata metadata) noexcept
    : metadata_(metadata), previous_(g_write_metadata) {
    g_write_metadata = metadata_.message || metadata_.tag ? &metadata_ : nullptr;
}
ScopedWriteMetadata::~ScopedWriteMetadata() { g_write_metadata = previous_; }
const WriteMetadata* CurrentWriteMetadata() noexcept { return g_write_metadata; }
ScopedWriteMessage::ScopedWriteMessage(const FeedMessage* message) noexcept
    : scope_(WriteMetadata{.message = message, .tag = g_write_metadata ? g_write_metadata->tag : nullptr}) {}
ScopedWriteMessage::~ScopedWriteMessage() = default;
bool IsValidFeedChannel(std::string_view channel) noexcept {
    if (channel.empty() || channel.size() > kMaxFeedChannelBytes) return false;
    for (std::size_t i = 0; i < channel.size(); ++i) {
        const char c = channel[i];
        if (c == '_' || (c >= 'a' && c <= 'z')) continue;
        if (i > 0U && ((c >= '0' && c <= '9') || c == '.')) continue;
        return false;
    }
    return true;
}

ChangeFeed::Producer::~Producer() {
    while (allocated != nullptr) {
        auto* next_allocated = allocated->allocated_next;
        delete allocated;
        allocated = next_allocated;
    }
}
ChangeFeed::RawWrite* ChangeFeed::Producer::Take(ChangeFeed& feed) {
    // No waiting: a sender reclaiming capacity means the buffer is full.
    // Only this thread pops normally; the sender can pop under this handshake.
    if (reclaiming.exchange(true, std::memory_order_acq_rel)) return nullptr;
    struct ReclaimOwnership {
        std::atomic<bool>& flag;
        ~ReclaimOwnership() { flag.store(false, std::memory_order_release); }
    } ownership{reclaiming};
    auto* write = recycled.load(std::memory_order_acquire);
    while (write != nullptr && !recycled.compare_exchange_weak(write, write->next, std::memory_order_acq_rel)) {}
    if (write == nullptr) {
        if (!feed.ReserveCapture(sizeof(RawWrite))) return nullptr;
        try {
            write = new RawWrite;
        } catch (const std::bad_alloc&) {
            feed.Release(sizeof(RawWrite));
            throw;
        }
        write->allocated_next = allocated;
        allocated = write;
    }
    write->next = nullptr;
    write->used = 0;
    return write;
}
void ChangeFeed::Producer::Recycle(RawWrite* write) noexcept {
    write->next = recycled.load(std::memory_order_relaxed);
    while (!recycled.compare_exchange_weak(write->next, write, std::memory_order_release, std::memory_order_relaxed)) {}
}
void ChangeFeed::DiscardBuffers(RawWrite& write) noexcept {
    std::vector<RawFrame>().swap(write.frames);
    std::vector<std::uint8_t>().swap(write.user);
    Release(write.bytes);
    write.bytes = 0U;
    write.used = 0U;
}
void ChangeFeed::Recycle(Producer& producer, RawWrite* write) noexcept {
    producer.Recycle(write);
}
bool ChangeFeed::ReclaimSpare(std::size_t needed) noexcept {
    bool freed = false;
    for (auto* producer = producers_->head_.load(std::memory_order_seq_cst); producer != nullptr; producer = producer->next) {
        if (producer->reclaiming.exchange(true, std::memory_order_acq_rel)) continue;
        auto* cached = producer->recycled.exchange(nullptr, std::memory_order_acquire);
        while (cached != nullptr) {
            auto* next = cached->next;
            const auto used = bytes_.load(std::memory_order_relaxed);
            if (needed > budget_ || used > budget_ - needed || (total_ && total_->WouldExceed(needed))) {
                // Take and this reclamation own the same non-waiting flag.
                // Only they edit the allocation list; this node is detached
                // from the idle stack and cannot be acquired by its writer.
                auto** link = &producer->allocated;
                while (*link != cached) link = &(*link)->allocated_next;
                *link = cached->allocated_next;
                DiscardBuffers(*cached);
                Release(sizeof(RawWrite));
                delete cached;
                freed = true;
            } else producer->Recycle(cached);
            cached = next;
        }
        producer->reclaiming.store(false, std::memory_order_release);
    }
    return freed;
}
void ChangeFeed::Producer::Publish(RawWrite* write) noexcept {
    write->next = incoming.load(std::memory_order_relaxed);
    while (!incoming.compare_exchange_weak(write->next, write, std::memory_order_release, std::memory_order_relaxed)) {}
}
void ChangeFeed::Producer::Collect() noexcept {
    auto* newest = incoming.exchange(nullptr, std::memory_order_acquire);
    RawWrite* oldest = nullptr;
    // Detaching the writer's stack and reversing it preserves its revision order.
    while (newest != nullptr) {
        auto* next = newest->next;
        newest->next = oldest;
        oldest = newest;
        newest = next;
    }
    if (tail != nullptr) tail->next = oldest;
    else pending = oldest;
    while (oldest != nullptr) {
        tail = oldest;
        oldest = oldest->next;
    }
}

ChangeFeed::ChangeFeed(StoreId epoch, std::size_t budget, std::shared_ptr<ServerByteBudget> total)
    : epoch_(epoch), budget_(budget), total_(std::move(total)) {
    if (budget == 0U) throw std::invalid_argument("feed buffer bytes must be positive");
}
ChangeFeed::~ChangeFeed() {
    Pause();
    ClearProducerBuffers();
    // What the ring still holds leaves the shared total with the feed.
    if (total_) total_->Release(bytes_.exchange(0U, std::memory_order_relaxed));
}
FeedProducerRegistry::FeedProducerRegistry() : id_(g_feed_id.fetch_add(1) + 1U) {}
FeedProducerRegistry::~FeedProducerRegistry() {
    auto* producer = head_.load();
    while (producer != nullptr) {
        auto* next = producer->next;
        delete producer;
        producer = next;
    }
}
ChangeFeed::Producer& FeedProducerRegistry::ThreadProducer() {
    struct Local { std::uint64_t id; ChangeFeed::Producer* producer; std::weak_ptr<FeedProducerRegistry> owner; };
    thread_local std::vector<Local> locals;
    for (const auto& local : locals) if (local.id == id_) return *local.producer;
    std::erase_if(locals, [](const Local& local) { return local.owner.expired(); });
    auto producer = std::make_unique<ChangeFeed::Producer>();
    producer->hook = hook_.load(std::memory_order_acquire);
    locals.push_back({id_, producer.get(), weak_from_this()});
    producer->next = head_.load(std::memory_order_seq_cst);
    while (!head_.compare_exchange_weak(producer->next, producer.get(), std::memory_order_seq_cst)) {}
    return *producer.release();
}
bool FeedProducerRegistry::Completed(std::atomic<std::uint64_t>& clock, std::uint64_t through) const {
    // Clock before registry/slots pairs with each guard's bound before its
    // version reservation. A missed newly registered writer issues > through.
    const auto sampled = clock.load(std::memory_order_seq_cst);
    if (sampled <= through) return false;
    for (auto* producer = head_.load(std::memory_order_seq_cst); producer != nullptr; producer = producer->next) {
        const auto bound = producer->bound.load(std::memory_order_seq_cst);
        if (bound != 0U && bound <= through) return false;
    }
    return true;
}
bool FeedProducerRegistry::WaitCompleted(std::atomic<std::uint64_t>& clock, std::uint64_t through,
    std::optional<std::chrono::steady_clock::time_point> deadline, std::stop_token stopped,
    const std::function<void()>& on_wait_for_tests) {
    // Counted before the first check: a producer that clears its bound after
    // that check then loads the count and wakes this wait (both SC).
    completion_waiters_.fetch_add(1U, std::memory_order_seq_cst);
    struct Leave {
        std::atomic<std::uint32_t>& waiters;
        ~Leave() { waiters.fetch_sub(1U, std::memory_order_seq_cst); }
    } leave{completion_waiters_};
    std::unique_lock lock(completion_mutex_);
    bool reported_wait = false;
    const auto completed = [&] {
        if (Completed(clock, through)) return true;
        if (!reported_wait) {
            reported_wait = true;
            if (on_wait_for_tests) on_wait_for_tests();
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedTestHook::Point::kBeforeCompletionWait, through);
        }
        return false;
    };
    if (deadline) return completion_cv_.wait_until(lock, stopped, *deadline, completed);
    return completion_cv_.wait(lock, stopped, completed);
}
void FeedProducerRegistry::NotifyCompletionWaiters() noexcept {
    if (completion_waiters_.load(std::memory_order_seq_cst) == 0U) return;
    // Taking the mutex orders this wake after a waiter's check or into its wait.
    { std::lock_guard lock(completion_mutex_); }
    completion_cv_.notify_all();
}
std::uint64_t FeedProducerRegistry::CompletedFrontier(const std::atomic<std::uint64_t>& clock) const {
    // A producer publishes its bound before reserving a version. Sample
    // clock first, so a producer missed by the registry scan cannot later
    // commit below the result. Inactive and abandoned reservations are gaps.
    auto lower = clock.load(std::memory_order_seq_cst);
    for (auto* producer = head_.load(std::memory_order_seq_cst); producer != nullptr; producer = producer->next) {
        const auto bound = producer->bound.load(std::memory_order_seq_cst);
        if (bound != 0U) lower = std::min(lower, bound);
    }
    return lower - 1U;
}
void ChangeFeed::ClearProducerBuffers() {
    if (!producers_) return;
    // Exclusive table control has drained writers and joined the sender.
    for (auto* producer = producers_->head_.load(); producer != nullptr; producer = producer->next) {
        while (producer->allocated != nullptr) {
            auto* write = producer->allocated;
            producer->allocated = write->allocated_next;
            DiscardBuffers(*write);
            Release(sizeof(RawWrite));
            delete write;
        }
        producer->incoming.store(nullptr);
        producer->recycled.store(nullptr);
        producer->pending = producer->tail = nullptr;
        producer->context = {};
    }
}
bool ChangeFeed::Reserve(std::size_t bytes) noexcept {
    auto used = bytes_.load(std::memory_order_relaxed);
    do {
        if (bytes > budget_ || used > budget_ - bytes) return false;
    } while (!bytes_.compare_exchange_weak(used, used + bytes, std::memory_order_relaxed));
    if (total_ && !total_->TryReserve(bytes)) {
        bytes_.fetch_sub(bytes, std::memory_order_relaxed);
        return false;
    }
    return true;
}
void ChangeFeed::Release(std::size_t bytes) noexcept {
    bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    if (total_) total_->Release(bytes);
}
std::size_t ChangeFeed::EntryBudget() const noexcept {
    const auto limit = budget();
    return total_ ? std::min(limit, total_->limit()) : limit;
}
bool ChangeFeed::ReserveCapture(std::size_t bytes) noexcept {
    if (Reserve(bytes)) return true;
    if (bytes > EntryBudget()) return false;
    // Retained history is evictable, while a refused capture loses its change
    // for every reader. Evict the oldest entries as Append does, so only
    // readers below the new floor resync.
    std::lock_guard lock(mutex_);
    return ReserveWithEviction(bytes);
}
bool ChangeFeed::ReserveWithEviction(std::size_t bytes) noexcept {
    bool reserved = Reserve(bytes);
    bool evicted = false;
    while (!reserved && EvictOldest()) {
        evicted = true;
        reserved = Reserve(bytes);
    }
    if (evicted) { cv_.notify_all(); Notify(); }
    return reserved;
}
bool ChangeFeed::EvictOldest() noexcept {
    auto& ordinary = ordinary_.entries;
    auto& replication = replication_.entries;
    if (ordinary.empty() && replication.empty()) return false;
    auto& history = replication.empty() || (!ordinary.empty() &&
        ordinary.front().entry->position.revision <= replication.front().entry->position.revision) ? ordinary_ : replication_;
    history.floor = std::max(history.floor, history.entries.front().entry->position.revision);
    Release(history.entries.front().bytes);
    history.entries.pop_front();
    return true;
}
void ChangeFeed::Lost(std::uint64_t revision) noexcept {
    auto until = lost_until_.load(std::memory_order_seq_cst);
    while (until < revision && !lost_until_.compare_exchange_weak(until, revision, std::memory_order_seq_cst)) {}
    Wake();
}
void ChangeFeed::Wake() noexcept {
    if (!wake_.exchange(true, std::memory_order_seq_cst)) wake_.notify_one();
}
void ChangeFeed::RunHook(FeedTestHook::Point point, std::uint64_t version) const {
    if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(point, version);
}
std::uint64_t ChangeFeed::Watermark(bool bound_maintenance, FeedTestHook* sender_hook) const {
    if (clock_ == nullptr) return watermark_;
    // Clock MUST precede the registry and every slot load. A new producer
    // missed by this scan cannot take a version below the sampled clock.
    const auto clock = clock_->load(std::memory_order_seq_cst);
    auto lower = clock;
    RunHook(FeedTestHook::Point::kAfterClock, lower);
    for (auto* p = producers_->head_.load(std::memory_order_seq_cst); p != nullptr; p = p->next) {
        const auto bound = p->bound.load(std::memory_order_seq_cst);
        if (bound != 0U) lower = std::min(lower, bound);
    }
    if (sender_hook) sender_hook->ObserveProducerCut(clock - 1U, lower - 1U);
    if (bound_maintenance) {
        const auto bound = maintenance_bound_.load(std::memory_order_seq_cst);
        if (bound != 0U) lower = std::min(lower, bound);
    }
    return lower - 1U;
}
std::uint64_t ChangeFeed::CompletedWatermark() const {
    std::lock_guard lock(mutex_);
    if (error_) std::rethrow_exception(error_);
    return Watermark(false);
}
void ChangeFeed::Fail(std::exception_ptr error) {
    Pause();
    std::lock_guard lock(mutex_);
    error_ = std::move(error);
    closed_ = true;
    cv_.notify_all();
    Notify();
}
void ChangeFeed::Resume(ChunkStore& store, bool ordinary) {
    try {
        ResumeImpl(store, ordinary);
    } catch (const std::bad_alloc&) {
        Fail(std::current_exception());
    } catch (const std::logic_error&) {
        Fail(std::current_exception());
    } catch (const std::runtime_error&) {
        Fail(std::current_exception());
    }
}
void ChangeFeed::RethrowError() const {
    std::lock_guard lock(mutex_);
    if (error_) std::rethrow_exception(error_);
}
bool ChangeFeed::HasError() const {
    std::lock_guard lock(mutex_);
    return error_ != nullptr;
}

void ChangeFeed::ResumeImpl(ChunkStore& store, bool ordinary) {
    RunHook(FeedTestHook::Point::kBeforeResume, 0U);
    std::lock_guard lock(mutex_);
    if (closed_) return;
    ordinary_capture_ = ordinary;
    if (producers_ != store.write_producers_) {
        ClearProducerBuffers();
        producers_ = store.write_producers_;
    }
    const auto clock = store.version_clock_.load(std::memory_order_seq_cst);
    // Exclusive control stopped writers and drained the old sender. Any
    // checkpoint that ran while paused precedes this reopen's schema step.
    const auto pending = maintenance_bound_.load(std::memory_order_seq_cst);
    const auto through = (pending == 0U ? clock : std::min(clock, pending)) - 1U;
    if (lost_until_.load(std::memory_order_seq_cst) == 0U && DrainMaintenance(through)) {
        cv_.notify_all();
        Notify();
    }
    ceiling_ = store.version_clock_ceiling_.load(std::memory_order_acquire);
    if (!geometry_) {
        // A fresh feed can start below an opening clock jump while the store
        // has issued no revision since that jump.
        ordinary_.floor = store.FeedStartClock(clock) - 1U;
        watermark_ = ordinary_.floor;
        drained_watermark_ = ordinary_.floor;
        lineage_ = store.lineage();
        recovery_ceiling_ = store.feed_recovery_ceiling_;
    } else if (geometry_->layout().schema().version != store.geometry().layout().schema().version) {
        const auto& blocks = store.geometry().layout().schema();
        const auto& chunks = store.geometry().chunk_schema();
        const bool replicate = capturing_replication();
        if (replicate && blocks.version < geometry_->layout().schema().version)
            throw std::logic_error("replication feed schema version went backwards");
        const auto first = replicate ? geometry_->layout().schema().version + 1U : blocks.version;
        if (store.RevisionsFromLog() && !store.managed_ && first != blocks.version)
            throw std::logic_error("a follower's feed cannot cover several schema versions in one reopen");
        for (auto version = first; version <= blocks.version; ++version) {
            const bool current = version == blocks.version;
            const auto historical_blocks = current ? std::optional<TableSchema>{} : SchemaAtVersion(blocks, version);
            const auto historical_chunks = current ? std::optional<TableSchema>{} : SchemaAtVersion(chunks, version);
            const auto& block_schema = historical_blocks ? *historical_blocks : blocks;
            const auto& chunk_schema = historical_chunks ? *historical_chunks : chunks;
            auto schema = std::make_shared<LiveFeedEntry>();
            schema->kind = FeedEntry::Kind::kSchema;
            // Reserve its revision before serving any lease of the reopened store.
            // APPLY gave the one version that it added its revision, and the log of
            // a group gave one to each. The store is at the last of them.
            schema->position = {epoch_, store.RevisionsFromLog() ? clock - 1U - (blocks.version - version)
                : store.NextChunkVersion()};
            schema->schema_version = version;
            schema->columns = block_schema.columns;
            schema->chunk_columns = chunk_schema.columns;
            schema->dims = store.geometry().dims();
            watermark_ = schema->position.revision;
            if (current && ordinary_capture_) {
                schema->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*schema));
                Append(ordinary_, schema, EntryBytes(*schema));
            } else if (!ordinary_capture_) ordinary_.floor = watermark_;
            if (replicate) {
                auto frame = ReplicationEntry(*schema, FeedEntry::Kind::kSchema,
                    EncodeReplicationSchema(*schema, block_schema, chunk_schema));
                const auto bytes = EntryBytes(*frame);
                Append(replication_, std::move(frame), bytes);
            }
        }
        cv_.notify_all();
        Notify();
    }
    geometry_ = store.geometry();
    features_ = store.features();
    clock_ = &store.version_clock_;
    ceiling_clock_ = &store.version_clock_ceiling_;
    stopping_.store(false, std::memory_order_release);
    sender_ = std::thread([this] { Send(); });
    store.feed_.store(this, std::memory_order_seq_cst);
    RunHook(FeedTestHook::Point::kAfterResume, 0U);
}
void ChangeFeed::Pause() {
    if (sender_.joinable()) {
        stopping_.store(true, std::memory_order_release);
        Wake();
        sender_.join();
    }
    std::lock_guard lock(mutex_);
    if (clock_ != nullptr) watermark_ = Watermark();
    if (ceiling_clock_ != nullptr) ceiling_ = ceiling_clock_->load(std::memory_order_acquire);
    clock_ = nullptr;
    ceiling_clock_ = nullptr;
}
void ChangeFeed::ResizeBudget(std::size_t budget) {
    if (budget == 0U) throw std::invalid_argument("feed buffer bytes must be positive");
    FeedProjectionGroup::Released released;
    std::lock_guard lock(mutex_);
    if (clock_ != nullptr || sender_.joinable())
        throw std::logic_error("resizing a feed requires exclusive paused control");
    // Checkpoints may have published after Pause. Include those entries in
    // the cut that is trimmed to the new budget.
    DrainMaintenance(std::numeric_limits<std::uint64_t>::max(), lost_until_.load(std::memory_order_seq_cst) != 0U);
    // Pause drained every producer; their idle capacity need not pin a larger
    // old budget. Keep retained entries that fit and preserve subscriptions.
    ClearProducerBuffers();
    budget_.store(budget, std::memory_order_release);
    while (bytes_.load(std::memory_order_relaxed) > budget && EvictOldest()) {}
    // Projection groups keep their shares of the new budget.
    std::erase_if(groups_, [](const auto& group) { return group.expired(); });
    group_count_.store(groups_.size(), std::memory_order_relaxed);
    for (const auto& weak : groups_) if (auto group = weak.lock()) group->Trim(budget / groups_.size(), ordinary_.floor, released);
    cv_.notify_all();
    Notify();
}
void ChangeFeed::End(FeedEndCause cause) {
    Pause();
    std::lock_guard lock(mutex_);
    closed_ = true;
    if (cause != FeedEndCause::kStopped) end_cause_ = cause;
    ClearRing();
    DrainMaintenance(std::numeric_limits<std::uint64_t>::max(), true);
    // End runs after the exclusive lease drained and the sender joined.
    ClearProducerBuffers();
    producers_.reset();
    const auto left = bytes_.exchange(0U, std::memory_order_relaxed);
    if (total_) total_->Release(left);
    cv_.notify_all();
    Notify();
}
void ChangeFeed::ClearRing() {
    for (auto* history : {&ordinary_, &replication_}) {
        for (const auto& entry : history->entries) Release(entry.bytes);
        history->entries.clear();
    }
}
void ChangeFeed::Append(History& history, std::shared_ptr<LiveFeedEntry> entry, std::size_t bytes, RawWrite* consumed) {
    // Sender/exclusive control only, with mutex_. Writers evict only through ReserveCapture.
    const auto revision = entry->position.revision;
    if (!history.entries.empty() && revision <= history.entries.back().entry->position.revision)
        throw std::logic_error("feed queue revisions are out of order");
    if (bytes > EntryBudget()) { history.floor = std::max(history.floor, revision); return; }
    while (!Reserve(bytes)) {
        if (EvictOldest()) continue;
        if (consumed != nullptr && consumed->bytes != 0U) {
            DiscardBuffers(*consumed);
            continue;
        }
        if (ReclaimSpare(bytes)) continue;
        history.floor = std::max(history.floor, revision);
        return;
    }
    try {
        history.entries.push_back({std::move(entry), bytes});
    } catch (const std::bad_alloc&) {
        Release(bytes);
        history.floor = std::max(history.floor, revision);
    }
}

void ChangeFeed::EnableReplication(ChunkStore& store) {
    if (capturing_replication()) return;
    const bool empty = !store.lineage() && store.geometry().layout().schema().version == 1U &&
        !store.HasWrittenChunkIdentities() && store.RetainedDeletionFloor() == 0U;
    // An uncaptured checkpoint can collect at the last data revision, so a
    // populated primary normally needs a new cut. Followers do not collect
    // locally. A recovering primary already requires a rebuild from the cut,
    // which also works when its clock cannot issue another revision.
    const auto clock = store.version_clock_.load(std::memory_order_seq_cst);
    const auto start = store.RevisionsFromLog() || clock <= store.feed_recovery_ceiling_ ? clock - 1U :
        empty ? store.FeedStartClock(clock) - 1U : store.NextChunkVersion();
    std::lock_guard lock(mutex_);
    replication_started_empty_ = empty;
    replication_start_ = start;
    replication_.floor = std::max(replication_.floor, replication_start_);
    replication_capture_.store(true, std::memory_order_release);
}

void ChangeFeed::RecordCollection(ChunkStore& store, const ChunkIndexRecord& record,
    std::optional<std::uint64_t> replicated) {
    RecordMaintenance(store, &record, 0U, replicated);
}

void ChangeFeed::RecordCompaction(ChunkStore& store, std::uint64_t before, std::optional<std::uint64_t> replicated) {
    RecordMaintenance(store, nullptr, before, replicated);
}

void ChangeFeed::RecordMaintenance(ChunkStore& store, const ChunkIndexRecord* collected, std::uint64_t before,
    std::optional<std::uint64_t> replicated) {
    // Assign a separate cursor so AFTER can distinguish a delivered write
    // from the collection that follows it, even if the table goes idle.
    // Checkpoint publication serializes these reservations. Publish a bound
    // before taking the token, so the sender cannot drain past it while the
    // version clock syncs or the event is still being built.
    {
        std::lock_guard lock(mutex_);
        if (closed_ || error_) return;
        maintenance_bound_.store(store.version_clock_.load(std::memory_order_seq_cst), std::memory_order_seq_cst);
    }
    struct FinishReservation {
        ChangeFeed& feed;
        ~FinishReservation() {
            feed.maintenance_bound_.store(0U, std::memory_order_seq_cst);
            feed.Wake();
        }
    } finish{*this};
    std::uint64_t revision;
    try {
        RunHook(FeedTestHook::Point::kBeforeMaintenanceVersion, 0U);
        if (replicated) {
            // APPLY gives a follower the source event's revision.
            revision = *replicated;
            store.ReserveReplicatedRevision(revision);
            store.version_clock_.store(revision + 1U, std::memory_order_seq_cst);
        } else {
            revision = store.NextChunkVersion();
        }
    } catch (const std::runtime_error&) {
        LoseMaintenance(store);
        return;
    } catch (const std::bad_alloc&) {
        LoseMaintenance(store);
        return;
    }
    try {
        FeedEntry header;
        header.position = {epoch_, revision};
        header.dims = store.geometry().dims();
        const auto entry = collected ? ReplicationEntry(header, FeedEntry::Kind::kCollect,
            EncodeReplicationCollect(header, collected->coord, collected->revision, collected->commit_time_ms))
            : ReplicationEntry(header, FeedEntry::Kind::kCompact, EncodeReplicationCompact(header.position, before));
        const auto bytes = EntryBytes(*entry);
        {
            std::lock_guard lock(mutex_);
            if (closed_ || error_) return;
            if (bytes <= EntryBudget() && ReserveWithEviction(bytes)) {
                try {
                    maintenance_.push_back({entry, bytes});
                    return;
                } catch (const std::bad_alloc&) {
                    Release(bytes);
                    throw;
                }
            }
        }
    } catch (const std::bad_alloc&) {
        // The index decision still needs a replication resync.
    }
    LoseMaintenance(store);
}

void ChangeFeed::LoseMaintenance(ChunkStore& store) {
    std::lock_guard lock(mutex_);
    const auto cut = *store.CompletedRevision();
    maintenance_gap_ = cut;
    replication_.floor = std::max(replication_.floor, cut);
    ++replication_.reset;
    cv_.notify_all();
    Notify();
}

bool ChangeFeed::DrainMaintenance(std::uint64_t through, bool discard) {
    bool drained = false;
    while (!maintenance_.empty() && maintenance_.front().entry->position.revision <= through) {
        auto event = std::move(maintenance_.front());
        maintenance_.pop_front();
        if (discard) { Release(event.bytes); continue; }
        const auto revision = event.entry->position.revision;
        const auto bytes = event.bytes;
        auto& ring = replication_.entries;
        if (!ring.empty() && revision <= ring.back().entry->position.revision) {
            Release(bytes);
            throw std::logic_error("feed maintenance revisions are out of order");
        }
        try {
            ring.push_back(std::move(event));
        } catch (const std::bad_alloc&) {
            Release(bytes);
            replication_.floor = std::max(replication_.floor, revision);
        }
        drained = true;
    }
    return drained;
}

ChangeFeed::Decoded ChangeFeed::Decode(const RawWrite& write, FeedTestHook* hook) const {
    auto entry = std::make_shared<LiveFeedEntry>();
    std::optional<std::string> replication;
    entry->position = {epoch_, write.revision};
    if (!write.user.empty()) entry->user = std::string(write.user.begin(), write.user.end());
    const auto& geometry = *geometry_;
    entry->dims = geometry.dims();
    const auto base_bytes = EntryBytes(*entry);
    const auto entry_budget = EntryBudget();
    bool ordinary = ordinary_capture_;
    const auto discard_ordinary = [&] {
        ordinary = false;
        entry->packed.reset();
        entry->chunk_forms_complete = false;
        decltype(entry->blocks){}.swap(entry->blocks);
        decltype(entry->chunk_changes){}.swap(entry->chunk_changes);
        decltype(entry->chunk_forms){}.swap(entry->chunk_forms);
        decltype(entry->messages){}.swap(entry->messages);
        entry->message_chunk.reset();
        entry->tag.reset();
        entry->txn.reset();
    };
    std::shared_ptr<const std::string> tag;
    std::shared_ptr<const CommitTxn> txn;
    entry->chunk_forms_complete = ordinary && chunk_watchers_.load(std::memory_order_acquire) != 0U &&
        std::all_of(write.frames.begin(), write.frames.begin() + static_cast<std::ptrdiff_t>(write.used), [](const auto& raw) { return !raw.block; });
    std::size_t value_bytes = 0U;
    for (std::size_t f = 0; f < write.used; ++f) {
        const auto& raw = write.frames[f];
        auto& before = before_scratch_;
        auto& after = after_scratch_;
        const auto& captured_layout = geometry.layout();
        before.version = 0U;
        before.commit_time_ms = 0U;
        before.written = raw.written;
        before.chunk_columns.reset();
        if (raw.written && !geometry.chunk_schema().columns.empty()) {
            if (raw.chunk_columns.empty()) before.chunk_columns = geometry.default_chunk_columns();
            else before.chunk_columns = std::make_shared<const ChunkColumnState>(ChunkColumnState{
                .bytes = raw.chunk_columns, .variable_bytes = ValidateChunkColumns(geometry.chunk_schema(), raw.chunk_columns)});
        }
        if (!raw.block) {
            before.payload = raw.payload;
            before.presence_bitmap = raw.presence;
        } else {
            before.payload.assign(captured_layout.payload_bytes(), 0U);
            before.presence_bitmap.assign((geometry.ChunkBlockCount() + 7U) / 8U, 0U);
            const auto b = *raw.block;
            before.presence_bitmap[b / 8U] = raw.presence[0];
            std::size_t at = 0U;
            for (const auto& fixed : captured_layout.fixed_columns()) {
                const auto offset = fixed.values + b * fixed.width / 8U;
                const auto count = (b * fixed.width % 8U + fixed.width + 7U) / 8U;
                std::copy_n(raw.payload.data() + at, count, before.payload.data() + offset);
                at += count;
                if (fixed.validity != ChunkLayout::kNoValidity)
                    before.payload[fixed.validity + b / 8U] = raw.payload[at++];
            }
        }
        before.vars = ChunkVars::Decode(raw.vars.data(), raw.vars.size(), geometry.ChunkBlockCount());
        after = before;
        auto frame = ReplayFeedFrame(raw.wal, geometry, &after, features_);
        if (frame.revision != write.revision || (f != 0U &&
            (frame.schema_version != entry->schema_version || frame.commit_time_ms != entry->commit_time_ms))) {
            throw std::logic_error("frames of a feed change disagree");
        }
        if (ordinary && frame.message) {
            // One frame of a commit carries its message.
            if (!entry->messages.empty()) throw std::logic_error("a feed change carries more than one message");
            entry->messages.push_back(std::move(*frame.message));
            entry->message_chunk = raw.coord;
            value_bytes += entry->messages.capacity() * sizeof(FeedMessage) +
                entry->messages.back().channel.capacity() + entry->messages.back().payload.capacity();
            if (EntryBytes(*entry) > entry_budget) discard_ordinary();
        }
        if (frame.tag) {
            if (tag) throw std::logic_error("a feed change carries more than one write tag");
            tag = std::make_shared<const std::string>(std::move(*frame.tag));
            if (ordinary) {
                entry->tag = tag;
                value_bytes += sizeof(std::string) + 2U * sizeof(void*) + tag->capacity();
                if (EntryBytes(*entry) > entry_budget) discard_ordinary();
            }
        }
        if (frame.txn) {
            if (txn) throw std::logic_error("a feed change carries more than one transaction");
            txn = std::move(frame.txn);
            if (ordinary) {
                entry->txn = txn;
                value_bytes += CommitTxnRetainedBytes(*txn);
                if (EntryBytes(*entry) > entry_budget) discard_ordinary();
            }
        }
        entry->schema_version = frame.schema_version;
        entry->commit_time_ms = frame.commit_time_ms;
        if (f == 0U && capturing_replication()) replication = BeginReplicationCommit(*entry, write.used);
        const auto& layout = geometry.LayoutAt(frame.schema_version);
        FeedChunkChange chunk_row{.chunk = raw.coord, .before = {}, .after = {}};
        bool changed_chunk_row = false;
        if (!geometry.chunk_schema().columns.empty() && (ordinary || (replication && raw.block))) {
            if (before.written) chunk_row.before = DecodeChunkColumns(geometry.chunk_schema(), before.chunk_columns->bytes);
            if (after.written) chunk_row.after = DecodeChunkColumns(geometry.chunk_schema(), after.chunk_columns->bytes);
            changed_chunk_row = !SameValues(chunk_row.before, chunk_row.after);
        }
        if (entry->chunk_forms_complete || (replication && !raw.block)) {
            const bool populated = ChunkPopulated(geometry, after.presence_bitmap, after.chunk_columns.get());
            const auto estimate = populated ? 256U + layout.fixed_columns().size() * 64U + after.presence_bitmap.size() +
                after.payload.size() + after.vars.encoded_size() + (after.chunk_columns ? after.chunk_columns->bytes.size() : 0U) : 128U;
            const auto held = EntryBytes(*entry);
            if (replication && (estimate > entry_budget || replication->size() > entry_budget - estimate)) replication.reset();
            if (entry->chunk_forms_complete && (estimate > entry_budget || held > entry_budget - estimate)) discard_ordinary();
            FeedChunkForm chunk{raw.coord, frame.revision, {}};
            if (populated && (replication || entry->chunk_forms_complete)) {
                const auto form = EncodeSectionedChunkState(geometry, after, kVarMaxChunkBytesLimit);
                if (replication) AppendReplicationForm(*replication, *entry, raw.coord,
                    std::string_view(reinterpret_cast<const char*>(form.data()), form.size()));
                if (entry->chunk_forms_complete) chunk.form = std::make_shared<const std::string>(form.begin(), form.end());
            } else if (replication) AppendReplicationForm(*replication, *entry, raw.coord, std::nullopt);
            if (entry->chunk_forms_complete) {
                const auto previous = std::find_if(entry->chunk_forms.begin(), entry->chunk_forms.end(), [&](const auto& item) { return item.chunk == raw.coord; });
                if (previous == entry->chunk_forms.end()) entry->chunk_forms.push_back(std::move(chunk));
                else *previous = std::move(chunk);
                const auto used = EntryBytes(*entry);
                if (used > entry_budget) discard_ordinary();
                value_bytes = used - base_bytes - entry->blocks.capacity() * sizeof(FeedBlockChange) -
                    entry->chunk_changes.capacity() * sizeof(FeedChunkChange);
            }
        }
        std::optional<std::vector<ColumnValue>> replicated_after;
        const bool replicated_block = replication && raw.block;
        if (replicated_block) {
            const auto b = *raw.block;
            if ((after.presence_bitmap[b / 8U] & (1U << (b % 8U))) != 0U)
                replicated_after = DecodeBlockColumns(layout, after.payload, after.vars, b, &value_scratch_);
            const auto& config = geometry.config();
            const auto width = config.chunk_width_blocks, height = config.chunk_height_blocks;
            const auto x = BlockCoordinate(raw.coord.x, width, b % width);
            const auto y = BlockCoordinate(raw.coord.y, height, (b / width) % height);
            const auto z = geometry.dims() == 3U ? BlockCoordinate(raw.coord.z, config.chunk_depth_blocks,
                b / (static_cast<std::size_t>(width) * height)) : std::optional<std::int64_t>(0);
            if (!x || !y || !z) throw std::logic_error("a captured block write has no absolute coordinates");
            if (!changed_chunk_row) chunk_row.after.reset();
            AppendReplicationBlock(*replication, *entry, raw.coord, *x, *y, *z, replicated_after, chunk_row.after);
        }
        if (replication && replication->size() > entry_budget) replication.reset();
        if (!ordinary) continue;
        if (changed_chunk_row) {
            value_bytes += BlockValuesBytes(chunk_row);
            entry->chunk_changes.push_back(std::move(chunk_row));
            if (EntryBytes(*entry) > entry_budget) { discard_ordinary(); continue; }
        }
        const auto first = raw.block.value_or(0U);
        const auto end = raw.block ? first + 1U : geometry.ChunkBlockCount();
        // Avoid constructing two vectors and (for bits) two digit strings
        // per changed block when the wire can use packed values directly.
        const auto& fields = layout.fixed_columns();
        if (write.used == 1U && !replication && !entry->chunk_forms_complete &&
            layout.schema().columns.size() == 1U && fields.size() == 1U &&
            fields.front().validity == ChunkLayout::kNoValidity && fields.front().width % 8U == 0U &&
            fields.front().width <= 64U) {
            const auto used = EntryBytes(*entry);
            if (used > entry_budget || !entry->Pack(geometry.config(), raw.coord, layout.schema().columns.front().type,
                    before, after, first, end, entry_budget - used)) discard_ordinary();
            continue;
        }
        const bool same_vars = before.vars.Encode() == after.vars.Encode();
        // Full fixed-width chunks often repeat a row. Keep owned value vectors,
        // but decode that row only once; raw equality also preserves float bits.
        const bool memo_rows = !raw.block && layout.fixed_columns().size() == layout.schema().columns.size() &&
            std::all_of(layout.fixed_columns().begin(), layout.fixed_columns().end(),
                [](const auto& column) { return column.width % 8U == 0U; });
        struct RowMemo { bool valid = false; std::size_t block = 0U; std::size_t entry = 0U; };
        RowMemo before_memo, after_memo;
        const auto values = [&](const ChunkState& state, std::size_t block, const RowMemo& memo, bool was) {
            bool same = memo_rows && memo.valid;
            if (same) for (const auto& fixed : layout.fixed_columns()) {
                const auto bytes = fixed.width / 8U;
                if (std::memcmp(state.payload.data() + fixed.values + block * bytes,
                                state.payload.data() + fixed.values + memo.block * bytes, bytes) != 0 ||
                    (fixed.validity != ChunkLayout::kNoValidity &&
                     ((state.payload[fixed.validity + block / 8U] >> (block % 8U)) & 1U) !=
                     ((state.payload[fixed.validity + memo.block / 8U] >> (memo.block % 8U)) & 1U))) {
                    same = false; break;
                }
            }
            if (same) {
                const auto& previous = entry->blocks[memo.entry];
                return was ? *previous.before : *previous.after;
            }
            return DecodeBlockColumns(layout, state.payload, state.vars, block, &value_scratch_);
        };
        for (std::size_t b = first; b < end; ++b) {
            const auto mask = 1U << (b % 8U);
            const bool was = (before.presence_bitmap[b / 8U] & mask) != 0U;
            const bool now = (after.presence_bitmap[b / 8U] & mask) != 0U;
            if (!was && !now) continue;
            bool same = was == now && same_vars;
            if (same) for (const auto& fixed : layout.fixed_columns()) {
                const auto bit = b * fixed.width;
                const auto offset = fixed.values + bit / 8U;
                const auto count = (bit % 8U + fixed.width + 7U) / 8U;
                if (std::memcmp(before.payload.data() + offset, after.payload.data() + offset, count) != 0 ||
                    (fixed.validity != ChunkLayout::kNoValidity &&
                     ((before.payload[fixed.validity + b / 8U] ^ after.payload[fixed.validity + b / 8U]) & mask) != 0U)) {
                    same = false; break;
                }
            }
            if (same) continue;
            std::optional<std::vector<ColumnValue>> values_before;
            std::optional<std::vector<ColumnValue>> values_after;
            if ((before.presence_bitmap[b / 8U] & (1U << (b % 8U))) != 0U)
                values_before = values(before, b, before_memo, true);
            if (replicated_block) values_after = std::move(replicated_after);
            else if ((after.presence_bitmap[b / 8U] & (1U << (b % 8U))) != 0U)
                values_after = values(after, b, after_memo, false);
            if (SameValues(values_before, values_after)) continue;
            auto block = FeedBlockAt(geometry.config(), raw.coord, b);
            block.before = std::move(values_before);
            block.after = std::move(values_after);
            value_bytes += BlockValuesBytes(block);
            if (base_bytes + value_bytes + (entry->blocks.size() + 1U) * sizeof(FeedBlockChange) +
                entry->chunk_changes.capacity() * sizeof(FeedChunkChange) > entry_budget) { discard_ordinary(); break; }
            entry->blocks.push_back(std::move(block));
            if (memo_rows) {
                const auto index = entry->blocks.size() - 1U;
                if (was) before_memo = {true, b, index};
                if (now) after_memo = {true, b, index};
            }
            if (base_bytes + value_bytes + entry->blocks.capacity() * sizeof(FeedBlockChange) +
                entry->chunk_changes.capacity() * sizeof(FeedChunkChange) > entry_budget) { discard_ordinary(); break; }
        }
    }
    std::shared_ptr<LiveFeedEntry> replica;
    if (replication) {
        EndReplicationCommit(*replication, tag.get(), txn.get());
        replica = ReplicationEntry(*entry, FeedEntry::Kind::kReplication, std::move(*replication));
    }
    if (ordinary) {
        if (hook) hook->Run(FeedTestHook::Point::kBeforeEncode, write.revision);
        entry->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*entry, entry->packed.get()));
        // A small ring may fit the typed entry alone but not both forms
        // alongside its capture. Release the temporary rows before admission.
        if (entry->packed && EntryBytes(*entry) > entry_budget - std::min(entry_budget, sizeof(RawWrite) + write.bytes)) {
            entry->Expand();
            entry->packed.reset();
        }
        if (hook) hook->Run(FeedTestHook::Point::kAfterEncode, write.revision);
    } else entry.reset();
    return {std::move(entry), std::move(replica)};
}
void ChangeFeed::Merge(std::uint64_t watermark, std::size_t& queued_since_notify) {
    {
        std::lock_guard lock(mutex_);
        watermark_ = std::max(watermark_, watermark);
    }
    RunHook(FeedTestHook::Point::kBeforeMergeDrain, watermark);
    auto* producers = producers_->head_.load(std::memory_order_seq_cst);
    for (auto* p = producers; p != nullptr; p = p->next) p->Collect();
    auto lost = lost_until_.load(std::memory_order_seq_cst);
    const bool reset = lost != 0U && watermark >= lost;
    if (lost != 0U && !reset) return;
    auto* hook = hook_.load(std::memory_order_acquire);
    struct Publication {
        Producer* producer = nullptr;
        RawWrite* write = nullptr;
        Decoded decoded{};
        std::size_t ordinary_bytes = 0U;
        std::size_t replication_bytes = 0U;
    };
    constexpr std::size_t kNotifyEntries = 64U;
    const auto staging_limit = std::min(std::size_t{64U * 1024U}, EntryBudget() / 8U);
    std::array<Publication, 16U> staged;
    std::size_t staged_count = 0U, staged_bytes = 0U;
    const auto pending_at_start = queued_since_notify;
    const auto publish = [&] {
        if (staged_count == 0U) return;
        std::lock_guard lock(mutex_);
        for (auto& item : std::span{staged}.first(staged_count)) {
            const auto revision = item.write->revision;
            try {
                DrainMaintenance(revision - 1U);
                if (item.decoded.entry) {
                    Append(ordinary_, std::move(item.decoded.entry), item.ordinary_bytes, item.write);
                    if (hook) hook->Run(FeedTestHook::Point::kAfterRingAppend, revision);
                } else ordinary_.floor = std::max(ordinary_.floor, revision);
                if (item.decoded.replication)
                    Append(replication_, std::move(item.decoded.replication), item.replication_bytes, item.write);
                else if (capturing_replication()) replication_.floor = std::max(replication_.floor, revision);
                ++queued_since_notify;
            } catch (const std::bad_alloc&) {
                Lost(revision);
                item.decoded = {};
            }
            // Return capture capacity before releasing the ring to readers.
            Recycle(*item.producer, item.write);
        }
        staged_count = staged_bytes = 0U;
        if (queued_since_notify >= kNotifyEntries) {
            queued_since_notify = 0U;
            cv_.notify_all();
            Notify();
        }
    };
    for (;;) {
        Producer* selected = nullptr;
        for (auto* p = producers; p != nullptr; p = p->next) {
            if (p->pending != nullptr && p->pending->revision <= watermark &&
                (selected == nullptr || p->pending->revision < selected->pending->revision)) selected = p;
        }
        if (selected == nullptr) break;
        auto* write = selected->pending;
        selected->pending = write->next;
        if (selected->pending == nullptr) selected->tail = nullptr;
        if (reset) { Recycle(*selected, write); continue; }
        Decoded decoded;
        try {
            if (hook) hook->Run(FeedTestHook::Point::kBeforeDecode, write->revision);
            decoded = Decode(*write, hook);
        } catch (const std::bad_alloc&) {
            Lost(write->revision);
            Recycle(*selected, write);
            continue;
        }
        const auto ordinary_bytes = decoded.entry ? EntryBytes(*decoded.entry) : 0U;
        const auto replication_bytes = decoded.replication ? EntryBytes(*decoded.replication) : 0U;
        // At most one large decoded write can sit beside the small staged prefix.
        const auto staged_size = std::min(ordinary_bytes, staging_limit) + std::min(replication_bytes, staging_limit);
        if (staged_bytes + staged_size > staging_limit) publish();
        staged[staged_count++] = {selected, write, std::move(decoded), ordinary_bytes, replication_bytes};
        staged_bytes += staged_size;
        if (staged_count == staged.size() || staged_bytes >= staging_limit ||
            queued_since_notify + staged_count >= kNotifyEntries) publish();
    }
    publish();
    std::lock_guard lock(mutex_);
    const bool maintenance = DrainMaintenance(watermark, reset);
    if (reset) {
        // Drain the discarded prefix before readers can resume at its end.
        // Idle headers and buffers must not keep a small feed full forever.
        ClearRing();
        (void)ReclaimSpare(budget_);
        ordinary_.floor = std::max(ordinary_.floor, watermark);
        replication_.floor = std::max(replication_.floor, watermark);
        ++ordinary_.reset;
        ++replication_.reset;
        lost_until_.compare_exchange_strong(lost, 0U, std::memory_order_seq_cst);
    }
    // Publish only after every raw write up to this cut has entered the ring
    // or established a reset. The sampled watermark at Merge entry is earlier.
    drained_watermark_ = std::max(drained_watermark_, watermark);
    // A scan that published nothing changes no reader's readiness. Writers
    // finishing together can wake the sender for such a scan; waking every
    // subscription for it would cost each of them a pass over nothing.
    if (!reset && !maintenance && queued_since_notify == 0U) return;
    // Coalesce across cuts only while making progress and already scheduled
    // to scan again. An idle or producer-limited scan flushes the tail before
    // sleeping. A continuous stream still wakes readers every kNotifyEntries.
    if (!reset && !maintenance && queued_since_notify > pending_at_start &&
        wake_.load(std::memory_order_seq_cst) && !stopping_.load(std::memory_order_acquire)) return;
    queued_since_notify = 0U;
    cv_.notify_all();
    Notify();
}
void ChangeFeed::Send() {
    const auto fail = [&] {
        std::lock_guard lock(mutex_);
        error_ = std::current_exception();
        closed_ = true;
        cv_.notify_all();
        Notify();
    };
    try {
        std::size_t queued_since_notify = 0U;
        for (;;) {
            // Consume the signal before sampling the clock and queues. Writes
            // published earlier are visible to this scan; later writes leave
            // the signal set, so waiting cannot miss them. Only the first
            // writer of a batch needs to wake a sleeping sender.
            wake_.exchange(false, std::memory_order_seq_cst);
            auto* const hook = hook_.load(std::memory_order_acquire);
            const auto watermark = Watermark(true, hook);
            if (hook) hook->Run(FeedTestHook::Point::kBeforeMerge, watermark);
            Merge(watermark, queued_since_notify);
            if (stopping_.load(std::memory_order_acquire)) {
                // Exclusive lease: no new producer or write. Drain once more
                // in case the stop arrived after the preceding clock sample.
                Merge(Watermark(), queued_since_notify);
                return;
            }
            wake_.wait(false, std::memory_order_acquire);
        }
    } catch (const std::logic_error&) { fail(); }
      catch (const std::runtime_error&) { fail(); }
}

void ChangeFeed::NotifyDurableWatermark() {
    std::lock_guard lock(mutex_);
    Notify();
}

void ChangeFeed::Notify() {
    // Publication and registration hold mutex_. Callbacks only signal I/O.
    std::erase_if(notifications_, [](const auto& callback) { return callback.expired(); });
    for (const auto& weak : notifications_) if (auto callback = weak.lock()) (*callback)();
}
std::optional<std::shared_ptr<const FeedEntry>> FeedProjectionGroup::Find(
    const std::shared_ptr<const FeedEntry>& source, std::uint64_t floor, Released& released) {
    std::lock_guard lock(mutex_);
    // The ring no longer holds entries through the floor; their readers resync.
    Prune(floor, released);
    const auto revision = source->position.revision;
    const auto at = std::lower_bound(items_.begin(), items_.end(), revision,
        [](const Item& item, std::uint64_t value) { return item.revision < value; });
    if (at == items_.end() || at->revision != revision ||
        at->source.owner_before(source) || source.owner_before(at->source)) return std::nullopt;
    return at->identity ? source : at->result;
}
void FeedProjectionGroup::Add(const std::shared_ptr<const FeedEntry>& source,
    std::shared_ptr<const FeedEntry> result, std::size_t budget, const std::atomic<std::size_t>& groups) {
    // The ring entry itself is not held here, so it never outlives the ring.
    const bool identity = result == source;
    const auto bytes = sizeof(Item) + (result && !identity ? FeedEntryRetainedBytes(*result) : 0U);
    Released released;
    std::lock_guard lock(mutex_);
    // A new group stores the count before trimming this one under mutex_.
    const auto limit = budget / std::max<std::size_t>(1U, groups.load(std::memory_order_relaxed));
    // Another member must still read it; one larger than the share is not kept.
    if (positions_.size() < 2U || bytes > limit) return;
    const auto revision = source->position.revision;
    if (*std::next(positions_.begin()) >= revision) return;
    // Older items give way; a member still below them projects its own.
    std::size_t count = 0U;
    for (auto kept = bytes_; kept > limit - bytes && count < items_.size() && items_[count].revision < revision; ++count)
        kept -= items_[count].bytes;
    Pop(count, released);
    if (bytes_ > limit - bytes) return;
    const auto at = std::lower_bound(items_.begin(), items_.end(), revision,
        [](const Item& item, std::uint64_t value) { return item.revision < value; });
    if (at != items_.end() && at->revision == revision) return;
    items_.insert(at, Item{revision, source, identity ? nullptr : std::move(result), identity, bytes});
    bytes_ += bytes;
}
void FeedProjectionGroup::Join(std::uint64_t position) {
    std::lock_guard lock(mutex_);
    positions_.insert(position);
}
void FeedProjectionGroup::Trim(std::size_t limit, std::uint64_t floor, Released& released) {
    std::lock_guard lock(mutex_);
    Prune(floor, released);
    std::size_t count = 0U;
    for (auto kept = bytes_; kept > limit && count < items_.size(); ++count) kept -= items_[count].bytes;
    Pop(count, released);
}
// Move and Leave free their items after releasing mutex_; callers must not hold the ring mutex.
void FeedProjectionGroup::Move(std::uint64_t from, std::uint64_t to) {
    if (from == to) return;
    Released released;
    std::lock_guard lock(mutex_);
    positions_.insert(to);
    if (const auto found = positions_.find(from); found != positions_.end()) positions_.erase(found);
    Prune(*positions_.begin(), released);
}
void FeedProjectionGroup::Leave(std::uint64_t position) noexcept {
    Released released;
    std::lock_guard lock(mutex_);
    if (const auto found = positions_.find(position); found != positions_.end()) positions_.erase(found);
    if (positions_.empty()) Pop(items_.size(), released);
    else Prune(*positions_.begin(), released);
}
void FeedProjectionGroup::Prune(std::uint64_t through, Released& released) noexcept {
    const auto end = std::upper_bound(items_.begin(), items_.end(), through,
        [](std::uint64_t value, const Item& item) { return value < item.revision; });
    Pop(static_cast<std::size_t>(end - items_.begin()), released);
}
void FeedProjectionGroup::Pop(std::size_t count, Released& released) noexcept {
    if (count == 0U) return;
    const auto end = items_.begin() + static_cast<std::ptrdiff_t>(count);
    try {
        // Item copies do not throw, so a failed insertion leaves `released` unchanged.
        released.insert(released.end(), items_.begin(), end);
    } catch (const std::bad_alloc&) {
        // Without room to defer them, the items are freed here.
    }
    for (auto at = items_.begin(); at != end; ++at) bytes_ -= at->bytes;
    items_.erase(items_.begin(), end);
}

std::size_t FeedSubscription::buffer_bytes() const noexcept { return feed_->budget(); }
FeedPosition FeedSubscription::Resync() {
    {
        std::lock_guard lock(feed_->mutex_);
        const auto& history = replication_ ? feed_->replication_ : feed_->ordinary_;
        position_ = {feed_->epoch_, std::max({feed_->watermark_, feed_->Watermark(), history.floor})};
        reset_ = history.reset;
        invalid_ = false;
    }
    // Outside the ring mutex: the group may free the items this read passed.
    Track(position_.revision);
    return position_;
}
std::string FeedSubscription::ResyncFrame() {
    return EncodeFeedResync(Resync(), feed_->lineage_);
}

FeedSubscription::FeedSubscription(std::shared_ptr<ChangeFeed> feed, const FeedOptions& options, std::vector<std::string> channels)
    : feed_(std::move(feed)), areas_(options.areas), channels_(std::move(channels)),
      column_ids_(options.column_ids), no_before_(options.no_before) {
    SortFeedAreas(areas_);
}
void FeedSubscription::Track(std::uint64_t revision) {
    if (group_) group_->Move(group_position_, revision);
    group_position_ = revision;
}
FeedSubscription::~FeedSubscription() {
    if (group_) {
        group_->Leave(group_position_);
        group_.reset();
        std::lock_guard lock(feed_->mutex_);
        std::erase_if(feed_->groups_, [](const auto& group) { return group.expired(); });
        feed_->group_count_.store(feed_->groups_.size(), std::memory_order_relaxed);
    }
    if (chunks_) feed_->chunk_watchers_.fetch_sub(1U, std::memory_order_acq_rel);
    if (auto table = table_.lock()) {
        auto& watchers = replication_ ? feed_->replication_watchers_ : feed_->ordinary_watchers_;
        watchers.fetch_sub(1U, std::memory_order_acq_rel);
        table->ReleaseFeed(feed_);
    }
}
std::optional<FeedPosition> FeedSubscription::Progress() {
    std::lock_guard lock(feed_->mutex_);
    if (feed_->error_) std::rethrow_exception(feed_->error_);
    const auto& history = replication_ ? feed_->replication_ : feed_->ordinary_;
    if (ended_ || feed_->closed_ || invalid_ || reset_ != history.reset ||
        position_.revision < history.floor || feed_->lost_until_.load(std::memory_order_seq_cst) != 0U) return std::nullopt;
    const auto next = std::upper_bound(history.entries.begin(), history.entries.end(), position_.revision,
        [](std::uint64_t revision, const ChangeFeed::Retained& retained) {
            return revision < retained.entry->position.revision;
        });
    if (next == history.entries.end()) position_.revision = std::max(position_.revision, feed_->drained_watermark_);
    return position_;
}
std::shared_ptr<const FeedEntry> FeedSubscription::Next(std::chrono::milliseconds timeout) {
    return feed_->Next(*this, timeout);
}
std::shared_ptr<const FeedEntry> FeedSubscription::NextAvailable(std::size_t& scan_budget) {
    return feed_->Next(*this, std::chrono::milliseconds{0}, &scan_budget);
}
std::optional<FeedSubscription::FrameBatch> FeedSubscription::TakeFrames(
    std::span<WireFrame> frames, std::size_t available_bytes, std::size_t batch_bytes) {
    if (group_ || slot_ || replication_) return std::nullopt;
    std::lock_guard lock(feed_->mutex_);
    const auto& history = feed_->ordinary_;
    if (ended_ || feed_->error_ || feed_->closed_ || invalid_ || reset_ != history.reset ||
        position_.revision < history.floor) return std::nullopt;
    FrameBatch batch;
    if (history.entries.empty() || history.entries.back().entry->position.revision <= position_.revision ||
        feed_->lost_until_.load(std::memory_order_seq_cst) != 0U) return batch;
    // Snapshot the ordered prefix with one search and one lock. Only pin wire
    // bytes that fit in the output share. Queueing and socket I/O run unlocked.
    auto next = std::upper_bound(history.entries.begin(), history.entries.end(), position_.revision,
        [](std::uint64_t revision, const ChangeFeed::Retained& retained) {
            return revision < retained.entry->position.revision;
        });
    for (; next != history.entries.end() && batch.count < frames.size(); ++next) {
        const auto& entry = *next->entry;
        // Ordinary history contains pre-encoded change and schema frames.
        const auto size = entry.protocol_frame->size();
        // End the current socket batch before looking for overflow beyond it.
        // A single large push still gets its normal output share.
        if (batch.count != 0U && size > batch_bytes) { batch.more = true; break; }
        batch.changed |= entry.kind == FeedEntry::Kind::kChange;
        if (size > available_bytes) { batch.overflow = true; break; }
        available_bytes -= size;
        batch_bytes -= std::min(batch_bytes, size);
        frames[batch.count++] = {entry.protocol_frame, entry.position.revision};
        position_ = entry.position;
    }
    return batch;
}
bool FeedSubscription::SlotFrames::Append(const FeedEntry& entry) {
    if (count == frames.size() || entry.kind != FeedEntry::Kind::kChange || entry.schema_version != schema ||
        entry.position.revision > through || (count != 0U && entry.position.revision <= frames[count - 1U].revision) ||
        !entry.protocol_frame || entry.protocol_frame->size() > room)
        return false;
    const auto size = entry.protocol_frame->size();
    frames[count++] = {entry.protocol_frame, entry.position.revision, size};
    room -= size;
    return true;
}
void FeedSubscription::CopySlotChanges(std::uint64_t after, SlotFrames& batch) const {
    std::lock_guard lock(feed_->mutex_);
    const auto& history = feed_->ordinary_;
    if (!slot_ || replication_ || chunks_ || group_ || feed_->error_ || feed_->closed_ || ended_ || invalid_ || reset_ != history.reset ||
        position_.revision < history.floor || feed_->lost_until_.load(std::memory_order_seq_cst) != 0U)
        return;
    const auto start = std::max(after, position_.revision);
    if (history.entries.size() < 2U || history.entries.back().entry->position.revision <= start) return;
    const auto first = std::upper_bound(history.entries.begin(), history.entries.end(), start,
        [](std::uint64_t revision, const ChangeFeed::Retained& retained) {
            return revision < retained.entry->position.revision;
        });
    for (auto it = first; it != history.entries.end() && batch.Append(*it->entry); ++it) {}
}
std::unique_ptr<FeedSubscription> ChangeFeed::Subscribe(std::weak_ptr<Table> table, const FeedOptions& options,
    std::vector<std::string> channels, bool slot) {
    auto result = std::unique_ptr<FeedSubscription>(new FeedSubscription(shared_from_this(), options, std::move(channels)));
    // Trimmed group items are freed after mutex_ is released.
    FeedProjectionGroup::Released released;
    std::lock_guard lock(mutex_);
    if (error_) std::rethrow_exception(error_);
    result->position_ = options.after.value_or(FeedPosition{epoch_, Watermark()});
    if (lineage_ && !lineage_->partial_restore && result->position_.epoch == lineage_->parent_epoch &&
        result->position_.revision <= lineage_->fork_revision) result->position_.epoch = epoch_;
    const auto& history = options.replication ? replication_ : ordinary_;
    // Position zero claims no change, so a crash cannot have taken one from it.
    const bool from_empty = options.replication && replication_started_empty_ && result->position_ == FeedPosition{epoch_, 0U};
    if (from_empty) result->position_.revision = replication_start_;
    result->reset_ = history.reset;
    result->invalid_ = result->position_.epoch != epoch_ || result->position_.revision >= ceiling_clock_->load(std::memory_order_acquire) ||
        result->position_.revision < history.floor ||
        (!slot && options.after.has_value() && !from_empty && result->position_.revision < recovery_ceiling_) ||
        (options.replication && options.after && maintenance_gap_ && result->position_.revision <= *maintenance_gap_) ||
        result->position_.revision > Watermark();
    if (options.notify) {
        result->notify_ = std::make_shared<const std::function<void()>>(options.notify);
        notifications_.push_back(result->notify_);
    }
    result->slot_ = slot;
    JoinGroup(*result, options.chunks, released);
    if (options.chunks) chunk_watchers_.fetch_add(1U, std::memory_order_acq_rel);
    result->chunks_ = options.chunks;
    result->replication_ = options.replication;
    auto& watchers = options.replication ? replication_watchers_ : ordinary_watchers_;
    watchers.fetch_add(1U, std::memory_order_acq_rel);
    result->table_ = std::move(table);
    return result;
}
void ChangeFeed::JoinGroup(FeedSubscription& sub, bool chunks, FeedProjectionGroup::Released& released) {
    if (sub.slot_ || (sub.areas_.empty() && !sub.column_ids_ && !sub.no_before_ && !chunks && sub.channels_.empty())) return;
    FeedProjectionGroup::Key key{sub.areas_, sub.column_ids_, sub.no_before_, chunks, sub.channels_};
    std::erase_if(groups_, [](const auto& group) { return group.expired(); });
    std::shared_ptr<FeedProjectionGroup> group;
    for (const auto& weak : groups_) {
        if (auto candidate = weak.lock(); candidate && candidate->key() == key) { group = std::move(candidate); break; }
    }
    const bool created = !group;
    if (created) group = std::make_shared<FeedProjectionGroup>(std::move(key));
    // Cleanup can leave a group only after this revision has joined it.
    RunHook(FeedTestHook::Point::kBeforeProjectionJoin, sub.position_.revision);
    group->Join(sub.position_.revision);
    if (created) {
        groups_.push_back(group);
        group_count_.store(groups_.size(), std::memory_order_relaxed);
        // Every share shrinks, so existing groups give up what exceeds theirs
        // and what the ring floor passed; together they keep at most the budget.
        for (const auto& weak : groups_) {
            if (auto other = weak.lock(); other && other != group)
                other->Trim(budget() / groups_.size(), ordinary_.floor, released);
        }
    }
    group_count_.store(groups_.size(), std::memory_order_relaxed);
    sub.group_ = std::move(group);
    sub.group_position_ = sub.position_.revision;
}
FeedPosition FeedSubscription::SetAreas(std::vector<FeedArea> areas) {
    if (slot_) throw std::logic_error("a slot reader keeps the areas of its slot");
    if (replication_) throw std::invalid_argument("WATCH REPLICATION has no areas");
    if (areas.size() > kMaxFeedAreas) throw std::invalid_argument("a watch takes at most 64 areas");
    // Without its table the feed has ended, and the next read says so.
    if (const auto table = table_.lock()) {
        const auto dims = table->geometry().dims();
        for (const auto& area : areas) {
            if (area.dims != dims) throw std::invalid_argument("feed area dimensionality differs from table");
            if (area.first.x > area.last.x || area.first.y > area.last.y || area.first.z > area.last.z)
                throw std::invalid_argument("feed area bounds are reversed");
        }
    }
    SortFeedAreas(areas);
    // Leave, as in the destructor and Track's Move, runs outside the ring
    // mutex: it frees the items it pruned after releasing the group's own
    // mutex, which serializes it with other readers' Find, Add and Trim.
    // Writers and the sender never touch a group. The group itself goes with
    // its last member, here outside every lock.
    if (group_) {
        group_->Leave(group_position_);
        group_.reset();
    }
    areas_ = std::move(areas);
    FeedProjectionGroup::Released released;
    {
        std::lock_guard lock(feed_->mutex_);
        std::erase_if(feed_->groups_, [](const auto& group) { return group.expired(); });
        feed_->group_count_.store(feed_->groups_.size(), std::memory_order_relaxed);
        feed_->JoinGroup(*this, chunks_, released);
    }
    return position_;
}
std::shared_ptr<const FeedEntry> ChangeFeed::Next(FeedSubscription& sub, std::chrono::milliseconds timeout,
    std::size_t* scan_budget) {
    if (sub.ended_) return nullptr;
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!scan_budget || *scan_budget != 0U) {
        // Group items pruned under mutex_ are freed after it is released.
        FeedProjectionGroup::Released released;
        std::unique_lock lock(mutex_);
        const auto& history = sub.replication_ ? replication_ : ordinary_;
        const auto resync = [&] {
            return sub.invalid_ || sub.reset_ != history.reset || sub.position_.revision < history.floor;
        };
        const auto ready = [&] {
            return error_ || closed_ || resync() ||
                (lost_until_.load(std::memory_order_seq_cst) == 0U && !history.entries.empty() &&
                 history.entries.back().entry->position.revision > sub.position_.revision);
        };
        if (!ready()) {
            RunHook(FeedTestHook::Point::kBeforeNextWait, sub.position_.revision);
            if (!cv_.wait_until(lock, deadline, ready)) return nullptr;
        }
        if (error_) std::rethrow_exception(error_);
        if (closed_) {
            auto entry = std::make_shared<FeedEntry>();
            entry->kind = FeedEntry::Kind::kEnd;
            entry->position = {epoch_, watermark_};
            entry->protocol_frame = std::make_shared<const std::string>(EncodeFeedEnd(end_cause_));
            sub.position_ = entry->position;
            sub.ended_ = true;
            return entry;
        }
        if (resync()) {
            auto entry = std::make_shared<FeedEntry>();
            entry->kind = FeedEntry::Kind::kResync;
            entry->position = {epoch_, std::max({watermark_, Watermark(), history.floor})};
            entry->protocol_frame = std::make_shared<const std::string>(EncodeFeedResync(entry->position, lineage_));
            sub.position_ = entry->position;
            sub.reset_ = history.reset;
            sub.invalid_ = false;
            lock.unlock();
            sub.Track(entry->position.revision);
            return entry;
        }
        if (lost_until_.load(std::memory_order_seq_cst) != 0U) continue;
        const auto next = std::upper_bound(history.entries.begin(), history.entries.end(), sub.position_.revision,
            [](std::uint64_t revision, const Retained& retained) {
                return revision < retained.entry->position.revision;
            });
        if (next == history.entries.end()) return nullptr;
        if (scan_budget) --*scan_budget;
        auto entry = next->entry;
        if (sub.replication_) {
            sub.position_ = entry->position;
            return entry;
        }
        // Another member of the projection group may already have projected it.
        auto shared = sub.group_ ? sub.group_->Find(entry, history.floor, released) : std::nullopt;
        const bool project = !shared && (sub.channels_.empty() || FeedEntryMatchesChannels(*entry, sub.channels_));
        if (project && sub.chunks_ && entry->kind == FeedEntry::Kind::kChange && !entry->chunk_forms_complete) {
            // Earlier ordinary-only captures contain one row, not a whole chunk.
            // Force a truthful rebuild instead of inventing the missing image.
            sub.invalid_ = true;
            continue;
        }
        // Snapshot the historical schema under the sender's ring lock, then
        // project outside it. Ordinary unfiltered reads allocate no schema copy.
        std::vector<Column> columns;
        std::optional<Geometry> chunk_geometry;
        if (project) {
            if (sub.column_ids_) columns = geometry_->LayoutAt(entry->schema_version).schema().columns;
            if (sub.chunks_ && !sub.slot_) chunk_geometry = geometry_;
        }
        lock.unlock();
        std::shared_ptr<const FeedEntry> filtered;
        if (shared) filtered = std::move(*shared);
        else {
            if (project) {
                entry->Expand();
                filtered = sub.chunks_ && !sub.slot_ && entry->kind == FeedEntry::Kind::kChange
                    ? ChunkFeedEntry(entry, *chunk_geometry, sub.areas_, sub.column_ids_)
                    : FilterFeedEntry(entry, sub.areas_, sub.column_ids_, sub.no_before_, columns);
            }
            // Each group shares at most an equal part of the feed budget.
            if (sub.group_) sub.group_->Add(entry, filtered, budget(), group_count_);
        }
        sub.Track(entry->position.revision);
        sub.position_ = entry->position;
        if (filtered) return filtered;
    }
    return nullptr;
}

FeedWriteGuard::FeedWriteGuard(ChunkStore& store) {
    registry_ = store.write_producers_.get();
    producer_ = &store.write_producers_->ThreadProducer();
    if (producer_->context.active || producer_->bound.load(std::memory_order_seq_cst) != 0U)
        throw std::logic_error("nested write on one thread");
    try {
        if (auto* feed = store.feed_.load(std::memory_order_seq_cst)) Start(*feed, store.version_clock_);
        else {
            producer_->context.active = true;
            const auto lower = store.version_clock_.load(std::memory_order_seq_cst);
            if (auto* hook = producer_->hook) hook->Run(FeedTestHook::Point::kBeforeSlot, lower);
            producer_->bound.store(lower, std::memory_order_seq_cst);
        }
    } catch (...) {
        if (state_ != nullptr) Finish();
        else {
            producer_->context.active = false;
            producer_->bound.store(0U, std::memory_order_seq_cst);
            registry_->NotifyCompletionWaiters();
        }
        throw;
    }
}
FeedWriteGuard::~FeedWriteGuard() {
    if (producer_ == nullptr) return;
    if (state_ != nullptr) Finish();
    else {
        producer_->bound.store(0U, std::memory_order_seq_cst);
        producer_->context.active = false;
        registry_->NotifyCompletionWaiters();
    }
}

void FeedWriteGuard::BeforeVersionClockWait(std::uint64_t candidate, FeedTestHook::Clock::time_point started) noexcept {
    if (producer_->hook && version_wait_started_ == FeedTestHook::Clock::time_point{}) version_wait_started_ = started;
    // The clock has already passed any smaller token. A producer that has
    // not reserved one can only get this candidate or a later revision.
    if (producer_->bound.load(std::memory_order_seq_cst) >= candidate) return;
    producer_->bound.store(candidate, std::memory_order_seq_cst);
    registry_->NotifyCompletionWaiters();
    if (state_ != nullptr) state_->feed->Wake();
}

void FeedWriteGuard::Start(ChangeFeed& feed, std::atomic<std::uint64_t>& clock) {
    // ResumeImpl installs the store's registry before publishing the feed.
    auto& producer = *producer_;
    // Take can allocate. Publish the slot only after it succeeds: a throwing
    // constructor has no destructor to clear a slot.
    auto* write = producer.Take(feed);
    state_ = &producer.context;
    *state_ = {&feed, &producer, write, 0, false, true};
    struct ConstructionCleanup {
        FeedWriteGuard& guard;
        bool armed = true;
        ~ConstructionCleanup() { if (armed) guard.Finish(); }
    } cleanup{*this};
    const auto lower = clock.load(std::memory_order_seq_cst);
    state_->feed->RunHook(FeedTestHook::Point::kBeforeSlot, lower);
    state_->producer->bound.store(lower, std::memory_order_seq_cst);
    if (state_->write == nullptr) state_->dropped = true;
    else (void)CopyBuffer(state_->write->user, {reinterpret_cast<const std::uint8_t*>(g_write_user.data()), g_write_user.size()});
    cleanup.armed = false;
}

bool FeedWriteGuard::Charge(std::size_t bytes) noexcept {
    if (state_->feed->ReserveCapture(bytes)) {
        state_->write->bytes += bytes;
        return true;
    }
    state_->dropped = true;
    return false;
}
bool FeedWriteGuard::ResizeBuffer(std::vector<std::uint8_t>& target, std::size_t size) {
    if (size > target.capacity()) {
        const auto growth = size - target.capacity();
        if (!Charge(growth)) return false;
        GrowthReservation reservation{*this, growth};
        target.reserve(size);
        reservation.allocated = true;
        if (target.capacity() > size && !Charge(target.capacity() - size)) {
            state_->feed->DiscardBuffers(*state_->write);
            return false;
        }
    }
    target.resize(size);

    return true;
}
bool FeedWriteGuard::CopyBuffer(std::vector<std::uint8_t>& target, std::span<const std::uint8_t> source) {
    if (!ResizeBuffer(target, source.size())) return false;
    if (!source.empty()) std::copy(source.begin(), source.end(), target.begin());
    return true;
}
ChangeFeed::RawFrame* FeedWriteGuard::NewFrame(ChunkCoord coord) {
    if (state_->write->used == state_->write->frames.size()) {
        if (state_->write->frames.size() == state_->write->frames.capacity()) {
            const auto count = state_->write->used + 1U;
            const auto growth = sizeof(ChangeFeed::RawFrame) * (count - state_->write->frames.capacity());
            if (!Charge(growth)) return nullptr;
            GrowthReservation reservation{*this, growth};
            state_->write->frames.reserve(count);
            reservation.allocated = true;
            if (state_->write->frames.capacity() > count &&
                !Charge(sizeof(ChangeFeed::RawFrame) * (state_->write->frames.capacity() - count))) {
                state_->feed->DiscardBuffers(*state_->write);
                return nullptr;
            }
        }
        state_->write->frames.emplace_back();
    }
    auto& frame = state_->write->frames[state_->write->used++];
    frame.coord = coord;
    return &frame;
}
void FeedWriteGuard::CopyBefore(ChunkCoord coord, const std::vector<std::uint8_t>& payload,
                               const std::vector<std::uint8_t>& presence, std::span<const std::uint8_t> vars,
                               const ChunkColumnState* chunk_columns, bool written) {
    auto* captured = NewFrame(coord);
    if (!captured) return;
    auto& frame = *captured;
    frame.block.reset();
    frame.written = written;
    if (!CopyBuffer(frame.payload, payload)) return;
    if (!CopyBuffer(frame.presence, presence)) return;
    if (!CopyBuffer(frame.vars, vars)) return;
    (void)CopyBuffer(frame.chunk_columns, chunk_columns ? std::span<const std::uint8_t>(chunk_columns->bytes) : std::span<const std::uint8_t>{});
}
void FeedWriteGuard::CopyBlock(ChunkCoord coord, const std::vector<std::uint8_t>& payload,
                              const std::vector<std::uint8_t>& presence, const ChunkVars& vars,
                              const ChunkLayout& layout, std::size_t block,
                              const ChunkColumnState* chunk_columns, bool written) {
    if (state_->feed->chunk_watchers_.load(std::memory_order_acquire) != 0U) {
        CopyBefore(coord, payload, presence, vars.EncodedBytes(), chunk_columns, written);
        return;
    }
    auto* captured = NewFrame(coord);
    if (!captured) return;
    auto& frame = *captured;
    frame.block = block;
    frame.written = written;
    if (!CopyBuffer(frame.chunk_columns, chunk_columns ? std::span<const std::uint8_t>(chunk_columns->bytes) : std::span<const std::uint8_t>{})) return;
    std::size_t row_bytes = 0U;
    for (const auto& fixed : layout.fixed_columns())
        row_bytes += (block * fixed.width % 8U + fixed.width + 7U) / 8U +
                     (fixed.validity != ChunkLayout::kNoValidity ? 1U : 0U);
    if (!ResizeBuffer(frame.payload, row_bytes) || !ResizeBuffer(frame.presence, 1U)) return;
    frame.presence[0] = presence[block / 8U] & (1U << (block % 8U));
    std::size_t at = 0U;
    for (const auto& fixed : layout.fixed_columns()) {
        const auto offset = fixed.values + block * fixed.width / 8U;
        const auto count = (block * fixed.width % 8U + fixed.width + 7U) / 8U;
        std::copy_n(payload.data() + offset, count, frame.payload.data() + at);
        at += count;
        if (fixed.validity != ChunkLayout::kNoValidity)
            frame.payload[at++] = payload[fixed.validity + block / 8U] & (1U << (block % 8U));
    }
    std::size_t var_bytes = 0U;
    for (const auto entry : vars) if (entry.key.block_index == block) var_bytes += kVarEntryHeaderBytes + entry.value.size();
    if (!ResizeBuffer(frame.vars, var_bytes)) return;
    at = 0U;
    // Iteration preserves encoded key order, even for schemas with reordered ids.
    for (const auto entry : vars) if (entry.key.block_index == block) {
        const auto count = kVarEntryHeaderBytes + entry.value.size();
        std::copy_n(entry.value.data() - kVarEntryHeaderBytes, count, frame.vars.data() + at);
        at += count;
    }
}

void FeedWriteGuard::CopyFrame(const std::vector<std::uint8_t>& batch, std::size_t frame_bytes) {
    auto& frame = state_->write->frames[state_->write->used - 1U];
    (void)CopyBuffer(frame.wal, {batch.data() + batch.size() - frame_bytes, frame_bytes});
}

void FeedWriteGuard::Publish() noexcept {
    if (state_->dropped) state_->feed->Lost(state_->revision);
    else {
        state_->write->revision = state_->revision;
        state_->producer->Publish(state_->write);
        state_->write = nullptr;
    }
}
void FeedWriteGuard::Finish() noexcept {
    if (state_->write != nullptr) {
        state_->feed->Recycle(*state_->producer, state_->write);
        state_->write = nullptr;
    }
    state_->producer->bound.store(0U, std::memory_order_seq_cst);
    state_->active = false;
    registry_->NotifyCompletionWaiters();
    // A true SC sample follows this producer's cleared SC bound. Either it
    // precedes the sender's SC clear (and its next watermark includes us),
    // or another writer has already signalled the next scan. Avoid a shared
    // read-modify-write when the sender is already scheduled.
    if (!state_->feed->wake_.load(std::memory_order_seq_cst)) state_->feed->Wake();
}

void FeedTestAccess::SetWriteHook(Table& table, FeedTestHook* hook) {
    std::lock_guard lock(table.mutex_);
    SetWriteHook(*table.store_, hook);
}
void FeedTestAccess::SetWriteHook(ChunkStore& store, FeedTestHook* hook) {
    auto& registry = *store.write_producers_;
    registry.hook_.store(hook, std::memory_order_release);
    for (auto* producer = registry.head_.load(std::memory_order_seq_cst); producer != nullptr; producer = producer->next)
        producer->hook = hook;
}
void FeedTestAccess::SetHook(Table& table, FeedTestHook* hook) {
    std::lock_guard lock(table.mutex_);
    table.feed_->hook_.store(hook, std::memory_order_release);
    table.feed_->Wake();
}
std::uint64_t FeedTestAccess::Watermark(Table& table) {
    std::lock_guard table_lock(table.mutex_);
    std::lock_guard feed_lock(table.feed_->mutex_);
    return table.feed_->Watermark();
}
std::size_t FeedTestAccess::LiveEntryBytes(const FeedEntry& entry) {
    return EntryBytes(static_cast<const LiveFeedEntry&>(entry));
}
std::size_t FeedTestAccess::BufferedBytes(Table& table) {
    std::lock_guard lock(table.mutex_);
    return table.feed_->bytes_.load();
}
std::mutex& FeedTestAccess::RingMutex(Table& table) {
    std::lock_guard lock(table.mutex_);
    return table.feed_->mutex_;
}
}  // namespace chunkdb
