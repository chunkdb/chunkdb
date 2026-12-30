#include "replication_writes.hpp"

#include <algorithm>
#include <array>
#include <exception>
#include <filesystem>
#include <fstream>
#include <limits>
#include <shared_mutex>
#include <span>
#include <system_error>

#include "backup.hpp"
#include "change_feed.hpp"
#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_file_header.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_owner_bootstrap.hpp"
#include "feed_slots.hpp"
#include "file_permissions.hpp"
#include "range_change.hpp"
#include "range_route.hpp"
#include "range_store.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_group.hpp"
#include "replication_indexes.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"
#include "table_part.hpp"
#include "txn_block_deltas.hpp"
#include "txn_requests.hpp"
#include "users.hpp"
#include "wait_test_hook.hpp"
#include "wal_replay.hpp"
#include "wal_writer.hpp"

namespace chunkdb {
namespace {

using Clock = std::chrono::steady_clock;

// Entries that are staged and not decided. More would only add latency.
constexpr std::size_t kMaxPendingEntries = 4096U;
constexpr std::size_t kMaxPendingBytes = 64U * 1024U * 1024U;
// How much a restart may have to apply again.
constexpr std::size_t kDirtyBytes = 16U * 1024U * 1024U;
constexpr std::size_t kDirtyEntries = 4096U;
constexpr std::chrono::seconds kDirtyAge{30};
// Applied entries whose tables are not durable yet. The log keeps them, so
// application waits when the disk falls this far behind.
constexpr std::size_t kMaxUndurableBytes = 128U * 1024U * 1024U;
// One collection entry, and what the leader remembers before it reads the
// tables instead.
constexpr std::size_t kCollectBatch = 256U;
// In a table with slots the archive base and the WAL of each chunk still need a
// sync of their own, and the entries behind this one wait for them.
constexpr std::size_t kCollectBatchWithSlots = 64U;
constexpr std::size_t kMaxEmptied = 65536U;
static_assert(kCollectBatch <= kMaxCollectedChunks);
// A copy that nobody reads for this long goes away.
constexpr std::chrono::minutes kCopyIdle{10};
// The acknowledgements of this time share one entry, however many slots,
// partitions and consumers there are.
constexpr std::chrono::milliseconds kSlotEntryInterval{100};
// How often the leader compares each archive with slot_max_bytes. It lists the
// files of the archive, so an acknowledgement does not cause it.
constexpr std::chrono::seconds kSlotLimitInterval{1};
constexpr std::string_view kCopiesName = "replication.copies";
// Leaderships that a member remembers to check a position.
constexpr std::size_t kMaxTerms = 4096U;

// Set while background work writes. It holds a table lease without the shared
// publication gate that a statement has, and an install that waits for the
// lease holds the election's lock. So its refusals must not ask the election.
thread_local bool background_writer = false;

// The definition that this thread applies.
struct AppliedDefinition {
    const ChangeEntry& entry;
    DirectoryLogPosition position{};
    // Names it as begun.
    const std::function<void()>& mark;
};
thread_local const AppliedDefinition* applying_definition = nullptr;

thread_local const std::function<void()>* stage_check = nullptr;

// Follows its epoch, because a later change can have given it another name.
// The name in the entry only finds it faster.
std::shared_ptr<Table> FindTable(const TableCatalog& catalog, const std::string& name, const StoreId& epoch) {
    auto table = catalog.Find(name);
    return table && table->store_id() == epoch ? table : catalog.FindByEpoch(epoch);
}

ChangedDefinitions ChangedBy(const ChangeEntry& entry) {
    std::set<std::string> names;
    // A part has a hidden name.
    for (const auto& table : entry.tables) {
        const auto part = ParsePartName(table.name);
        names.insert(part ? part->first : table.name);
    }
    if (entry.ranges)
        for (const auto& name : ChangedTables(*entry.ranges)) names.insert(name);
    for (const auto& name : entry.names) {
        names.insert(name.old_name);
        names.insert(name.new_name);
    }
    ChangedDefinitions changed;
    changed.tables.assign(names.begin(), names.end());
    // A slot names its table by epoch only. A watch shows no features.
    changed.all = !entry.slots.empty();
    return changed;
}

// Cuts the native WAL of one chunk at its first invalid frame. Ordinary
// recovery calls bytes after an invalid frame damage. Here the frames after
// the applied position went out without a sync, in any order, and the log
// has them. The barrier after the redo syncs what is kept. Whether bytes were
// lost here.
[[nodiscard]] bool RepairTail(const std::filesystem::path& table, const StoreManifest& manifest, const Geometry& geometry,
    const ChunkCoord& coord) {
    const auto path = ChunkWalPath(table, geometry, coord);
    if (std::filesystem::symlink_status(path).type() == std::filesystem::file_type::not_found) return false;
    RequireNoPathLinks(table, path.lexically_relative(table));
    const auto bytes = LoadFile(path, kMaxWalFrameBytes * 4U);
    std::vector<std::uint8_t> payload(geometry.ChunkPayloadBytes(), 0U);
    std::vector<std::uint8_t> presence(ChunkPresenceBitmapBytes(geometry), 0U);
    ChunkVars vars;
    std::vector<WalFrameBoundary> frames;
    // Every frame is checked and none is applied: all are at or below this
    // revision.
    const auto replay = ReplayWal(bytes, geometry, coord, manifest.store_id, manifest.features,
        std::numeric_limits<std::uint64_t>::max(), geometry.layout().schema().version, &payload, &presence, &vars, &frames);
    if (!replay.replayable) {
        // The first sync of a WAL covers its header, so one that is all zero
        // belongs to a file that a power loss caught before that sync. The
        // log holds every frame of it, even if later blocks reached the disk.
        const auto header = std::span(bytes).first(std::min(bytes.size(), ChunkWalHeaderBytes(geometry.dims())));
        const bool unsynced = std::ranges::all_of(header, [](std::uint8_t byte) { return byte == 0U; });
        if (!replay.torn_creation && !unsynced) throw std::runtime_error("damaged WAL header: " + path.string());
        std::filesystem::remove(path);
        SyncDirectoryPath(path.parent_path());
        return true;
    }
    const auto end = frames.empty() ? ChunkWalHeaderBytes(geometry.dims()) : frames.back().end;
    if (end < bytes.size()) {
        LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "cut an unsynced WAL tail that the replication log holds",
            {{"path", path.string()}, {"bytes", std::to_string(bytes.size() - end)}});
        (void)ResizeWalPreservingLinks(path, end, true);
        SyncFilePath(path);
        SyncDirectoryPath(path.parent_path());
    }
    // The stopped process can have failed to sync these frames. Another sync
    // alone can then succeed without storing them. The same bytes in the same
    // place cannot harm the part that is durable.
    std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
    file.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(end));
    file.close();
    if (!file) throw std::runtime_error("failed to write the WAL again: " + path.string());
    return end < bytes.size();
}

std::size_t EntryOffset(const ReplicationDirectoryLog& log, std::uint64_t index) {
    return static_cast<std::size_t>(index - log.snapshot().entry.position.index - 1U);
}

}  // namespace

ReplicationWriteRefused::ReplicationWriteRefused(std::string_view reason, std::string leader, std::string endpoint)
    : std::runtime_error("the write was not applied: " + std::string(
          reason == "not_leader" ? "this member is not the leader"
          : reason == "stale_term" ? "the leadership changed since this session logged in"
          : reason == "no_quorum" ? "the group has no quorum for it now"
          : reason == "member_feature" ? "a member of the group cannot store it"
          : "managed replication has fenced writes")),
      reason_(reason), leader_(std::move(leader)), endpoint_(std::move(endpoint)) {}

StageCheck::StageCheck(const std::function<void()>& check) noexcept : previous_(std::exchange(stage_check, &check)) {}
StageCheck::~StageCheck() { stage_check = previous_; }

bool WriteGate::Enter(std::stop_token stop, std::optional<Clock::time_point> deadline) {
    std::unique_lock lock(mutex_);
    const auto ticket = next_++;
    queue_.push_back(ticket);
    const auto first = [&] { return queue_.front() == ticket; };
    const bool entered = deadline ? changed_.wait_until(lock, stop, *deadline, first) : changed_.wait(lock, stop, first);
    if (entered) return true;
    std::erase(queue_, ticket);
    changed_.notify_all();
    return false;
}

void WriteGate::Leave() noexcept {
    std::lock_guard lock(mutex_);
    queue_.pop_front();
    changed_.notify_all();
}

void WriteClaims::Enter(const std::shared_ptr<Request>& request) {
    for (const auto& item : request->chunks) queues_[item.first].push_back(request);
}

bool WriteClaims::Granted(const Request& request) const {
    return std::ranges::all_of(request.chunks, [&](const auto& item) {
        const auto queue = queues_.find(item.first);
        if (queue == queues_.end()) return false;
        for (const auto& earlier : queue->second) {
            if (earlier.get() == &request) return true;
            if (item.second || earlier->chunks.at(item.first)) return false;
        }
        return false;
    });
}

void WriteClaims::Leave(const Request& request, bool reads_only) noexcept {
    for (const auto& [key, writes] : request.chunks) {
        if (reads_only && writes) continue;
        const auto found = queues_.find(key);
        if (found == queues_.end()) continue;
        auto& queue = found->second;
        const auto own = std::ranges::find_if(queue, [&](const auto& item) { return item.get() == &request; });
        if (own == queue.end()) continue;
        for (auto later = std::next(own); later != queue.end(); ++later) (*later)->changed.notify_all();
        queue.erase(own);
        if (queue.empty()) queues_.erase(found);
    }
}

void WriteClaims::Discard() noexcept {
    for (const auto& item : queues_)
        for (const auto& request : item.second) {
            request->discarded = true;
            request->changed.notify_all();
        }
    queues_.clear();
}

ReplicationWrites::ReplicationWrites(TableCatalog& catalog, std::shared_ptr<ReplicationElection> election,
    ReplicationWriteOptions options, DirectoryLogPosition applied)
    : catalog_(catalog), election_(std::move(election)), options_(options), passed_(applied.index),
      passed_term_(applied.term), reached_(applied), terms_{applied}, cursor_(applied), applied_(applied.index),
      indexes_(std::make_unique<ReplicationIndexes>(catalog_, election_.get(), options_.index_idle)) {}

ReplicationWrites::~ReplicationWrites() { Stop(); }

DirectoryCopy::~DirectoryCopy() {
    std::error_code error;
    std::filesystem::remove_all(directory, error);
}

void ReplicationWrites::Start() {
    threads_.emplace_back([this](std::stop_token stop) { RunLog(std::move(stop)); });
    threads_.emplace_back([this](std::stop_token stop) { RunApply(std::move(stop)); });
    threads_.emplace_back([this](std::stop_token stop) { RunDurable(std::move(stop)); });
    threads_.emplace_back([this](std::stop_token stop) { RunBackground(std::move(stop)); });
    threads_.emplace_back([this](std::stop_token stop) { RunSlots(std::move(stop)); });
}

void ReplicationWrites::Stop() noexcept {
    if (std::exchange(stopped_, true)) return;
    {
        // The applying thread could begin a term after the end of the one below,
        // and the threads that stage entries would wait for one that nobody
        // applies any more.
        std::lock_guard lock(mutex_);
        stopping_ = true;
    }
    for (auto& thread : threads_) thread.request_stop();
    ReadWaits::Notify(reads_->Close("replication_fenced"));
    // The background thread can wait for an entry of its own.
    LoseLeadership("leader_changed");
    StopTableChange();
    // Their scans have pins, and no change waits for one any more.
    indexes_->Stop();
    threads_.clear();
    LoseLeadership("leader_changed");
    if (!AwaitTableChangeOrStop()) {
        // The applied position stays before it, so a restart makes it.
        std::lock_guard lock(mutex_);
        DropStoppedChangeLocked();
    }
    if (change_thread_.joinable()) change_thread_.join();
    {
        std::lock_guard lock(background_mutex_);
        copy_.reset();
    }
    if (Failed()) return;
    try {
        MakeAppliedDurable();
    } catch (const std::exception& error) {
        // The log still holds every entry since the last recorded position.
        LogMessage(LogLevel::kWarn, LogComponent::kRecovery,
            "the last replicated writes stay in the log for the next start", {{"error", error.what()}});
    }
}

// The statement of this thread that may change a definition.
class ReplicationWrites::DefinitionScope {
  public:
    explicit DefinitionScope(Turn& turn) noexcept : previous_(std::exchange(current, &turn)) {}
    ~DefinitionScope() { current = previous_; }
    DefinitionScope(const DefinitionScope&) = delete;
    DefinitionScope& operator=(const DefinitionScope&) = delete;
    static thread_local Turn* current;

  private:
    Turn* previous_;
};
thread_local ReplicationWrites::Turn* ReplicationWrites::DefinitionScope::current = nullptr;

ReplicationWrites::BackgroundScope::BackgroundScope() noexcept : previous_(std::exchange(background_writer, true)) {}
ReplicationWrites::BackgroundScope::~BackgroundScope() { background_writer = previous_; }

void ReplicationWrites::Refuse(std::string_view reason) const {
    if (background_writer) throw ReplicationWriteRefused(reason, {}, {});
    auto status = election_->Status();
    throw ReplicationWriteRefused(reason, std::move(status.leader), std::move(status.leader_endpoint));
}

void ReplicationWrites::RequireLeader(std::uint64_t session_term) const {
    if (Failed()) Refuse("replication_fenced");
    if (!background_writer) {
        if (const auto reason = election_->WriteFence(session_term); !reason.empty()) Refuse(reason);
    }
    std::unique_lock lock(mutex_);
    // A new leader first applies everything its log inherited.
    if (serving_term_ == session_term && session_term != 0U) return;
    lock.unlock();
    Refuse("no_quorum");
}

void ReplicationWrites::RefuseRead(std::string_view reason) const {
    // Only this reply names the leader. An installation holds the election's
    // lock while it switches files, and the others must not wait for that.
    if (reason != "not_leader") throw ReadRefused(reason, {}, {}, Applied());
    auto status = election_->Status();
    throw ReadRefused(reason, std::move(status.leader), std::move(status.leader_endpoint), Applied());
}

DirectoryLogPosition ReplicationWrites::Reached() const {
    std::lock_guard lock(mutex_);
    return reached_;
}

bool ReplicationWrites::InHistory(DirectoryLogPosition position) const {
    std::lock_guard lock(mutex_);
    const auto after = std::ranges::upper_bound(terms_, position.index, {}, &DirectoryLogPosition::index);
    // Terms never fall from one entry to the next.
    if (after == terms_.begin()) return position.term <= terms_.front().term;
    return std::prev(after)->term == position.term;
}

std::shared_ptr<ReadTicket> ReplicationWrites::StartRead(const ReadRequirement& requirement,
    std::function<void()> notify) {
    auto wait = std::make_shared<ReadWaits::Wait>();
    wait->notify = std::move(notify);
    if (requirement.position) {
        wait->key.first = requirement.position->entry.index;
    } else {
        const auto read = election_->RequestRead();
        if (!read.refusal.empty()) RefuseRead(read.refusal);
        wait->Ask(read);
    }
    return EnterWait(wait, requirement);
}

std::shared_ptr<ReadTicket> ReplicationWrites::EnterWait(const std::shared_ptr<ReadWaits::Wait>& wait,
    const ReadRequirement& requirement) {
    auto ticket = std::make_shared<ReadTicket>(reads_, wait, requirement);
    {
        std::lock_guard lock(mutex_);
        reads_->Enter(wait, Applied());
    }
    // The quorum can have answered before the wait was entered. What follows
    // this look wakes the applying thread. A wait for a position asks nothing.
    if (!ticket->done()) ConfirmReads();
    return ticket;
}

void ReplicationWrites::ConfirmReads() {
    if (!reads_->any()) return;
    const auto mark = reads_->Unconfirmed();
    if (mark == 0U) return;
    const auto progress = election_->Progress();
    // Read after the confirmation, so it covers every write that was
    // acknowledged before the round began.
    const auto committed = progress.leading ? election_->ReadIndex(progress.term) : std::nullopt;
    ReadWaits::Queue ended;
    {
        std::lock_guard lock(mutex_);
        ended = reads_->Confirm(mark, progress.leading ? progress.term : 0U, progress.reads, committed, Applied());
    }
    ReadWaits::Notify(ended);
}

void ReplicationWrites::FinishRead(const ReadTicket& ticket) {
    // An answer can be there that nobody has looked at yet.
    if (!ticket.done()) ConfirmReads();
    if (!ticket.done()) RefuseRead(ticket.Confirmed() ? "position_timeout" : "no_quorum");
    if (!ticket.refusal().empty()) RefuseRead(ticket.refusal());
    // The index alone says nothing about an entry that a later leader cut and
    // whose index it used again.
    if (ticket.position() && !InHistory(ticket.position()->entry)) RefuseRead("position_unknown");
}

void ReplicationWrites::ConfirmLeadership(std::uint64_t session_term) {
    // Background work answers nobody, and it must not ask the election.
    if (background_writer) return;
    if (stage_check != nullptr) (*stage_check)();
    const auto read = election_->RequestRead();
    if (!read.refusal.empty() || read.term != session_term) {
        RequireLeader(session_term);
        Refuse("stale_term");
    }
    // The same wait as that of AFTER LATEST, without its last part: what this
    // statement has read is in the tables already.
    auto wait = std::make_shared<ReadWaits::Wait>();
    wait->Ask(read);
    wait->leadership_only = true;
    const auto ticket = EnterWait(wait, {.position = {}, .within = options_.quorum_timeout});
    ticket->Await(StatementStopToken());
    if (!ticket->done()) ConfirmReads();
    if (ticket->done() && ticket->refusal().empty()) return;
    CheckStatementCancellation();
    if (ticket->done()) RequireLeader(session_term);
    Refuse("no_quorum");
}

std::size_t ReplicationWrites::Pending() const {
    std::lock_guard lock(mutex_);
    return pending_.size();
}

std::size_t ReplicationWrites::Undecided(std::uint64_t committed) const {
    std::lock_guard lock(mutex_);
    return static_cast<std::size_t>(std::distance(pending_.upper_bound(committed), pending_.end()));
}

std::uint64_t ReplicationWrites::ServingTerm() const {
    std::lock_guard lock(mutex_);
    return serving_term_;
}

void ReplicationWrites::AwaitRequest(const std::pair<std::string, std::string>& key, Clock::time_point deadline) {
    std::unique_lock lock(mutex_);
    if (requests_changed_.wait_until(lock, StatementStopToken(), deadline,
            [&] { return !pending_requests_.contains(key); })) return;
    lock.unlock();
    CheckStatementCancellation();
    throw TransactionConflictError(TxnConflictReason::kDuration,
        "the statement waited too long for the running commit with its ID; nothing was written by this statement");
}

std::optional<CommitGroupDecision> ReplicationWrites::Commit(std::vector<TxnGroupTable> tables,
    std::chrono::milliseconds remaining, const CommitRequestBinding* request, std::uint64_t session_term) {
    RequireLeader(session_term);
    NameOneRange(tables);
    const auto deadline = Clock::now() + std::min(remaining, options_.quorum_timeout);
    const auto finish_edits = [&](std::vector<TxnGroupTable>& changed, const CommitGroupDecision& decision) {
        for (auto& table : changed) {
            if (!table.edit) continue;
            table.edit->applied = true;
            for (const auto& version : decision.versions)
                if (version.table_epoch == table.store->store_id()) table.edit->revision = version.revision;
        }
    };
    if (request) {
        AwaitRequest({request->user, std::string(request->id.begin(), request->id.end())}, deadline);
        // The commit this one repeats can have been applied since the ID was
        // admitted.
        if (auto retained = catalog_.Requests().Retained(*request)) {
            finish_edits(tables, *retained);
            for (auto& table : tables)
                if (table.edit) table.edit->repeated = true;
            return retained;
        }
    }

    auto claims = std::make_shared<WriteClaims::Request>();
    for (const auto& table : tables) {
        const auto& epoch = table.store->store_id();
        for (const auto& coord : table.reads) claims->chunks.try_emplace(WriteClaims::Key{epoch, coord}, false);
        for (const auto& write : table.writes) claims->chunks[{epoch, write.coord}] = true;
        if (table.edit) claims->chunks[{epoch, table.edit->coord}] = true;
        if (!table.deltas) continue;
        for (const auto& [key, row] : table.deltas->rows()) {
            auto& writes = claims->chunks[{epoch, key.chunk}];
            writes = writes || row.action != TxnBlockAction::kObserve;
        }
    }
    ClaimHold hold{*this, claims};
    Claim(hold, session_term, deadline);

    ManagedCommit commit{.tables = std::move(tables), .deadline = Clock::now() + remaining, .request = request,
        .session_term = session_term, .claims = claims};
    ChunkStore::StageManagedCommit(*this, commit);
    if (!commit.pending) {
        hold.Release();
        ConfirmLeadership(session_term);
        return std::nullopt;
    }
    // The entry owns the claims now, whatever this statement does.
    hold.Pass();
    Await(*commit.pending);
    finish_edits(commit.tables, commit.decision);
    return std::move(commit.decision);
}

void ReplicationWrites::NameOneRange(std::vector<TxnGroupTable>& tables) {
    const TablePart* first = nullptr;
    bool plain = false;
    for (auto& table : tables) {
        const auto* const part = table.store->part();
        if (part == nullptr) {
            plain = true;
        } else {
            if (first == nullptr) first = part;
            if (part->range != first->range) plain = true;
            // The epoch finds the part again, whatever other ranges a member has.
            table.name = ParsePartName(table.store->data_dir().filename().string()).value().first;
        }
        if (first != nullptr && plain)
            throw TableArgumentError("cross_range",
                "a transaction uses one range or tables without a map; nothing was changed");
    }
}

void ReplicationWrites::ClaimHold::Release() noexcept {
    if (!std::exchange(active, false)) return;
    {
        std::lock_guard lock(owner.mutex_);
        owner.claims_.Leave(*request);
    }
    owner.EndPlanning();
}

void ReplicationWrites::ClaimHold::Pass() noexcept {
    active = false;
    owner.EndPlanning();
}

void ReplicationWrites::EndPlanning() noexcept {
    planning_.fetch_sub(1U);
    // Whoever waits set the flag before it read the number, so one of both sees the
    // other. A write without a handover takes no lock for this.
    if (!pausing_.load()) return;
    std::lock_guard lock(mutex_);
    room_.notify_all();
}

void ReplicationWrites::Claim(ClaimHold& hold, std::uint64_t session_term, Clock::time_point deadline) {
    const auto& claims = hold.request;
    std::unique_lock lock(mutex_);
    if (serving_term_ != session_term) {
        lock.unlock();
        Refuse("not_leader");
    }
    const auto stop = StatementStopToken();
#ifdef CHUNKDB_FAILPOINTS
    if (paused_ || ChangingLocked(*claims, {})) WaitTestHook::Notify(WaitTestHook::Point::kWritePause);
#endif
    // The caller has its tables, so no change of one begins after this.
    if (!room_.wait_until(lock, stop, deadline, [&] {
            return serving_term_ != session_term || (!paused_ && !ChangingLocked(*claims, {}) &&
                pending_.size() < kMaxPendingEntries && pending_bytes_ < kMaxPendingBytes);
        }) || serving_term_ != session_term) {
        const bool lost = serving_term_ != session_term;
        lock.unlock();
        CheckStatementCancellation();
        Refuse(lost ? "not_leader" : "no_quorum");
    }
    claims_.Enter(claims);
    hold.active = true;
    planning_.fetch_add(1U);
    const bool granted = claims->changed.wait_until(lock, stop, deadline,
        [&] { return claims->discarded || claims_.Granted(*claims); });
    if (granted && !claims->discarded) return;
    const bool lost = claims->discarded;
    lock.unlock();
    CheckStatementCancellation();
    Refuse(lost ? "not_leader" : "no_quorum");
}

bool ReplicationWrites::ChangingLocked(const WriteClaims::Request& claims, const std::set<StoreId>& tables) const {
    if (!change_) return false;
    const auto& scope = change_->scope;
    return std::ranges::any_of(claims.chunks, [&](const auto& claim) { return scope.Contains(claim.first.first); }) ||
        std::ranges::any_of(tables, [&](const StoreId& epoch) { return scope.Contains(epoch); });
}

void ReplicationWrites::ThrowUnknown(bool waiting, std::string_view reason) {
    throw ReplicationOutcomeUnknownError("write outcome unknown: " + std::string(
        waiting ? "no quorum confirmed it in time"
        : reason == "storage" ? "this member could not store or apply it and needs a restart"
        : "the group's leadership changed before it was confirmed") +
        "; read the data, or repeat a write that has an ID", waiting ? std::string_view("quorum_timeout") : reason);
}

void ReplicationWrites::Await(PendingWrite& pending) {
    std::unique_lock lock(mutex_);
    (void)pending.done.wait_for(lock, options_.quorum_timeout, [&] { return pending.state != PendingWrite::State::kWaiting; });
    const auto state = pending.state;
    const auto reason = pending.reason;
    lock.unlock();
    if (state != PendingWrite::State::kApplied) ThrowUnknown(state == PendingWrite::State::kWaiting, reason);
}

bool ReplicationWrites::TakesWrites(const RangeRecords& records, const TablePart& part) const {
    if (!records.cluster || records.cluster->group != catalog_.replication_group()->membership.group) return false;
    const auto range = records.ranges.find(part.range);
    return range != records.ranges.end() && range->second.writable();
}

bool ReplicationWrites::GivesRevisions(const ChunkStore& store) const {
    if (ServingTerm() == 0U) return false;
    const auto* const part = store.part();
    return part == nullptr || TakesWrites(*catalog_.ranges_->Records(), *part);
}

void ReplicationWrites::RefuseRange(const RangeRecords& records, const TablePart& part) const {
    throw RangeRoutes::Refusal(records, catalog_.replication_group()->membership.group, part.range, /*writes=*/true);
}

void ReplicationWrites::RequireQuietParts(std::span<const ChunkStore* const> stores) const {
    std::string checked;
    for (const auto* const store : stores) {
        const auto* const part = store->part();
        if (part == nullptr || part->map == checked) continue;
        RequireQuietMap(*ranges_.records, part->map);
        checked = part->map;
    }
}

FollowedRanges ReplicationWrites::StagedRanges() {
    const std::lock_guard order(order_mutex_);
    return ranges_;
}

bool ReplicationWrites::ChangeRanges(std::uint64_t session_term, const RangeStep& step) {
    RequireLeader(session_term);
    catalog_.RequireRangeParts();
    // It has no chunk to claim, but a handover counts it, and the log has limits.
    ClaimHold hold{*this, std::make_shared<WriteClaims::Request>()};
    Claim(hold, session_term, Clock::now() + options_.quorum_timeout);
    // Before the order mutex, under which no lock of the catalog is taken.
    const auto held = catalog_.HeldNow();
    std::shared_ptr<PendingWrite> pending;
    {
        const std::lock_guard order(order_mutex_);
        const auto& before = *ranges_.records;
        if (auto next = step(before)) {
            next = WithMapVersion(before, std::move(*next));
            RequireSameParts(before, *next);
            RequireHeldParts(before, *next, held);
            const auto entry = MakeRangeEntry(before, *next, &ranges_.digest);
            FollowedRanges staged{entry.after, std::make_shared<const RangeRecords>(std::move(*next))};
            pending = StagePayload(EncodeRangeEntry(entry), hold.request, std::nullopt, session_term, false, {}, staged.records);
            hold.Pass();
            ranges_ = std::move(staged);
        }
    }
    if (!pending) {
        hold.Release();
        ConfirmLeadership(session_term);
        return false;
    }
    Await(*pending);
    return true;
}

std::uint64_t ReplicationWrites::NextRevision(const ChunkStore& store, std::uint64_t count) {
    if (const auto* const part = store.part(); part != nullptr && !TakesWrites(*ranges_.records, *part))
        RefuseRange(*ranges_.records, *part);
    auto& next = next_revision_[store.store_id()];
    next = std::max(next, store.ManagedRevisionFloor());
    if (next >= std::numeric_limits<std::uint64_t>::max() - count) throw std::overflow_error("chunk version clock exhausted");
    return std::exchange(next, next + count);
}

void ReplicationWrites::Stage(ManagedCommit& commit, const WriteEntry& entry) {
    // Under the order mutex, with the chunks of the commit locked.
    auto written = entry.tables.begin();
    for (const auto& table : commit.tables) {
        if (!table.writer) continue;
        // Another range has the chunks outside this box, and perhaps another group.
        const auto* const part = table.store->part();
        const auto& chunks = (written++)->chunks;
        if (part != nullptr && !std::ranges::all_of(chunks,
                [&](const WriteEntryChunk& chunk) { return part->box.Contains(chunk.coord); }))
            throw TableArgumentError("cross_range", "the write has a chunk outside range " + std::to_string(part->range) +
                "; nothing was changed");
    }
    auto& decision = commit.decision;
    decision.directory_id = catalog_.commit_owner_context_->scope().directory_id;
    decision.id = NewStoreId();
    decision.durability = CommitGroupDurability::kSynced;
    decision.txn = entry.txn;
    decision.created_ms = entry.created_ms;
    decision.request = entry.request;
    for (const auto& table : entry.tables) decision.versions.push_back({table.epoch, table.revision, table.name});
    if (decision.request) catalog_.Requests().RequireRoom(decision);

    std::vector<std::uint8_t> payload;
    try {
        payload = EncodeWriteEntry(entry);
    } catch (const std::invalid_argument& error) {
        throw TableArgumentError("entry_too_large", error.what());
    }
    commit.pending = StagePayload(std::move(payload), commit.claims, entry.request, commit.session_term);
}

std::shared_ptr<PendingWrite> ReplicationWrites::StagePayload(std::vector<std::uint8_t> payload,
    std::shared_ptr<WriteClaims::Request> claims, const std::optional<CommitRequestBinding>& request,
    std::uint64_t session_term, bool exclusive, std::set<StoreId> tables, std::shared_ptr<const RangeRecords> ranges) {
    auto pending = std::make_shared<PendingWrite>();
    pending->claims = std::move(claims);
    pending->bytes = payload.size();
    pending->exclusive = exclusive;
    pending->tables = std::move(tables);
    if (request) pending->request.emplace(request->user, std::string(request->id.begin(), request->id.end()));

    if (stage_check != nullptr) (*stage_check)();
    // From here a stop cannot say "not applied".
    EnterStatementDecision();
    std::unique_lock lock(mutex_);
    std::string_view reason = "not_leader";
    if (serving_term_ == session_term) {
        // Such an entry could stop every member, so the last step looks again.
        if (!exclusive && ChangingLocked(*pending->claims, pending->tables))
            throw std::logic_error("a write was planned during a change of its table; it was not applied");
        // Allocated first, so that a staged entry always has its waiter.
        const auto slot = pending_.try_emplace(std::numeric_limits<std::uint64_t>::max(), pending).first;
        if (pending->request) pending_requests_.insert(*pending->request);
        try {
            reason = election_->StageWrite(session_term, std::move(payload), pending->position, std::move(ranges));
        } catch (const std::exception&) {
            pending_.erase(slot);
            if (pending->request) pending_requests_.erase(*pending->request);
            throw;
        }
        auto node = pending_.extract(slot);
        if (reason.empty()) {
            node.key() = pending->position.index;
            pending_.insert(std::move(node));
            pending_bytes_ += pending->bytes;
            // The entry has its place: writers of chunks this commit only
            // read may follow it.
            claims_.Leave(*pending->claims, /*reads_only=*/true);
            return pending;
        }
        if (pending->request) pending_requests_.erase(*pending->request);
    }
    lock.unlock();
    Refuse(reason);
}

void ReplicationWrites::Finish(PendingWrite& pending, PendingWrite::State state, std::string_view reason) noexcept {
    // A statement whose turn has come runs to its end: the entry is committed.
    if (pending.state != PendingWrite::State::kTurn) {
        pending.state = state;
        pending.reason = reason;
    }
    pending.done.notify_all();
    pending_bytes_ -= pending.bytes;
    room_.notify_all();
    if (pending.request) {
        pending_requests_.erase(*pending.request);
        requests_changed_.notify_all();
    }
}

void ReplicationWrites::LoseLeadership(std::string_view reason) noexcept {
    {
        std::lock_guard lock(mutex_);
        serving_term_ = 0U;
        serving_now_.store(0U, std::memory_order_release);
        paused_ = false;
        pausing_.store(false);
        for (auto& item : pending_) Finish(*item.second, PendingWrite::State::kUnknown, reason);
        pending_.clear();
        claims_.Discard();
        room_.notify_all();
        emptied_.clear();
        sweep_ = false;
        unswept_.clear();
        // Its background thread drops the copy, which can have many files.
        std::lock_guard background(background_mutex_);
        copy_stop_.request_stop();
        background_changed_.notify_all();
    }
    // A statement that begins to build an index now sees the term first.
    indexes_->LoseLeadership();
    std::lock_guard lock(slots_mutex_);
    ++slot_rounds_;
    slots_moved_.notify_all();
}

bool ReplicationWrites::OpenSequence(std::uint64_t term) {
    std::scoped_lock lock(order_mutex_, mutex_);
    if (stopping_) return false;
    // An earlier leader can have left empty chunks behind.
    sweep_ = true;
    // A cut entry's numbers may be used again: no reader, feed or reply ever
    // carried them.
    next_revision_.clear();
    next_txn_ = catalog_.last_txn_.load() + 1U;
    // Every entry before this term is applied here.
    ranges_ = catalog_.ranges_->Followed();
    serving_term_ = term;
    serving_now_.store(term, std::memory_order_release);
    std::lock_guard background(background_mutex_);
    collect_ = true;
    background_changed_.notify_all();
    return true;
}

void ReplicationWrites::Fail(const std::exception& error) noexcept {
    failed_.store(true, std::memory_order_release);
    election_->Fence();
    LoseLeadership("storage");
    {
        std::lock_guard lock(dirty_mutex_);
        durable_changed_.notify_all();
    }
    ReadWaits::Notify(reads_->Close("replication_fenced"));
    try {
        LogMessage(LogLevel::kError, LogComponent::kRecovery,
            "a replicated write could not be stored or applied; this member is fenced until a restart",
            {{"applied_index", std::to_string(Applied())}, {"error", error.what()}});
    } catch (const std::exception&) {
        // The fence is in force; only the message is missing.
    }
}

void ReplicationWrites::ApplyEntry(TableCatalog& catalog, const WriteEntry& entry, bool redo,
    std::vector<WriteClaims::Key>* emptied) {
    std::vector<Table::Lease> leases;
    std::vector<ChunkStore*> stores;
    leases.reserve(entry.tables.size());
    stores.reserve(entry.tables.size());
    for (const auto& table : entry.tables) {
        if (table.chunks.empty()) {
            stores.push_back(nullptr);
            continue;
        }
        const auto found = FindTable(catalog, table.name, table.epoch);
        if (!found) throw std::runtime_error("a replicated write names the unknown table '" + table.name + "'");
        auto lease = found->AcquireForApply();
        if (!lease) throw std::runtime_error("table '" + table.name + "' closed under a replicated write");
        stores.push_back(&lease->store());
        leases.push_back(std::move(*lease));
    }
    ChunkStore::ApplyManagedCommit(stores, entry, redo, emptied);
    if (entry.request) {
        CommitGroupDecision decision;
        decision.directory_id = catalog.commit_owner_context_->scope().directory_id;
        decision.id = NewStoreId();
        decision.durability = CommitGroupDurability::kSynced;
        decision.txn = entry.txn;
        decision.created_ms = entry.created_ms;
        decision.request = entry.request;
        for (const auto& table : entry.tables) decision.versions.push_back({table.epoch, table.revision, table.name});
        catalog.Requests().Retain(decision);
    }
    if (entry.txn > catalog.last_txn_.load()) catalog.last_txn_.store(entry.txn);
}

void ReplicationWrites::ApplyCollection(TableCatalog& catalog, const MaintenanceEntry& entry) {
    const auto table = FindTable(catalog, entry.name, entry.epoch);
    if (!table) throw std::runtime_error("a replicated collection names the unknown table '" + entry.name + "'");
    for (;;) {
        {
            auto lease = table->AcquireForApply();
            if (!lease) throw std::runtime_error("table '" + entry.name + "' closed under a replicated collection");
            if (lease->store().ApplyManagedCollection(entry)) return;
        }
        // A copy of the directory owns the files until it has linked them. It
        // can wait for this table's leases, so this wait holds none.
        table->AwaitBackupFiles();
    }
}

void ReplicationWrites::ApplySlotProgress(TableCatalog& catalog, const SlotProgressEntry& entry) {
    for (const auto& moved : entry.tables) {
        const auto table = FindTable(catalog, moved.name, moved.epoch);
        if (!table) throw std::runtime_error("replicated slot positions name the unknown table '" + moved.name + "'");
        const auto lease = table->AcquireForApply();
        if (!lease) throw std::runtime_error("table '" + moved.name + "' closed under replicated slot positions");
        std::vector<FeedSlotDecision> decisions;
        decisions.reserve(moved.positions.size());
        for (const auto& at : moved.positions) {
            FeedSlotDecision decision;
            decision.name = at.slot;
            if (at.partition != kWholeSlot) decision.partition = at.partition;
            decision.position = at.position;
            decision.lost = at.lost;
            decisions.push_back(std::move(decision));
        }
        // The clock is above every revision of the entries before this one.
        auto& store = lease->store();
        store.feed_slots_->ApplyProgress(store.version_clock_.load(std::memory_order_seq_cst) - 1U, decisions);
    }
}

void ReplicationWrites::NoteSlotAck() noexcept {
    if (acks_waiting_.exchange(true)) return;
    std::lock_guard lock(slots_mutex_);
    acks_arrived_.notify_all();
}

ReplicationWrites::WritePause::WritePause(ReplicationWrites& owner, std::uint64_t term) : owner_(owner) {
    std::lock_guard lock(owner_.mutex_);
    if (owner_.serving_term_ != term) return;
    active_ = true;
    owner_.paused_ = true;
    owner_.pausing_.store(true);
}

void ReplicationWrites::WritePause::End() noexcept {
    if (!std::exchange(active_, false)) return;
    std::lock_guard lock(owner_.mutex_);
    owner_.paused_ = false;
    owner_.pausing_.store(false);
    owner_.room_.notify_all();
}

bool ReplicationWrites::AwaitQuiet(std::uint64_t term, Clock::time_point deadline, std::stop_token stop) {
    std::unique_lock lock(mutex_);
    const bool quiet = room_.wait_until(lock, std::move(stop), deadline, [&] {
        return serving_term_ != term || (planning_.load() == 0U && pending_.empty());
    });
    return quiet && serving_term_ == term;
}

HandoverResult ReplicationWrites::HandOver(const HandoverRequest& request, std::stop_token stop) {
    constexpr std::string_view kFailedReason = "transfer_failed";
    RequireLeader(request.term);
    const auto deadline = Clock::now() + request.time.value_or(options_.handover_time);
    // The statement can only be cancelled before another member is asked.
    std::stop_source either;
    const auto forward = [&] { (void)either.request_stop(); };
    const std::stop_callback statement(StatementStopToken(), forward);
    const std::stop_callback other(stop, forward);
    const auto ended = either.get_token();
    const auto fail = [](std::string_view reason, std::string_view detail) {
        HandoverResult failed;
        failed.reason = reason;
        failed.detail = detail;
        return failed;
    };
    const auto refuse = [&](std::string_view reason) {
        if (reason == "unknown_member") return fail(reason, "the group has no member with this ID");
        if (reason == "invalid_membership") return fail(reason, "this member has no vote, so it cannot lead");
        if (reason == "membership_pending") return fail(reason, "a change of the members is not complete yet");
        if (reason == kFailedReason)
            return fail(reason, request.target ? "the member is away or too far behind; this member still leads"
                : "no other voter is connected and close behind; this member still leads");
        Refuse(reason);
    };

    std::vector<MemberIdentity> tried;
    // Answers a request that cannot succeed before this waits for anything. The members
    // may change while it waits, and another handover may run.
    const auto first = election_->ChooseSuccessor(request.term, request.target, tried, request.leaves);
    if (first.self) {
        // A repeat of a transfer that succeeded. An old leader must not say so.
        ConfirmLeadership(request.term);
        HandoverResult own;
        own.state = HandoverResult::State::kMoved;
        own.leader = first.member;
        own.endpoint = first.endpoint;
        own.term = request.term;
        return own;
    }
    if (!first.refusal.empty()) return refuse(first.refusal);
    if (!exclusive_.Enter(ended, deadline)) {
        CheckStatementCancellation();
        return fail(kFailedReason,
            "a change of a table or a copy of the directory did not end in time; this member still leads");
    }
    // Also for the only handover at a time.
    const WriteGate::Hold exclusive(exclusive_);
    if (ServingTerm() != request.term) Refuse("not_leader");
    struct End {
        ReplicationElection& election;
        ~End() { election.EndHandover(); }
    };
    const End end{*election_};
    // No change of a whole table comes after this entry.
    const auto settled = election_->Status().last.index;
    std::string_view detail;
    for (;;) {
        const auto next = election_->BeginHandover(request.term, request.target, tried, request.leaves, settled);
        if (next.refusal == kFailedReason && !tried.empty()) return fail(kFailedReason, detail);
        if (!next.refusal.empty()) return refuse(next.refusal);
        // One that changes a table for long leaves time for the others.
        const auto now = Clock::now();
        const auto part = now + (deadline - now) / static_cast<Clock::rep>(next.others + 1U);
        if (auto result = TrySuccessor(request, settled, part, deadline, ended, stop, detail)) return std::move(*result);
        tried.push_back(next.identity);
    }
}

std::optional<HandoverResult> ReplicationWrites::TrySuccessor(const HandoverRequest& request, std::uint64_t settled,
    Clock::time_point part, Clock::time_point deadline, const std::stop_token& ended, const std::stop_token& stop,
    std::string_view& detail) {
    using State = ElectionHandover::State;
    const auto term = request.term;
    // A statement that was cancelled and a term that is over have their own answer.
    const auto gave_up = [&](std::string_view reason) {
        CheckStatementCancellation();
        if (ServingTerm() != term) Refuse(Failed() ? "replication_fenced" : "not_leader");
        detail = reason;
        return std::optional<HandoverResult>();
    };
    // Writes go on during this wait. A change of a table that still runs there would
    // keep the next leader from taking any.
    if (!election_->AwaitSuccessor(settled, part, ended))
        return gave_up("the other member did not catch up in time; this member still leads");

    WritePause pause(*this, term);
    const auto limit = std::min(deadline, Clock::now() + options_.handover_pause);
    WriteGate::Hold stage;
    const bool quiet = [&] {
        if (!AwaitQuiet(term, limit, ended) || !slot_stage_.Enter(ended, limit)) return false;
        stage = WriteGate::Hold(slot_stage_);
        // A consumer that never rests gets a few changes again, as after every change of
        // the leader. It must not hold up the writers for that.
        const auto enough = Clock::now() + (limit - Clock::now()) / 2;
        try {
            while (StageSlots(/*check_limits=*/false, limit) && Clock::now() < enough) {}
        } catch (const ReplicationWriteRefused&) {
            // Without the names, as for background work. The answer below has them.
            return false;
        }
        return AwaitQuiet(term, limit, ended);
    }();
    if (!quiet) return gave_up("the writes on their way did not end in time; this member still leads");

    // From here a stop cannot say that nothing happened.
    EnterStatementDecision();
    election_->AskSuccessor();
    auto seen = election_->AwaitHandover(State::kWaiting, limit, stop);
    if ((seen.state == State::kWaiting || seen.state == State::kSilent) && !seen.asked && election_->CancelHandover()) {
        detail = "the other member did not get the end of the log in time; this member still leads";
        return std::nullopt;
    }
    if (seen.state == State::kWaiting || !seen.asked) {
        // The question is out. A write that began before the answer could end with an
        // unknown outcome, so the pause lasts until then or until the connection ends.
        const auto answer = Clock::now() + kReplicationAnswerTime + kReplicationHeartbeat;
        seen = election_->AwaitHandover(State::kWaiting, request.stops ? deadline : std::max(deadline, answer), stop);
    }
    if (seen.state == State::kWaiting || seen.state == State::kRefused || seen.state == State::kSilent) pause.End();
    else pause.LeaveToTerm();
    stage.Release();
    // The answer, or a new term, can still come.
    while (seen.state == State::kWaiting || seen.state == State::kSilent || seen.state == State::kOpen) {
        auto next = election_->AwaitHandover(seen.state, deadline, stop);
        if (next.state == seen.state) break;
        seen = std::move(next);
    }
    HandoverResult result;
    switch (seen.state) {
        case State::kRefused:
            detail = "the other member stops or changes a table and did not take over; this member still leads";
            return std::nullopt;
        case State::kKept:
            result.reason = "transfer_failed";
            result.detail = "the other member lost the election; this member leads again";
            return result;
        case State::kMoved:
            // The group took this member out before it heard who leads.
            if (seen.leader.empty()) break;
            result.state = HandoverResult::State::kMoved;
            result.leader = std::move(seen.leader);
            result.endpoint = std::move(seen.leader_endpoint);
            result.term = seen.term;
            return result;
        case State::kWaiting:
        case State::kSilent:
        case State::kOpen:
            break;
    }
    // Without the question this leader lost its quorum.
    if (seen.state == State::kOpen && !seen.asked) Refuse("no_quorum");
    result.state = HandoverResult::State::kUnknown;
    return result;
}

bool ReplicationWrites::LeadershipMoved(std::uint64_t term) const {
    const auto status = election_->Status();
    if (status.role == "removed") return true;
    return status.role != "leader" && status.role != "candidate" && status.state.term > term &&
        status.committed.term == status.state.term;
}

void ReplicationWrites::LeaveLeadership(std::chrono::milliseconds limit, std::stop_token stop) noexcept {
    const auto began = Clock::now();
    const auto deadline = began + limit;
    const auto spent = [&] {
        return std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - began).count());
    };
    const auto stays = [&](std::string_view why) {
        LogMessage(LogLevel::kWarn, LogComponent::kServer,
            "the leader stops without a handover; the others elect a leader after its last heartbeat",
            {{"reason", std::string(why)}, {"duration_ms", spent()}});
    };
    const auto moved = [&](const std::string& leader, std::uint64_t term) {
        LogMessage(LogLevel::kInfo, LogComponent::kServer, "another member leads, so this one can stop",
            {{"leader_id", leader}, {"term", std::to_string(term)}, {"duration_ms", spent()}});
    };
    // A transfer by a statement can have been first, or the answer came at the end.
    const auto stays_unless_moved = [&](std::uint64_t term, std::string_view why) {
        if (!LeadershipMoved(term)) return stays(why);
        const auto status = election_->Status();
        moved(status.leader, status.state.term);
    };
    std::uint64_t term = 0U;
    try {
        election_->StopCampaigning();
        const auto over = [&] { return stop.stop_requested() || Clock::now() >= deadline; };
        auto progress = election_->Progress();
        // It can have won just now and still apply what its log inherited. The
        // applying thread opens the term after a progress, so this looks again soon.
        while (!Failed() && progress.enabled && progress.leading && !Serves(progress.term) && !over())
            progress = election_->WaitForProgress(progress, std::min(deadline, Clock::now() + std::chrono::milliseconds(10)), stop);
        if (Failed() || !progress.enabled || !progress.leading) return;
        LogMessage(LogLevel::kInfo, LogComponent::kServer, "this leader hands over before it stops",
            {{"term", std::to_string(progress.term)}, {"limit_ms", std::to_string(limit.count())}});
        HandoverRequest request;
        request.term = term = progress.term;
        request.leaves = request.stops = true;
        HandoverResult result;
        for (;;) {
            request.time = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
            result = HandOver(request, stop);
            // A change of the members ends with a commit.
            if (result.reason != "membership_pending" || over()) break;
            progress = election_->WaitForProgress(progress, deadline, stop);
        }
        if (result.state == HandoverResult::State::kFailed) return stays_unless_moved(term, result.detail);
        if (result.state == HandoverResult::State::kUnknown)
            return stays_unless_moved(term, "no other member was elected in time");
        moved(result.leader, result.term);
    } catch (const std::exception& error) {
        stays_unless_moved(term, error.what());
    }
}

bool ReplicationWrites::YieldLeadership(std::stop_token stop) {
    const auto term = ServingTerm();
    if (term == 0U || !election_->WantsSuccessor()) return false;
    HandoverRequest request;
    request.term = term;
    request.leaves = true;
    const auto result = HandOver(request, std::move(stop));
    // The group can have taken this member out before it heard who leads.
    if (result.state != HandoverResult::State::kMoved && !LeadershipMoved(term)) {
        LogMessage(LogLevel::kWarn, LogComponent::kServer,
            "this leader loses its vote and did not hand over yet", {{"reason",
                result.state == HandoverResult::State::kUnknown ? "no other member was elected in time" : std::string(result.detail)}});
        return false;
    }
    LogMessage(LogLevel::kInfo, LogComponent::kServer, "another member leads, because this one loses its vote",
        {{"leader_id", result.leader}, {"term", std::to_string(result.term)}});
    return true;
}

bool ReplicationWrites::StageSlotProgress(bool check_limits) {
    if (!slot_stage_.Enter({}, Clock::now())) {
        // A handover takes them, and this thread looks again after it.
        acks_waiting_.store(true);
        return false;
    }
    const WriteGate::Hold stage(slot_stage_);
    return StageSlots(check_limits);
}

bool ReplicationWrites::StageSlots(bool check_limits, std::optional<Clock::time_point> deadline) {
    // It holds leases, as a statement does, and no gate of an installation.
    const BackgroundScope background;
    // Before the positions are read, so that a later acknowledgement counts for
    // the next entry.
    acks_waiting_.store(false);
    const auto term = ServingTerm();
    if (term == 0U) return false;
    std::vector<std::shared_ptr<Table>> tables;
    {
        std::shared_lock lock(catalog_.tables_mutex_);
        for (const auto& [_, table] : catalog_.tables_) tables.push_back(table);
    }
    std::ranges::sort(tables, {}, [](const auto& table) { return table->store_id(); });

    struct Moving {
        std::size_t table = 0U;
        SlotProgress at{};
        [[nodiscard]] auto key() const { return std::tie(table, at.slot, at.partition); }
    };
    std::vector<Moving> moving;
    std::map<std::size_t, Table::Lease> leases;
    bool later = false;
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        auto lease = tables[i]->TryAcquire();
        if (!lease) {
            later = true;
            continue;
        }
        {
            // Its change has not ended for the log yet.
            std::lock_guard lock(mutex_);
            if (ChangingLocked({}, {tables[i]->store_id()})) {
                later = true;
                continue;
            }
        }
        auto& store = lease->store();
        // A table that stopped after a failed sync has its own report.
        if (!store.feed_slots_active_.load(std::memory_order_acquire) ||
                store.durability_poisoned_.load(std::memory_order_acquire)) continue;
        auto decisions = store.feed_slots_->DecideProgress(term, check_limits);
        std::set<std::string> lost;
        for (const auto& decision : decisions)
            if (decision.lost) lost.insert(decision.name);
        for (auto& decision : decisions) {
            // A lost slot has no position any more.
            if (!decision.lost && lost.contains(decision.name)) continue;
            auto& added = moving.emplace_back();
            added.table = i;
            added.at.slot = std::move(decision.name);
            added.at.partition = decision.partition.value_or(kWholeSlot);
            added.at.lost = decision.lost;
            added.at.position = decision.lost ? 0U : decision.position;
        }
        // Until the entry is applied, no statement can close the table, create a
        // slot of the same name or wait for its own turn behind this entry.
        if (!decisions.empty()) leases.emplace(i, std::move(*lease));
    }
    if (later) acks_waiting_.store(true);
    if (moving.empty()) return false;

    std::ranges::sort(moving, [](const Moving& a, const Moving& b) { return a.key() < b.key(); });
    std::size_t start = 0U;
    if (slot_cursor_) {
        const auto after = std::ranges::find_if(moving, [&](const Moving& item) {
            return std::tie(tables[item.table]->store_id(), item.at.slot, item.at.partition) >
                std::tie(std::get<0>(*slot_cursor_), std::get<1>(*slot_cursor_), std::get<2>(*slot_cursor_));
        });
        start = after == moving.end() ? 0U : static_cast<std::size_t>(after - moving.begin());
    }
    slot_cursor_.reset();
    std::vector<std::size_t> chosen;
    std::set<StoreId> epochs;
    std::size_t bytes = kSlotProgressHeaderBytes;
    for (std::size_t n = 0U; n < moving.size(); ++n) {
        const auto at = (start + n) % moving.size();
        const auto& item = moving[at];
        const auto& epoch = tables[item.table]->store_id();
        const auto needed = SlotProgressBytes(item.at) +
            (epochs.contains(epoch) ? 0U : SlotProgressTableBytes(tables[item.table]->name()));
        if (bytes + needed > kMaxSlotProgressBytes) {
            const auto& last = moving[chosen.back()];
            slot_cursor_.emplace(tables[last.table]->store_id(), last.at.slot, last.at.partition);
            acks_waiting_.store(true);
            break;
        }
        bytes += needed;
        epochs.insert(epoch);
        chosen.push_back(at);
    }
    std::ranges::sort(chosen);
    SlotProgressEntry entry;
    std::map<std::size_t, Table::Lease> held;
    for (const auto at : chosen) {
        auto& item = moving[at];
        if (auto lease = leases.extract(item.table)) {
            auto& table = entry.tables.emplace_back();
            table.epoch = tables[item.table]->store_id();
            table.name = tables[item.table]->name();
            held.insert(std::move(lease));
        }
        entry.tables.back().positions.push_back(std::move(item.at));
    }
    leases.clear();
    std::shared_ptr<PendingWrite> pending;
    {
        auto payload = EncodeSlotProgressEntry(entry);
        std::lock_guard order(order_mutex_);
        pending = StagePayload(std::move(payload), std::make_shared<WriteClaims::Request>(), std::nullopt, term,
            /*exclusive=*/false, std::move(epochs));
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_SLOTS_AFTER_STAGE_ONCE");
    std::unique_lock lock(mutex_);
    const auto decided = [&] { return pending->state != PendingWrite::State::kWaiting; };
    if (deadline) {
        // The caller waits for every entry anyway. A statement on one of the tables
        // still finds this one undecided.
        (void)pending->done.wait_until(lock, *deadline, decided);
        return true;
    }
    if (!pending->done.wait_for(lock, options_.quorum_timeout, decided)) {
        // Without a quorum the tables open for statements again, as after a write
        // that stopped waiting. The positions stay in this one entry.
        lock.unlock();
        held.clear();
        lock.lock();
        pending->done.wait(lock, decided);
    }
    return true;
}

void ReplicationWrites::AwaitSlotProgress(std::uint64_t term, const std::function<bool()>& reached,
    std::stop_token server_stop) {
    std::stop_source either;
    const auto forward = [&] { (void)either.request_stop(); };
    const std::stop_callback statement(StatementStopToken(), forward);
    const std::stop_callback server(std::move(server_stop), forward);
    const auto stop = either.get_token();
    const auto deadline = Clock::now() + options_.quorum_timeout;
    for (;;) {
        std::uint64_t seen = 0U;
        {
            std::lock_guard lock(slots_mutex_);
            seen = slot_rounds_;
        }
        if (reached()) return;
        // The consumer goes on at the next leader, which this names if it is known.
        if (!Serves(term)) Refuse(Failed() ? "replication_fenced" : "not_leader");
        std::unique_lock lock(slots_mutex_);
        const bool moved = slots_moved_.wait_until(lock, stop, deadline, [&] { return slot_rounds_ != seen; });
        lock.unlock();
        if (moved) continue;
        CheckStatementCancellation();
        Refuse("no_quorum");
    }
}

void ReplicationWrites::ApplyCompaction(TableCatalog& catalog, const MaintenanceEntry& entry, const Mark& mark) {
    const auto table = FindTable(catalog, entry.name, entry.epoch);
    if (!table) throw std::runtime_error("a replicated compaction names the unknown table '" + entry.name + "'");
    (void)catalog.CompactTableTombstones(table, entry.before, entry.revision, [&](ChunkStore&, std::uint64_t) {
        mark();
        return std::pair(entry.before, entry.revision);
    });
}

void ReplicationWrites::ApplyRanges(TableCatalog& catalog, const DirectoryLogEntry& entry) {
    auto& ranges = *catalog.ranges_;
    if (ranges.applied().index >= entry.position.index) return;
    const auto before = ranges.Followed();
    const auto change = DecodeRangeEntry(entry.payload);
    const auto after = std::make_shared<const RangeRecords>(ApplyRangeEntry(*before.records, change, &before.digest));
    RequireSameParts(*before.records, *after);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_RANGES_BEFORE_FILE_ONCE");
    ranges.Write({change.after, after}, entry.position);
    ranges.Publish();
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_RANGES_AFTER_FILE_ONCE");
}

bool ReplicationWrites::ApplyDefinition(TableCatalog& catalog, const ChangeEntry& entry, DirectoryLogPosition position,
    const Mark& mark, std::stop_token stop) {
    struct Applying {
        explicit Applying(const AppliedDefinition& value) noexcept { applying_definition = &value; }
        ~Applying() { applying_definition = nullptr; }
        Applying(const Applying&) = delete;
        Applying& operator=(const Applying&) = delete;
    };
    const AppliedDefinition applied{entry, position, mark};
    const Applying scope(applied);
    return catalog.ApplyReplicatedDefinition(entry, std::move(stop));
}

bool ReplicationWrites::ApplyingDefinition() noexcept { return applying_definition != nullptr; }

DirectoryLogPosition ReplicationWrites::DecidedPosition() {
    if (applying_definition) return applying_definition->position;
    if (!DefinitionScope::current || !DefinitionScope::current->taken())
        throw std::logic_error("no definition is decided in this thread");
    return DefinitionScope::current->position();
}

ChangeEntry ReplicationWrites::DecideDefinition(std::span<const ChunkStore* const> stores, ChangeEntry entry,
    std::shared_ptr<const RangeRecords> ranges) {
    return Decide(stores, std::move(entry), [&](ReplicationWrites& owner, ChangeEntry& decided) -> FollowedRanges {
        if (decided.ranges.has_value() != (ranges != nullptr))
            throw std::logic_error("an entry changes ranges without the records that it was made from");
        if (!decided.ranges) {
            if (std::ranges::any_of(decided.tables, [](const ChangeTable& table) { return ParsePartName(table.name).has_value(); }))
                throw std::logic_error("a part of a sharded table changes only with its table");
            if (std::ranges::any_of(decided.slots, [](const ChangeSlot& slot) { return slot.action != ChangeSlot::Action::kOwner; }) &&
                std::ranges::any_of(stores, [](const ChunkStore* store) { return store->part() != nullptr; }))
                throw std::logic_error("a slot of a sharded table comes and goes only with its table");
            owner.RequireQuietParts(stores);
            return {};
        }
        // The parts were planned for these records.
        if (owner.ranges_.digest != decided.ranges->before)
            throw TableArgumentError("range_busy",
                "the ranges of this group changed meanwhile; nothing was changed, so try again");
        return {decided.ranges->after, ranges};
    });
}

ChangeEntry ReplicationWrites::DecideSharedDefinition(std::span<const ChunkStore* const> stores, ChangeEntry entry,
    const RangeStep& step) {
    return Decide(stores, std::move(entry), [&](ReplicationWrites& owner, ChangeEntry& decided) -> FollowedRanges {
        const auto& before = owner.ranges_;
        const auto next = std::make_shared<const RangeRecords>(WithMapVersion(*before.records, step(*before.records).value()));
        decided.ranges = MakeRangeEntry(*before.records, *next, &before.digest);
        RequireDecidedParts(*before.records, *next, decided.tables);
        return {decided.ranges->after, next};
    });
}

ChangeEntry ReplicationWrites::Decide(std::span<const ChunkStore* const> stores, ChangeEntry entry,
    const RangeFollower& follow) {
    if (applying_definition) {
        applying_definition->mark();
        return applying_definition->entry;
    }
    if (!DefinitionScope::current) throw std::logic_error("a managed table changes only through the replication log");
    auto& turn = *DefinitionScope::current;
    entry.created_ms = UnixMillisNow();
    entry.user = std::string(CurrentWriteUser());
    FollowedRanges next;
    turn.Take(ScopeOf(entry), [&] {
        next = follow(turn.owner(), entry);
        for (auto& slot : entry.slots) {
            if (slot.action != ChangeSlot::Action::kCreate) continue;
            const auto store = std::ranges::find_if(stores,
                [&](const ChunkStore* candidate) { return candidate->store_id() == slot.epoch; });
            if (store == stores.end()) throw std::logic_error("a new slot takes its position from its store");
            // Above every acknowledgement that an earlier slot of the name got.
            slot.position = turn.owner().NextRevision(**store);
        }
        // After the slots of the table, because its feed carries the new columns at
        // the last revision that the table then has.
        for (auto& table : entry.tables) {
            if (table.action != ChangeTable::Action::kAlter) continue;
            const auto store = std::ranges::find_if(stores,
                [&](const ChunkStore* candidate) { return candidate->store_id() == table.epoch; });
            if (store == stores.end()) throw std::logic_error("an altered table takes its revision from its store");
            // A replication watch sends each schema version at a revision of its own.
            const auto count = std::max<std::uint64_t>(table.schema_after - table.schema_before, 1U);
            table.revision = turn.owner().NextRevision(**store, count) + count - 1U;
        }
        try {
            return EncodeChangeEntry(entry);
        } catch (const std::invalid_argument& error) {
            throw TableArgumentError("entry_too_large", error.what());
        }
    }, &next);
    return entry;
}

void ReplicationWrites::MarkChange(const TableCatalog& catalog, DirectoryLogPosition position,
    const crypto::Sha256Digest& payload) {
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE");
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_REPLICATION_CHANGE_MARKER_FAIL_ONCE"))
        throw std::runtime_error("injected failure writing the marker of a change");
    AtomicWrite(catalog.data_dir() / kReplicationApplyName,
        EncodeApplyDecision(catalog.commit_owner_context_->scope().directory_id, position, payload), true, true, nullptr,
        nullptr, false);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE");
}

void ReplicationWrites::MarkOwnChange() const {
    // The marker also declares every earlier change finished, and a failed
    // member may have one that is not.
    if (Failed()) throw std::runtime_error("this member failed before the change began");
    MarkChange(catalog_, change_->position, change_->payload);
}

void ReplicationWrites::ObserveDefinitions(const void* owner, DefinitionObserver observer) {
    std::lock_guard lock(observers_mutex_);
    if (observer) observers_[owner] = std::move(observer);
    else observers_.erase(owner);
}

void ReplicationWrites::NotifyDefinitions(const ChangedDefinitions& changed, bool before) {
    std::lock_guard lock(observers_mutex_);
    for (const auto& item : observers_) item.second(changed, before);
}

ReplicationWrites::Turn::~Turn() {
    if (counted_) owner_.turns_.fetch_sub(1U);
}

void ReplicationWrites::Turn::RequireTerm() const {
    // The applying thread, which ends the service of a term, can wait for a table that
    // this statement has closed. The election knows the end without it.
    const auto progress = owner_.election_->Progress();
    if (!owner_.Serves(session_term_) || !progress.leading || progress.term != session_term_) owner_.Refuse("not_leader");
}

void ReplicationWrites::RequireDecidingLeader() {
    if (DefinitionScope::current) DefinitionScope::current->RequireTerm();
}

void ReplicationWrites::Turn::Take(const ChangeScope& scope, const std::function<std::vector<std::uint8_t>()>& encode,
    FollowedRanges* ranges) {
    if (pending_) throw std::logic_error("a statement took its turn twice");
    {
        // A statement that stopped waiting left its entry behind. The
        // applying thread cannot take it from a closed table.
        std::unique_lock lock(owner_.mutex_);
        const bool undecided = std::ranges::any_of(owner_.pending_, [&](const auto& item) {
            return std::ranges::any_of(item.second->claims->chunks,
                [&](const auto& claim) { return scope.Contains(claim.first.first); }) ||
                std::ranges::any_of(item.second->tables, [&](const auto& epoch) { return scope.Contains(epoch); });
        });
        if (undecided) {
            lock.unlock();
            owner_.Refuse("no_quorum");
        }
    }
    // Application goes on although tables wait for a disk, because this one
    // is closed and they cannot all become durable before it opens.
    if (!std::exchange(counted_, true)) owner_.turns_.fetch_add(1U);
    {
        std::lock_guard lock(owner_.dirty_mutex_);
        owner_.durable_changed_.notify_all();
    }
    std::shared_ptr<PendingWrite> pending;
    {
        std::lock_guard order(owner_.order_mutex_);
        auto payload = encode();
        const auto records = ranges != nullptr ? ranges->records : nullptr;
        pending = owner_.StagePayload(std::move(payload), std::make_shared<WriteClaims::Request>(), std::nullopt,
            session_term_, /*exclusive=*/true, {}, records);
        if (records) owner_.ranges_ = std::move(*ranges);
    }
    std::unique_lock lock(owner_.mutex_);
    pending->done.wait(lock, [&] { return pending->state != PendingWrite::State::kWaiting; });
    if (pending->state != PendingWrite::State::kTurn) {
        const auto reason = pending->reason;
        lock.unlock();
        ThrowUnknown(false, reason);
    }
    pending_ = std::move(pending);
    // This thread ends the change, so it stays until then.
    const auto& change = owner_.change_.value();
    lock.unlock();
    // The applying thread goes on without this table and may wait for a disk
    // again.
    counted_ = false;
    owner_.turns_.fetch_sub(1U);
    try {
        if (owner_.change_hook_) owner_.change_hook_(change.name);
        owner_.MarkOwnChange();
    } catch (const std::exception& error) {
        // The group has the change. This member leads no more before its tables open
        // again without it, or it would stage writes that fit no other member.
        owner_.Fail(error);
        throw;
    }
}

void ReplicationWrites::Turn::Finish(std::exception_ptr failure) noexcept {
    if (pending_) owner_.EndTableChange(std::move(failure));
}

WriteGate::Hold ReplicationWrites::EnterExclusive(std::stop_token cancelled) {
    std::stop_source either;
    const std::stop_callback statement(StatementStopToken(), [&] { (void)either.request_stop(); });
    const std::stop_callback other(cancelled, [&] { (void)either.request_stop(); });
    const auto deadline = cancelled.stop_possible() ? std::nullopt : std::optional(Clock::now() + options_.quorum_timeout);
    if (!exclusive_.Enter(either.get_token(), deadline)) {
        CheckStatementCancellation();
        if (cancelled.stop_requested()) return {};
        Refuse("no_quorum");
    }
    return WriteGate::Hold(exclusive_);
}

bool ReplicationWrites::DecidingChange() noexcept { return DefinitionScope::current != nullptr; }

void ReplicationWrites::CreateIndex(std::uint64_t session_term,
    const std::function<bool(const IndexOffering&, std::vector<PreparedIndex>&)>& prepare,
    const std::function<void(std::span<const PreparedIndex>)>& publish,
    const std::function<bool(const IndexOffering&, std::vector<PreparedIndex>&)>& renew) {
    using Outcome = ReplicationIndexes::Statement::Outcome;
    RequireLeader(session_term);
    ReplicationIndexes::Statement statement(*indexes_, session_term);
    // LoseLeadership clears the term first and looks for this statement second.
    if (ServingTerm() != session_term) Refuse("not_leader");
    indexes_->EndPreparations();
    // Does nothing for a build that the log has or whose publication failed.
    struct Builds {
        TableCatalog& catalog;
        std::vector<PreparedIndex> list{};
        ~Builds() {
            for (const auto& index : list) {
                try {
                    if (index) catalog.DiscardIndex(index);
                } catch (const std::exception& error) {
                    LogMessage(LogLevel::kError, LogComponent::kStore, "an index build could not be ended",
                        {{"index", index.build->definition.name}, {"error", error.what()}});
                }
            }
        }
    };
    Builds builds{catalog_};
    const IndexOffering offering{.offer = [&](ChangeEntry entry) { statement.Offer(std::move(entry)); },
        .add = [&](const PreparedIndex& index) { statement.Add(index); }};
    if (!prepare(offering, builds.list)) {
        ConfirmLeadership(session_term);
        return;
    }
    if (builds.list.empty()) {
        // This group has no part of the table.
        ChangeDefinition(session_term, [&] { publish({}); });
        return;
    }
    const auto again = [&] { return renew && renew(offering, builds.list); };
    for (;;) {
        const auto outcome = statement.Await(builds.list);
        if (outcome == Outcome::kLost) Refuse("not_leader");
        if (outcome == Outcome::kEnded) {
            if (again()) continue;
            for (const auto& index : builds.list) catalog_.RequireReadyBuild(index);
            // Another change took one of them away since.
            throw TableArgumentError("index_build_cancelled", kIndexBuildStopped);
        }
        // A DROP that holds the gate waits until this statement has given up.
        std::stop_source ended;
        std::vector<std::unique_ptr<std::stop_callback<std::function<void()>>>> notices;
        for (const auto& index : builds.list)
            notices.push_back(std::make_unique<std::stop_callback<std::function<void()>>>(
                index.build->stop.get_token(), [&ended] { (void)ended.request_stop(); }));
        try {
            ChangeDefinition(session_term, [&] { publish(builds.list); }, ended.get_token());
            return;
        } catch (const TableArgumentError& error) {
            // Writes went on until the tables closed.
            if (error.reason() != "index_build_cancelled" || !again()) throw;
        }
    }
}

std::optional<Clock::time_point> ReplicationWrites::ExpireIndexBuilds() {
    // The position first: an entry that comes meanwhile only keeps a build.
    const auto applied = Applied();
    return indexes_->Expire(applied, election_->Status().last.index);
}

IndexReport ReplicationWrites::AnswerIndexOffer(const IndexOffer& offer) {
    auto report = indexes_->Answer(offer);
    // It ends a build that nobody asks for any more.
    std::lock_guard lock(background_mutex_);
    index_offered_ = true;
    background_changed_.notify_all();
    return report;
}

void ReplicationWrites::ChangeDefinition(std::uint64_t session_term, const std::function<void()>& change,
    std::stop_token cancelled) {
    RequireLeader(session_term);
    auto exclusive = EnterExclusive(std::move(cancelled));
    if (!exclusive) {
        // The end of the leadership ends the build too.
        if (ServingTerm() != session_term) Refuse("not_leader");
        throw TableArgumentError("index_build_cancelled", kIndexBuildStopped);
    }
    Turn turn(*this, session_term);
    // A handover or another election can have come first.
    turn.RequireTerm();
    {
        const DefinitionScope scope(turn);
        try {
            change();
        } catch (const std::exception&) {
            turn.Finish(std::current_exception());
            // The group has the change. Only this member failed to make it.
            if (turn.taken()) ThrowUnknown(false, "storage");
            throw;
        }
    }
    turn.Finish(nullptr);
    if (turn.taken()) return;
    exclusive.Release();
    ConfirmLeadership(session_term);
}

bool ReplicationWrites::AwaitTableChange(std::stop_token stop) {
    std::unique_lock lock(mutex_);
    return change_done_.wait(lock, stop, [&] { return !change_; });
}

void ReplicationWrites::StopTableChange() noexcept {
    std::stop_source stop{std::nostopstate};
    {
        std::lock_guard lock(mutex_);
        stop_changes_ = true;
        if (change_) stop = change_->stop;
    }
    (void)stop.request_stop();
}

bool ReplicationWrites::AwaitTableChangeOrStop() {
    std::unique_lock lock(mutex_);
    change_done_.wait(lock, [&] { return !change_ || change_->stopped; });
    return !change_;
}

bool ReplicationWrites::AwaitRepeat() {
    std::unique_lock lock(mutex_);
    change_->stopped = true;
    change_done_.notify_all();
    // The next change joins this thread before it takes the place.
    change_done_.wait(lock, [&] { return !change_ || !change_->stopped; });
    return change_.has_value();
}

void ReplicationWrites::RepeatStoppedChange() noexcept {
    std::lock_guard lock(mutex_);
    stop_changes_ = false;
    if (!change_ || !change_->stopped) return;
    change_->stop = std::stop_source{};
    change_->stopped = false;
    change_done_.notify_all();
}

void ReplicationWrites::DropStoppedChangeLocked() noexcept {
    change_.reset();
    change_done_.notify_all();
}

void ReplicationWrites::SetTableChangeHookForTests(std::function<void(const std::string& table)> hook) {
    change_hook_ = std::move(hook);
}

void ReplicationWrites::SetTableChangeEndHookForTests(std::function<void()> hook) { change_end_hook_ = std::move(hook); }

void ReplicationWrites::SetTableChangeBegunHookForTests(std::function<void()> hook) { change_begun_hook_ = std::move(hook); }

void ReplicationWrites::SetEntryHookForTests(std::function<void(DirectoryLogPosition)> hook) {
    entry_hook_ = std::move(hook);
}

void ReplicationWrites::NoteDirty(std::span<const StoreId> tables, std::size_t bytes) {
    std::lock_guard lock(dirty_mutex_);
    dirty_.insert(tables.begin(), tables.end());
    if (dirty_entries_ == 0U) dirty_since_ = Clock::now();
    dirty_bytes_ += bytes;
    undurable_bytes_ += bytes;
    ++dirty_entries_;
}

void ReplicationWrites::CompleteLocked(DirectoryLogPosition position) noexcept {
    const auto found = pending_.find(position.index);
    if (found == pending_.end() || found->second->position != position) return;
    const auto pending = found->second;
    pending_.erase(found);
    Finish(*pending, PendingWrite::State::kApplied, {});
    claims_.Leave(*pending->claims);
}

void ReplicationWrites::BeginTableChange(const DirectoryLogEntry& entry, ChangeScope scope, std::string name,
    ChangeWork work, bool ranges) {
    // The previous one is over, so its thread is about to end.
    if (change_thread_.joinable()) change_thread_.join();
    TableChange change;
    change.position = entry.position;
    change.payload = crypto::Sha256Of(entry.payload);
    change.scope = std::move(scope);
    change.name = std::move(name);
    change.bytes = entry.payload.size();
    change.ranges = ranges;
    {
        std::lock_guard lock(mutex_);
        if (stop_changes_) (void)change.stop.request_stop();
        change_.emplace(std::move(change));
        // A copy has pins that this change may need.
        (void)cut_abort_.request_stop();
        const auto found = pending_.find(entry.position.index);
        if (found != pending_.end() && found->second->position == entry.position && found->second->exclusive) {
            found->second->state = PendingWrite::State::kTurn;
            found->second->done.notify_all();
            return;
        }
    }
    try {
        change_thread_ = std::jthread([this, run = std::move(work)] {
            std::exception_ptr failure;
            try {
                // Only this thread ends the change, unless it stopped.
                if (change_hook_) change_hook_(change_->name);
                while (!run([this] { MarkOwnChange(); }, change_->stop.get_token()))
                    if (!AwaitRepeat()) return;
            } catch (const std::exception&) {
                failure = std::current_exception();
            }
            EndTableChange(std::move(failure));
        });
    } catch (const std::system_error&) {
        EndTableChange(std::current_exception());
        throw;
    }
}

void ReplicationWrites::EndTableChange(std::exception_ptr failure) noexcept {
    if (change_end_hook_) change_end_hook_();
    try {
        if (failure) std::rethrow_exception(failure);
        std::vector<StoreId> tables(change_->scope.tables.begin(), change_->scope.tables.end());
        if (change_->scope.all) {
            std::shared_lock lock(catalog_.tables_mutex_);
            for (const auto& [_, table] : catalog_.tables_) tables.push_back(table->store_id());
        }
        NoteDirty(tables, change_->bytes);
    } catch (const std::exception& error) {
        Fail(error);
    }
    std::uint64_t passed = 0U;
    bool awaited = false;
    {
        std::lock_guard lock(mutex_);
        if (!Failed()) {
            // The applying thread went on with other tables meanwhile.
            passed = passed_;
            applied_.store(passed, std::memory_order_release);
            CompleteLocked(change_->position);
        }
        change_.reset();
        change_done_.notify_all();
        room_.notify_all();
        awaited = reads_->any();
    }
    election_->NoteApplied(passed, passed);
    if (awaited) ReadWaits::Notify(reads_->Settle(Applied()));
    dirty_changed_.notify_all();
    NoteTables();
}

void ReplicationWrites::NoteTables() {
    std::uint64_t term = 0U;
    {
        std::lock_guard lock(mutex_);
        // The change that still runs can wait for a build of an earlier term.
        if (!change_) term = passed_term_;
    }
    indexes_->Applied(Applied(), term);
}

bool ReplicationWrites::Apply(const DirectoryLogEntry& entry) {
    // Entries of one table keep their order, and only one entry at a time
    // changes tables as a whole. Without `tables` this waits for any such
    // change, and with `ranges` for one that changes range records. False if
    // that change stopped.
    const auto await = [&](std::span<const StoreId> tables, bool ranges = false) {
        bool running = false;
        {
            std::lock_guard lock(mutex_);
            // Before the first effect, because readers do not wait for the end.
            reached_ = entry.position;
            running = change_.has_value();
            if (running && !tables.empty() && std::ranges::none_of(tables,
                    [&](const StoreId& epoch) { return change_->scope.Contains(epoch); })) return true;
            if (running && ranges && !change_->ranges) return true;
        }
        if (running && !AwaitTableChangeOrStop()) return false;
        // Also of a change that ended before this looked: it fails first and
        // goes away second.
        if (Failed()) throw std::runtime_error("a change of a whole table failed");
        return true;
    };
    const bool changes = IsTableEntry(entry);
    std::optional<MaintenanceEntry> maintenance;
    if (IsMaintenanceEntry(entry)) maintenance = DecodeMaintenanceEntry(entry.payload);
    if (IsDefinitionEntry(entry)) {
        if (!await({})) return false;
        auto decoded = DecodeChangeEntry(entry.payload);
        auto scope = ScopeOf(decoded);
        // The feature brings the file, so a change of the records waits for it too.
        const bool ranges = decoded.ranges.has_value() || (decoded.features & kFeatureRangeParts) != 0U;
        auto name = !decoded.tables.empty() ? decoded.tables.front().name
            : !decoded.names.empty() ? decoded.names.front().old_name : std::string();
        if (!decoded.slots.empty())
            if (const auto table = catalog_.FindByEpoch(decoded.slots.front().epoch)) name = table->name();
        BeginTableChange(entry, std::move(scope), std::move(name),
            [this, position = entry.position, definition = std::move(decoded)](const Mark& mark, std::stop_token stop) {
                const auto changed = ChangedBy(definition);
                NotifyDefinitions(changed, true);
                bool done = false;
                try {
                    done = ApplyDefinition(catalog_, definition, position, mark, std::move(stop));
                } catch (const std::exception&) {
                    NotifyDefinitions(changed, false);
                    throw;
                }
                NotifyDefinitions(changed, false);
                return done;
            }, ranges);
    } else if (maintenance && maintenance->chunks.empty()) {
        if (!await({})) return false;
        ChangeScope scope;
        scope.tables.insert(maintenance->epoch);
        auto name = maintenance->name;
        BeginTableChange(entry, std::move(scope), std::move(name),
            [this, compaction = std::move(*maintenance)](const Mark& mark, std::stop_token) {
                ApplyCompaction(catalog_, compaction, mark);
                return true;
            });
    } else if (changes) {
        std::vector<StoreId> tables;
        std::vector<WriteClaims::Key> emptied;
        if (maintenance) {
            tables.push_back(maintenance->epoch);
            if (!await(tables)) return false;
            ApplyCollection(catalog_, *maintenance);
        } else if (IsRangeEntry(entry)) {
            // The file is durable at once, and no table has a part in it.
            if (!await({}, /*ranges=*/true)) return false;
            ApplyRanges(catalog_, entry);
        } else if (IsSlotProgressEntry(entry)) {
            const auto progress = DecodeSlotProgressEntry(entry.payload);
            for (const auto& table : progress.tables) tables.push_back(table.epoch);
            if (!await(tables)) return false;
            ApplySlotProgress(catalog_, progress);
            std::lock_guard lock(slots_mutex_);
            ++slot_rounds_;
            slots_moved_.notify_all();
        } else {
            const auto write = DecodeWriteEntry(entry.payload);
            for (const auto& table : write.tables)
                if (!table.chunks.empty()) tables.push_back(table.epoch);
            if (!await(tables)) return false;
            ApplyEntry(catalog_, write, /*redo=*/false, &emptied);
        }
        if (!emptied.empty()) {
            std::lock_guard lock(mutex_);
            if (serving_term_ != 0U && !sweep_) {
                emptied_.insert(emptied.begin(), emptied.end());
                if (emptied_.size() > kMaxEmptied) {
                    emptied_.clear();
                    sweep_ = true;
                }
            }
        }
        // After the tables changed and before the position moves, so that
        // whoever reads the position first and this set second syncs them.
        NoteDirty(tables, entry.payload.size());
    }
    if (change_begun_hook_ && changes) change_begun_hook_();
    cursor_ = entry.position;
    bool awaited = false;
    {
        std::lock_guard lock(mutex_);
        passed_ = entry.position.index;
        passed_term_ = entry.position.term;
        if (terms_.back().term != entry.position.term) {
            if (terms_.size() == kMaxTerms) terms_.erase(terms_.begin());
            terms_.push_back(entry.position);
        }
        // A change that still runs holds the position at its own entry, also
        // when it is this one. One that failed can be over already, and the tables
        // never get its entry.
        if (!change_ && !Failed()) applied_.store(entry.position.index, std::memory_order_release);
        if (!change_ || change_->position != entry.position) CompleteLocked(entry.position);
        awaited = reads_->any();
    }
    election_->NoteApplied(entry.position.index, Applied());
    if (awaited) ReadWaits::Notify(reads_->Settle(Applied()));
    if (changes) dirty_changed_.notify_all();
    return true;
}

bool ReplicationWrites::Step() {
    if (Failed()) return false;
    bool worked = false;
    const auto progress = election_->Progress();
    if (!progress.enabled) {
        Fail(std::runtime_error("the replication log is closed"));
        return true;
    }
    std::uint64_t serving = 0U;
    {
        std::lock_guard lock(mutex_);
        serving = serving_term_;
    }
    if (serving != 0U && (!progress.leading || progress.term != serving)) {
        LoseLeadership("leader_changed");
        serving = 0U;
        worked = true;
    }
    // For later waits too, which do not look at the election themselves.
    if (progress.removed) ReadWaits::Notify(reads_->Close("replication_fenced"));
    ConfirmReads();
    DirectoryLogPosition cursor{};
    // An installed directory can replace the log between two entries.
    for (;;) {
        (void)apply_.Enter();
        const WriteGate::Hold apply(apply_);
        try {
            cursor = cursor_;
            if (cursor_.index >= progress.ready || TablesFallBehind()) break;
            const auto entry = election_->ReadyEntry(cursor_.index + 1U);
            if (entry_hook_) entry_hook_(entry.position);
            // Whoever stopped the change needs this gate.
            if (!Apply(entry)) return true;
            worked = true;
        } catch (const std::exception& error) {
            // The tables can have a part of the entry. A copy that waits for
            // the gate must find this member failed.
            if (!Failed()) Fail(error);
            return true;
        }
    }
    NoteTables();
    // The term start is applied, and with it everything before it. No entry
    // of this term can follow it before the sequence opens, so its revisions
    // and claims never start over ones in flight.
    if (progress.leading && serving == 0U && cursor.term == progress.term &&
            cursor == election_->Status().last) {
        if (!AwaitTableChangeOrStop() || Failed() || OpenSequence(progress.term)) worked = true;
    }
    return worked;
}

void ReplicationWrites::MakeTablesDurable(TableCatalog& catalog, const std::set<StoreId>& tables) {
    const auto fenced = [&](const StoreId& epoch) {
        std::shared_lock lock(catalog.tables_mutex_);
        return std::ranges::any_of(catalog.fenced_, [&](const auto& item) { return item.second.epoch == epoch; });
    };
    for (const auto& epoch : tables) {
        const auto table = catalog.FindByEpoch(epoch);
        auto lease = table ? table->AcquireForApply() : std::nullopt;
        if (!lease) {
            // A change that the log holds took the table away or gave it
            // another name. It made the earlier writes durable first, or a
            // restart needs none of them.
            if (fenced(epoch) || (table && catalog.FindByEpoch(epoch) == table))
                throw std::runtime_error("table " + (table ? "'" + table->name() + "'" : "of epoch " + StoreIdHex(epoch)) +
                    " closed before its writes were durable");
            continue;
        }
        lease->store().MakeAppliedDurable();
        lease->store().PersistManagedPosition();
    }
    if (catalog.last_txn_.load() == 0U) return;
    PublishManagedTxnFiles(catalog.data_dir(), catalog.commit_owner_context_->scope(), catalog.last_txn_.load(),
        catalog.Requests().Records());
}

void ReplicationWrites::MakeAppliedDurable() {
    const std::lock_guard once(durable_mutex_);
    // The position waits for it, and so would what is counted here. Behind a
    // stopped change the position stays before its entry, which holds too.
    (void)AwaitTableChangeOrStop();
    if (Failed()) throw std::runtime_error("this member could not apply its log");
    // Before the set: see Apply.
    const auto applied = Applied();
    std::set<StoreId> tables;
    std::size_t bytes = 0U;
    {
        std::lock_guard lock(dirty_mutex_);
        tables.swap(dirty_);
        bytes = std::exchange(dirty_bytes_, 0U);
        dirty_entries_ = 0U;
    }
    try {
        MakeTablesDurable(catalog_, tables);
        election_->RecordApplied(applied, options_.retain_bytes, hold_.load());
    } catch (const std::exception&) {
        std::lock_guard lock(dirty_mutex_);
        dirty_.merge(tables);
        throw;
    }
    {
        std::lock_guard lock(dirty_mutex_);
        undurable_bytes_ -= std::min(undurable_bytes_, bytes);
        durable_changed_.notify_all();
    }
    // What stayed empty until now has little chance to come back soon.
    std::lock_guard lock(background_mutex_);
    collect_ = true;
    background_changed_.notify_all();
}

bool ReplicationWrites::TablesFallBehind() {
    std::lock_guard lock(dirty_mutex_);
    return undurable_bytes_ > kMaxUndurableBytes && turns_.load() == 0U;
}

ReplicationWrites::Pause ReplicationWrites::PauseApplication() {
    // A member that installs a directory follows. The applying thread can
    // still have to notice that, and it stops here.
    LoseLeadership("leader_changed");
    // Before the gates, because their owners can wait for a change.
    StopTableChange();
    Pause pause{.durable = {}, .apply = {}, .change = decltype(Pause::change)(this)};
    pause.durable = std::unique_lock(durable_mutex_);
    (void)apply_.Enter();
    pause.apply = WriteGate::Hold(apply_);
    (void)AwaitTableChangeOrStop();
    return pause;
}

void ReplicationWrites::Resume(const Pause& pause, DirectoryLogPosition applied) {
    if (!pause.durable.owns_lock() || !pause.apply) throw std::logic_error("application is not paused");
    cursor_ = applied;
    {
        std::lock_guard lock(mutex_);
        // The directory has the effect of a change that stopped.
        DropStoppedChangeLocked();
        passed_ = applied.index;
        passed_term_ = applied.term;
        reached_ = applied;
        terms_.assign(1U, applied);
        applied_.store(applied.index, std::memory_order_release);
    }
    ReadWaits::Notify(reads_->Settle(applied.index));
    // A build for the tables that went away can begin again on the new ones.
    NoteTables();
    std::lock_guard lock(dirty_mutex_);
    dirty_.clear();
    dirty_bytes_ = dirty_entries_ = undurable_bytes_ = 0U;
    durable_changed_.notify_all();
}

std::size_t ReplicationWrites::CollectChunks(const std::shared_ptr<Table>& table, std::vector<ChunkCoord> chunks,
    std::uint64_t term) {
    std::sort(chunks.begin(), chunks.end());
    std::size_t collected = 0U;
    for (std::size_t at = 0U; at < chunks.size();) {
        const auto lease = table->TryAcquire();
        if (!lease) break;
        auto& store = lease->store();
        const auto limit = store.feed_slots_active_.load(std::memory_order_acquire) ? kCollectBatchWithSlots : kCollectBatch;
        const auto batch = std::span(chunks).subspan(at, std::min(limit, chunks.size() - at));
        at += batch.size();
        ClaimHold hold{*this, std::make_shared<WriteClaims::Request>()};
        for (const auto& coord : batch) hold.request->chunks[{store.store_id(), coord}] = true;
        Claim(hold, term, Clock::now() + options_.quorum_timeout);
        MaintenanceEntry entry{.epoch = store.store_id(), .name = table->name()};
        for (const auto& coord : batch) {
            CollectedChunk chunk{.coord = coord};
            if (store.UncollectedDeletion(coord, &chunk.version, &chunk.commit_time_ms)) entry.chunks.push_back(chunk);
        }
        if (entry.chunks.empty()) continue;
        std::shared_ptr<PendingWrite> pending;
        {
            std::lock_guard order(order_mutex_);
            entry.revision = NextRevision(store, entry.chunks.size());
            pending = StagePayload(EncodeMaintenanceEntry(entry), hold.request, std::nullopt, term);
        }
        hold.Pass();
        Await(*pending);
        collected += entry.chunks.size();
    }
    return collected;
}

std::size_t ReplicationWrites::SweepTable(const std::shared_ptr<Table>& table, std::uint64_t term) {
    std::size_t collected = 0U;
    std::optional<ChunkCoord> cursor;
    for (;;) {
        std::vector<ChunkCoord> empty;
        {
            const auto lease = table->TryAcquire();
            if (!lease) return collected;
            const auto& index = *lease->store().coordinate_index_;
            const auto page = index.CurrentIdentities(cursor.has_value(), cursor.value_or(ChunkCoord{}));
            if (page.empty()) return collected;
            for (const auto& chunk : page) {
                if (chunk.populated) continue;
                const auto retained = index.EmptyBoundary(chunk.coord);
                if (!retained || retained->kind != ChunkIndexKind::kDeleted || retained->revision != chunk.revision)
                    empty.push_back(chunk.coord);
            }
            cursor = page.back().coord;
        }
        if (!empty.empty()) collected += CollectChunks(table, std::move(empty), term);
    }
}

std::size_t ReplicationWrites::CollectEmptyChunks() {
    std::uint64_t term = 0U;
    bool sweep = false;
    std::map<StoreId, std::vector<ChunkCoord>> noted;
    std::set<StoreId> unswept;
    {
        std::lock_guard lock(mutex_);
        term = serving_term_;
        if (term == 0U) return 0U;
        sweep = std::exchange(sweep_, false);
        unswept.swap(unswept_);
        for (const auto& [epoch, coord] : emptied_) noted[epoch].push_back(coord);
        emptied_.clear();
    }
    if (!sweep && noted.empty() && unswept.empty()) return 0U;
    std::vector<std::shared_ptr<Table>> tables;
    {
        std::shared_lock lock(catalog_.tables_mutex_);
        for (const auto& [_, table] : catalog_.tables_) tables.push_back(table);
    }
    const BackgroundScope background;
    std::size_t collected = 0U;
    try {
        for (const auto& table : tables) {
            const auto found = noted.find(table->store_id());
            const bool whole = sweep || unswept.contains(table->store_id());
            if (!whole && found == noted.end()) continue;
            // A range that is copied or handed over has its revisions already.
            const auto later = [&] {
                std::lock_guard lock(mutex_);
                if (serving_term_ == term) unswept_.insert(table->store_id());
            };
            if (const auto* const part = table->part(); part != nullptr && !TakesWrites(*catalog_.ranges_->Records(), *part)) {
                later();
                continue;
            }
            try {
                collected += whole ? SweepTable(table, term) : CollectChunks(table, std::move(found->second), term);
            } catch (const RangeRefusedError&) {
                // The range was frozen meanwhile.
                later();
            }
        }
    } catch (const std::exception&) {
        std::lock_guard lock(mutex_);
        if (serving_term_ == term) sweep_ = true;
        throw;
    }
    return collected;
}

std::uint64_t ReplicationWrites::CompactTombstones(const std::shared_ptr<Table>& table, std::uint64_t before,
    std::uint64_t session_term) {
    RequireLeader(session_term);
    // Before the sweep, which writes entries of its own.
    if (const auto* const part = table->part()) RequireQuietMap(*StagedRanges().records, part->map);
    (void)SweepTable(table, session_term);
    auto exclusive = EnterExclusive();
    Turn turn(*this, session_term);
    turn.RequireTerm();
    const auto decide = [&](ChunkStore& store, std::uint64_t completed) {
        MaintenanceEntry entry{.epoch = store.store_id(), .name = table->name(),
            .before = std::min(before - 1U, completed) + 1U};
        ChangeScope scope;
        scope.tables.insert(entry.epoch);
        turn.Take(scope, [&] {
            const std::array<const ChunkStore*, 1U> stores{&store};
            RequireQuietParts(stores);
            entry.revision = NextRevision(store);
            return EncodeMaintenanceEntry(entry);
        });
        return std::pair(entry.before, entry.revision);
    };
    std::uint64_t floor = 0U;
    const DefinitionScope deciding(turn);
    try {
        floor = catalog_.CompactTableTombstones(table, before, std::nullopt, decide).value();
    } catch (const std::exception&) {
        turn.Finish(std::current_exception());
        // As in ChangeDefinition.
        if (turn.taken()) ThrowUnknown(false, "storage");
        throw;
    }
    turn.Finish(nullptr);
    if (turn.taken()) return floor;
    exclusive.Release();
    ConfirmLeadership(session_term);
    return floor;
}

std::shared_ptr<const DirectoryCopy> ReplicationWrites::RequestCopy(std::uint64_t term, std::uint64_t index) {
    if (Failed() || ServingTerm() != term) return nullptr;
    std::lock_guard lock(background_mutex_);
    if (copy_ && copy_->position.term == term && copy_->position.index >= index && election_->CutAt(copy_->position)) {
        copy_used_ = Clock::now();
        return copy_;
    }
    copy_wanted_ = true;
    background_changed_.notify_all();
    return nullptr;
}

std::shared_ptr<const DirectoryCopy> ReplicationWrites::CurrentCopy() {
    const auto term = ServingTerm();
    std::lock_guard lock(background_mutex_);
    if (!copy_ || copy_->position.term != term) return nullptr;
    copy_used_ = Clock::now();
    return copy_;
}

// The catalog lets one copy at a time in here. Until its cut it excludes the
// statements that close a table for their own entry.
class ReplicationWrites::CopyCut final : public BackupCut {
  public:
    CopyCut(ReplicationWrites& owner, std::function<void(DirectoryLogPosition)> sample)
        : owner_(owner), sample_(std::move(sample)) {}

    void Await(const BackupCancel& cancelled) override {
        if (!exclusive_hold_) {
            if (!owner_.exclusive_.Enter(cancelled)) throw std::runtime_error("backup cancelled");
            exclusive_hold_ = WriteGate::Hold(owner_.exclusive_);
        }
        // Here the change can still get every pin.
        if (!owner_.AwaitTableChange(cancelled)) throw std::runtime_error("backup cancelled");
        RequireApplying();
    }

    bool Pause(const std::function<bool()>& current, const BackupCancel& cancelled) override {
        std::stop_source given_up;
        {
            std::lock_guard lock(owner_.mutex_);
            if (owner_.change_) return false;
            // From here a change that begins ends the wait below. Otherwise
            // the applying thread could take the gate again first, and wait
            // under it for the end of that change.
            owner_.cut_abort_ = given_up;
        }
        const std::stop_callback forward(cancelled, [&] { (void)given_up.request_stop(); });
        if (!owner_.apply_.Enter(given_up.get_token())) {
            if (cancelled.stop_requested()) throw std::runtime_error("backup cancelled");
            return false;
        }
        WriteGate::Hold apply(owner_.apply_);
        {
            // The position can have passed a change that still runs.
            std::lock_guard lock(owner_.mutex_);
            if (owner_.change_) return false;
        }
        RequireApplying();
        if (!current()) return false;
        apply_hold_ = std::move(apply);
        return true;
    }

    BackupReplicationCut Resume() override {
        const auto position = owner_.cursor_;
        const auto prefix = owner_.election_->AppliedCut(position);
        if (!prefix) owner_.Refuse("replication_fenced");
        const auto& membership = owner_.catalog_.replication_group()->membership;
        BackupReplicationCut cut{.group = membership.group, .genesis = membership.genesis,
            .member = membership.local_member, .term = position.term, .index = position.index, .prefix = *prefix};
        if (sample_) sample_(position);
        apply_hold_.Release();
        exclusive_hold_.Release();
        return cut;
    }

  private:
    void RequireApplying() const {
        if (owner_.Failed()) owner_.Refuse("replication_fenced");
    }

    ReplicationWrites& owner_;
    const std::function<void(DirectoryLogPosition)> sample_;
    WriteGate::Hold exclusive_hold_{};
    WriteGate::Hold apply_hold_{};
};

std::unique_ptr<BackupCut> ReplicationWrites::CutForCopy(std::function<void(DirectoryLogPosition)> sample) {
    return std::make_unique<CopyCut>(*this, std::move(sample));
}

void ReplicationWrites::MakeCopy(std::stop_token stop) {
    std::shared_ptr<DirectoryCopy> previous;
    BackupOptions options;
    {
        std::lock_guard lock(background_mutex_);
        previous = std::move(copy_);
        copy_ = nullptr;
        copy_stop_ = std::stop_source{};
        options.cancelled = copy_stop_.get_token();
        // The callback of the background thread can have stopped the last one.
        if (stop.stop_requested()) copy_stop_.request_stop();
    }
    previous.reset();
    hold_.store(std::numeric_limits<std::uint64_t>::max());
    const auto done = [&](std::shared_ptr<DirectoryCopy> copy) {
        if (!copy) hold_.store(std::numeric_limits<std::uint64_t>::max());
        std::lock_guard lock(background_mutex_);
        copy_ = std::move(copy);
        copy_used_ = Clock::now();
        copy_wanted_ = false;
    };
    try {
        // A later loss of the leadership stops this copy. After an earlier one
        // nothing would, and its pins could hold up an installed directory
        // that keeps the apply gate.
        if (ServingTerm() == 0U) throw std::runtime_error("only a leader copies its directory for another member");
        const auto& root = catalog_.data_dir();
        const auto& membership = catalog_.replication_group()->membership;
        const auto copies = root / ".chunkdb.lock" / kCopiesName;
        (void)EnsureDirectoryPathExists(copies, /*durable_sync=*/false);
        const auto copy = std::make_shared<DirectoryCopy>(copies / StoreIdHex(NewStoreId()));
        // It holds the users of this directory too.
        if (!CreateOwnerOnlyDirectory(copy->directory)) throw std::runtime_error("the directory copy already exists");
        std::optional<DirectoryLogSnapshot> boundary;
        RetainedCommits commits;
        std::vector<std::uint8_t> users;
        std::uint64_t version_floor = 0U;
        {
            const auto cut = CutForCopy([&](DirectoryLogPosition position) {
                boundary = election_->CutAt(position);
                if (!boundary) throw std::runtime_error("the leadership changed before the cut");
                hold_.store(position.index);
                commits.last_txn = catalog_.last_txn_.load();
                commits.requests = catalog_.Requests().Records();
                ReadDirectoryRecords(root, &commits);
                // No change of users runs at a cut, so the file is that of its
                // entry. The record of the boundary has its digest.
                users = ReadUsersFileImage(root).value();
                version_floor = catalog_.version_floor_;
            });
            options.private_copy = true;
            // The member that installs this copy can become the leader, which
            // delivers the slots.
            options.feed_archive = true;
            options.cut = cut.get();
            for (const auto& table : catalog_.BackupTo(copy->directory, options).tables)
                AtomicWrite(copy->directory / "tables" / table.name / kTablePositionFileName,
                    SerializeTablePosition(table.revision), false, false, nullptr, nullptr, false);
        }
        const auto tables = copy->directory / "tables";
        copy->position = boundary.value().entry.position;
        copy->records.file = copy->directory / "records";
        AtomicWriteStream(copy->records.file, [&](const AtomicFileSink& sink) {
            copy->records.tree = DescribeReplicationTree(tables, sink);
        }, false, false, nullptr, nullptr, false);
        copy->snapshot = EncodeReplicationSnapshot(root, membership, *boundary,
            {.records = copy->records, .version_floor = version_floor}, ReadTableNamespace(tables), users, commits);
        copy->digest = crypto::Sha256Of(copy->snapshot);
        LogMessage(LogLevel::kInfo, LogComponent::kRecovery, "copied the directory for a member behind the log",
            {{"index", std::to_string(copy->position.index)},
                {"bytes", std::to_string(copy->records.tree.content_bytes)}});
        done(copy);
    } catch (const std::exception&) {
        done(nullptr);
        throw;
    }
}

void ReplicationWrites::DiscardCopies(const std::filesystem::path& root) {
    const auto lock = root / ".chunkdb.lock";
    const auto copies = lock / kCopiesName;
    if (std::filesystem::symlink_status(copies).type() == std::filesystem::file_type::not_found) return;
    RequirePlainPath(lock, true);
    RequirePlainPath(copies, true);
    std::filesystem::remove_all(copies);
}

void ReplicationWrites::RunLog(std::stop_token stop) {
    while (!stop.stop_requested()) {
        try {
            if (!election_->SyncLog()) election_->WaitForLogWork(stop);
        } catch (const std::exception& error) {
            Fail(error);
            return;
        }
    }
}

void ReplicationWrites::RunApply(std::stop_token stop) {
    while (!stop.stop_requested() && !Failed()) {
        {
            // Nothing goes on before the end of the pause that stopped it.
            std::unique_lock lock(mutex_);
            (void)change_done_.wait(lock, stop, [&] { return !change_ || !change_->stopped; });
        }
        const auto seen = election_->Progress();
        if (Step()) continue;
        std::unique_lock lock(dirty_mutex_);
        const auto behind = [&] { return undurable_bytes_ > kMaxUndurableBytes && turns_.load() == 0U && !Failed(); };
        if (behind()) {
            (void)durable_changed_.wait(lock, stop, [&] { return !behind(); });
            continue;
        }
        lock.unlock();
        (void)election_->WaitForProgress(seen, std::nullopt, stop);
    }
}

void ReplicationWrites::RunBackground(std::stop_token stop) {
    const std::stop_callback cancel(stop, [this] {
        std::lock_guard lock(background_mutex_);
        copy_stop_.request_stop();
    });
    const auto run = [&](const char* what, const auto& work) {
        try {
            work();
        } catch (const std::exception& error) {
            if (stop.stop_requested()) return;
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, what, {{"error", error.what()}});
        }
    };
    std::unique_lock lock(background_mutex_);
    while (!stop.stop_requested() && !Failed()) {
        index_offered_ = false;
        lock.unlock();
        const auto unasked = ExpireIndexBuilds();
        lock.lock();
        auto idle = copy_ ? copy_used_ + kCopyIdle : Clock::now() + kCopyIdle;
        if (unasked) idle = std::min(idle, *unasked);
        (void)background_changed_.wait_until(lock, stop, idle, [&] {
            return collect_ || copy_wanted_ || index_offered_ || (copy_ && copy_stop_.stop_requested());
        });
        if (stop.stop_requested()) return;
        const bool wanted = copy_wanted_;
        const bool collect = std::exchange(collect_, false);
        std::shared_ptr<DirectoryCopy> unused;
        if (copy_ && (copy_stop_.stop_requested() || (!wanted && Clock::now() >= copy_used_ + kCopyIdle))) {
            unused = std::move(copy_);
            copy_ = nullptr;
            hold_.store(std::numeric_limits<std::uint64_t>::max());
        }
        lock.unlock();
        unused.reset();
        if (wanted) run("a copy of the directory for another member failed", [&] { MakeCopy(stop); });
        if (collect) run("empty chunks stay uncollected for now", [&] { (void)CollectEmptyChunks(); });
        lock.lock();
    }
}

void ReplicationWrites::RunSlots(std::stop_token stop) {
    const BackgroundScope background;
    auto next_entry = Clock::now();
    auto next_limits = next_entry + kSlotLimitInterval;
    while (!stop.stop_requested() && !Failed()) {
        {
            std::unique_lock lock(slots_mutex_);
            (void)acks_arrived_.wait_until(lock, stop, next_limits, [&] { return acks_waiting_.load(); });
            // More of them arrive until the next entry may follow.
            (void)acks_arrived_.wait_until(lock, stop, next_entry, [] { return false; });
        }
        if (stop.stop_requested()) return;
        const auto now = Clock::now();
        const bool check_limits = now >= next_limits;
        if (check_limits) next_limits = now + kSlotLimitInterval;
        next_entry = now + kSlotEntryInterval;
        try {
            if (YieldLeadership(stop)) continue;
            (void)StageSlotProgress(check_limits);
        } catch (const ReplicationWriteRefused&) {
            // Without a quorum they wait. After the term nobody needs them.
            acks_waiting_.store(true);
        } catch (const std::exception& error) {
            if (stop.stop_requested()) return;
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "slot positions wait for the next entry",
                {{"error", error.what()}});
            acks_waiting_.store(true);
            next_entry = now + kSlotLimitInterval;
        }
    }
}

void ReplicationWrites::RunDurable(std::stop_token stop) {
    std::unique_lock lock(dirty_mutex_);
    while (!stop.stop_requested() && !Failed()) {
        const auto due = [&] { return dirty_bytes_ >= kDirtyBytes || dirty_entries_ >= kDirtyEntries; };
        if (dirty_entries_ == 0U) (void)dirty_changed_.wait(lock, stop, [&] { return dirty_entries_ != 0U; });
        else (void)dirty_changed_.wait_until(lock, stop, dirty_since_ + kDirtyAge, due);
        if (stop.stop_requested()) return;
        if (dirty_entries_ == 0U || (!due() && Clock::now() < dirty_since_ + kDirtyAge)) continue;
        lock.unlock();
        try {
            MakeAppliedDurable();
        } catch (const std::exception& error) {
            if (!Failed()) Fail(error);
            return;
        }
        lock.lock();
    }
}

namespace {
// Where the table of an epoch is. The entries name it as it was called when
// they were staged, and a later one can have renamed it.
class TableDirectories {
  public:
    explicit TableDirectories(const std::filesystem::path& root) : root_(root) {}

    // Nothing for a table that does not exist. An entry of tables/ that is not
    // a plain directory is no table, as when the tables open.
    std::optional<std::pair<std::string, StoreManifest>> Find(const std::string& name, const StoreId& epoch) {
        if (auto manifest = Read(name); manifest && manifest->store_id == epoch) return std::pair(name, std::move(*manifest));
        if (!names_) {
            names_.emplace();
            for (const auto& entry : std::filesystem::directory_iterator(root_ / "tables")) {
                const auto found = entry.path().filename().string();
                if (!IsTableDirectoryName(found)) continue;
                if (const auto manifest = Read(found)) names_->emplace(manifest->store_id, found);
            }
        }
        const auto moved = names_->find(epoch);
        if (moved == names_->end()) return std::nullopt;
        return std::pair(moved->second, Read(moved->second).value());
    }

  private:
    std::optional<StoreManifest> Read(const std::string& name) const {
        if (!IsTableDirectoryName(name)) throw std::runtime_error("the replication log names an invalid table");
        const auto table = root_ / "tables" / name;
        if (std::filesystem::symlink_status(table).type() != std::filesystem::file_type::directory) return std::nullopt;
        RequireNoPathLinks(root_, table.lexically_relative(root_));
        return ReadStoreManifest(table);
    }

    const std::filesystem::path& root_;
    std::optional<std::map<StoreId, std::string>> names_{};
};
}  // namespace

std::vector<ReplicationWrites::RepairedChunk> ReplicationWrites::RepairTables(const std::filesystem::path& root,
    const ReplicationDirectoryLog& log) {
    struct WrittenTable {
        std::string name{};
        std::map<ChunkCoord, RepairedChunk> chunks{};
    };
    std::map<StoreId, WrittenTable> written;
    // Tables that these entries create or drop, so they can be absent here.
    std::set<StoreId> passing;
    for (const auto& entry : log.entries().subspan(EntryOffset(log, log.applied() + 1U))) {
        if (IsDefinitionEntry(entry)) {
            for (const auto& table : DecodeChangeEntry(entry.payload).tables)
                if (table.action != ChangeTable::Action::kAlter) passing.insert(table.epoch);
        }
        if (!IsWriteEntry(entry)) continue;
        for (const auto& table : DecodeWriteEntry(entry.payload).tables) {
            if (table.chunks.empty()) continue;
            auto& found = written[table.epoch];
            found.name = table.name;
            for (const auto& chunk : table.chunks)
                // The first entry that writes the chunk stays.
                found.chunks.try_emplace(chunk.coord, RepairedChunk{.epoch = table.epoch,
                    .coord = chunk.coord, .entry = entry.position.index, .before_revision = chunk.before_revision});
        }
    }
    std::vector<RepairedChunk> repaired;
    TableDirectories directories(root);
    for (const auto& [epoch, table] : written) {
        const auto found = directories.Find(table.name, epoch);
        if (!found) {
            if (passing.contains(epoch)) continue;
            throw std::runtime_error("the replication log names the missing table '" + table.name + "'");
        }
        const auto& [name, manifest] = *found;
        const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
        for (const auto& [coord, chunk] : table.chunks)
            if (RepairTail(root / "tables" / name, manifest, geometry, coord)) repaired.push_back(chunk);
    }
    return repaired;
}

namespace {
// The last finished change of each table after the applied position. It made
// the table durable first, so the earlier entries of the table are done. A redo
// would miss what a tombstone knew, or meet later columns. Of a dropped table
// nothing is needed.
class ChangesBegun {
  public:
    // Without a marker no change after the applied position began here.
    ChangesBegun(const ReplicationDirectoryLog& log, std::optional<std::uint64_t> marker) : marker_(marker.value_or(0U)) {
        for (auto index = log.applied() + 1U; index <= marker_; ++index) {
            const auto scope = ScopeOfChange(log.entries()[EntryOffset(log, index)]);
            if (!scope) continue;
            if (scope->all) all_ = index;
            for (const auto& epoch : scope->tables) tables_[epoch] = index;
        }
    }
    // Whether a change that began here made this entry of the table durable.
    [[nodiscard]] bool Cover(const StoreId& epoch, std::uint64_t index) const {
        const auto found = tables_.find(epoch);
        return index < all_ || (found != tables_.end() && index < found->second);
    }
    // Every change before the marker, but perhaps not the marked one itself.
    [[nodiscard]] bool Finished(std::uint64_t index) const noexcept { return index < marker_; }

  private:
    const std::uint64_t marker_;
    std::map<StoreId, std::uint64_t> tables_{};
    std::uint64_t all_ = 0U;
};
}  // namespace

void ReplicationWrites::Recover(TableCatalog& catalog, ReplicationDirectoryLog& log,
    std::span<const RepairedChunk> repaired, std::stop_token stop) {
    const auto entries = log.entries();
    const auto marker = ReadChangeMarker(catalog.data_dir(), catalog.commit_owner_context_->scope().directory_id, log);
    // A member begins a change only once the group has committed it, and the same
    // holds for the ranges.
    auto committed = std::max({log.committed(), marker.value_or(0U), catalog.ranges_->applied().index});
    // Only committed entries change a table, so a chunk at or above an
    // entry's revision proves that the entry, and all before it, committed.
    // The revisions of a table ascend in log order.
    for (auto index = log.last().index; index > committed; --index) {
        const auto& entry = entries[EntryOffset(log, index)];
        if (!IsWriteEntry(entry)) continue;
        const auto write = DecodeWriteEntry(entry.payload);
        const bool applied = std::ranges::any_of(write.tables, [&](const WriteEntryTable& table) {
            if (table.chunks.empty()) return false;
            const auto found = FindTable(catalog, table.name, table.epoch);
            if (!found) return false;
            const auto lease = found->AcquireForApply();
            return lease && std::ranges::any_of(table.chunks, [&](const WriteEntryChunk& chunk) {
                return lease->store().ReadChunkState(chunk.coord).version >= table.revision;
            });
        });
        if (applied) committed = index;
    }
    // No frame of an entry after the commit index was ever in a WAL. If such
    // an entry is the first to write a chunk, what the repair cut was durable
    // and no entry brings it back.
    for (const auto& chunk : repaired) {
        const auto table = chunk.entry > committed ? catalog.FindByEpoch(chunk.epoch) : nullptr;
        const auto lease = table ? table->AcquireForApply() : std::nullopt;
        if (lease && lease->store().ManagedContentRevision(chunk.coord) != chunk.before_revision)
            throw std::runtime_error("a damaged WAL of table '" + table->name() +
                "' lost a revision that the replication log does not hold; replace this member's directory");
    }
    log.Commit(committed);
    if (committed == log.applied()) return;

    std::set<StoreId> tables;
    const ChangesBegun begun(log, marker);
    // No chunk holds the revision of a change, so a table that is past it can
    // lack it. A new leader would give it again.
    const auto pass = [&](const StoreId& epoch, std::uint64_t revision) {
        const auto table = catalog.FindByEpoch(epoch);
        const auto lease = table ? table->AcquireForApply() : std::nullopt;
        if (lease) (void)lease->store().ApplyReplicatedProgress(revision);
    };
    auto prefix = log.applied_prefix();
    auto position = log.applied_position();
    for (auto index = log.applied() + 1U; index <= committed; ++index) {
        if (stop.stop_requested()) throw StartupStoppedError();
        const auto& entry = entries[EntryOffset(log, index)];
        const Mark mark = [&] { MarkChange(catalog, entry.position, crypto::Sha256Of(entry.payload)); };
        if (IsWriteEntry(entry)) {
            auto write = DecodeWriteEntry(entry.payload);
            for (auto& table : write.tables) {
                if (begun.Cover(table.epoch, index)) table.chunks.clear();
                if (!table.chunks.empty()) tables.insert(table.epoch);
            }
            // The results of request IDs are kept in any case.
            ApplyEntry(catalog, write, /*redo=*/true);
        } else if (IsDefinitionEntry(entry)) {
            const auto definition = DecodeChangeEntry(entry.payload);
            if (begun.Finished(index)) {
                for (const auto& table : definition.tables)
                    if (table.action == ChangeTable::Action::kAlter) pass(table.epoch, table.revision);
                for (const auto& slot : definition.slots)
                    if (slot.position != 0U) pass(slot.epoch, slot.position);
            } else {
                // It can scan a whole table for an index.
                if (!ApplyDefinition(catalog, definition, entry.position, mark, stop)) throw StartupStoppedError();
            }
            const auto scope = ScopeOf(definition);
            tables.insert(scope.tables.begin(), scope.tables.end());
        } else if (IsMaintenanceEntry(entry)) {
            const auto maintenance = DecodeMaintenanceEntry(entry.payload);
            const bool compaction = maintenance.chunks.empty();
            if (compaction ? begun.Finished(index) : begun.Cover(maintenance.epoch, index))
                pass(maintenance.epoch, maintenance.last_revision());
            else if (compaction) ApplyCompaction(catalog, maintenance, mark);
            else ApplyCollection(catalog, maintenance);
            tables.insert(maintenance.epoch);
        } else if (IsRangeEntry(entry)) {
            ApplyRanges(catalog, entry);
        } else if (IsSlotProgressEntry(entry)) {
            auto progress = DecodeSlotProgressEntry(entry.payload);
            // A change after them made the positions durable. It can have
            // replaced a slot by another one of the same name.
            std::erase_if(progress.tables, [&](const auto& table) { return begun.Cover(table.epoch, index); });
            ApplySlotProgress(catalog, progress);
            for (const auto& table : progress.tables) tables.insert(table.epoch);
        }
        prefix = ExtendDirectoryLogPrefix(prefix, entry);
        position = entry.position;
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_REDO_AFTER_ENTRY_ONCE");
    }
    MakeTablesDurable(catalog, tables);
    log.RecordApplied(position, prefix);
    LogMessage(LogLevel::kInfo, LogComponent::kRecovery, "applied replicated writes from the log",
        {{"applied_index", std::to_string(position.index)}, {"tables", std::to_string(tables.size())}});
}

}  // namespace chunkdb
