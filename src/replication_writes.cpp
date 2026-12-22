#include "replication_writes.hpp"

#include <algorithm>
#include <exception>
#include <filesystem>
#include <fstream>
#include <limits>
#include <span>
#include <system_error>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_file_header.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_owner_bootstrap.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "txn_block_deltas.hpp"
#include "txn_requests.hpp"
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

// Cuts the native WAL of one chunk at its first invalid frame. Ordinary
// recovery calls bytes after an invalid frame damage. Here the frames after
// the applied position went out without a sync, in any order, and the log
// has them. The barrier after the redo syncs what is kept.
void RepairTail(const std::filesystem::path& table, const StoreManifest& manifest, const Geometry& geometry,
    const ChunkCoord& coord) {
    const auto path = ChunkWalPath(table, geometry, coord);
    if (std::filesystem::symlink_status(path).type() == std::filesystem::file_type::not_found) return;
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
        return;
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
          : "managed replication has fenced writes")),
      reason_(reason), leader_(std::move(leader)), endpoint_(std::move(endpoint)) {}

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
    : catalog_(catalog), election_(std::move(election)), options_(options), applied_term_(applied.term),
      applied_(applied.index) {}

ReplicationWrites::~ReplicationWrites() { Stop(); }

void ReplicationWrites::Start() {
    threads_.emplace_back([this](std::stop_token stop) { RunLog(std::move(stop)); });
    threads_.emplace_back([this](std::stop_token stop) { RunApply(std::move(stop)); });
    threads_.emplace_back([this](std::stop_token stop) { RunDurable(std::move(stop)); });
}

void ReplicationWrites::Stop() noexcept {
    if (std::exchange(stopped_, true)) return;
    for (auto& thread : threads_) thread.request_stop();
    threads_.clear();
    LoseLeadership("leader_changed");
    if (Failed()) return;
    try {
        MakeAppliedDurable();
    } catch (const std::exception& error) {
        // The log still holds every entry since the last recorded position.
        LogMessage(LogLevel::kWarn, LogComponent::kRecovery,
            "the last replicated writes stay in the log for the next start", {{"error", error.what()}});
    }
}

void ReplicationWrites::Refuse(std::string_view reason) const {
    const auto status = election_->Status();
    std::string endpoint;
    if (const auto* group = catalog_.replication_group(); group && group->membership) {
        const auto& members = group->membership->voters;
        const auto leader = std::ranges::find(members, status.leader, &ReplicationVoter::member);
        if (leader != members.end()) endpoint = leader->endpoint;
    }
    throw ReplicationWriteRefused(reason, status.leader, std::move(endpoint));
}

void ReplicationWrites::RequireLeader(std::uint64_t session_term) const {
    if (Failed()) Refuse("replication_fenced");
    if (const auto reason = election_->ApplicationFence(session_term); !reason.empty()) Refuse(reason);
    std::unique_lock lock(mutex_);
    // A new leader first applies everything its log inherited.
    if (serving_term_ == session_term) return;
    lock.unlock();
    Refuse("no_quorum");
}

std::size_t ReplicationWrites::Pending() const {
    std::lock_guard lock(mutex_);
    return pending_.size();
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
    struct Hold {
        ReplicationWrites& owner;
        const WriteClaims::Request& request;
        bool active = false;
        ~Hold() {
            if (!active) return;
            std::lock_guard lock(owner.mutex_);
            owner.claims_.Leave(request);
        }
    } hold{*this, *claims};
    {
        std::unique_lock lock(mutex_);
        if (serving_term_ != session_term) {
            lock.unlock();
            Refuse("not_leader");
        }
        const auto stop = StatementStopToken();
        if (!room_.wait_until(lock, stop, deadline, [&] {
                return serving_term_ != session_term ||
                    (pending_.size() < kMaxPendingEntries && pending_bytes_ < kMaxPendingBytes);
            }) || serving_term_ != session_term) {
            const bool lost = serving_term_ != session_term;
            lock.unlock();
            CheckStatementCancellation();
            Refuse(lost ? "not_leader" : "no_quorum");
        }
        claims_.Enter(claims);
        hold.active = true;
        const bool granted = claims->changed.wait_until(lock, stop, deadline,
            [&] { return claims->discarded || claims_.Granted(*claims); });
        if (!granted || claims->discarded) {
            const bool lost = claims->discarded;
            lock.unlock();
            CheckStatementCancellation();
            Refuse(lost ? "not_leader" : "no_quorum");
        }
    }

    ManagedCommit commit{.tables = std::move(tables), .deadline = Clock::now() + remaining, .request = request,
        .session_term = session_term, .claims = claims};
    ChunkStore::StageManagedCommit(*this, commit);
    if (!commit.pending) return std::nullopt;
    // The entry owns the claims now, whatever this statement does.
    hold.active = false;

    std::unique_lock lock(mutex_);
    auto& pending = *commit.pending;
    (void)pending.done.wait_for(lock, options_.quorum_timeout, [&] { return pending.state != PendingWrite::State::kWaiting; });
    const auto state = pending.state;
    const auto reason = pending.reason;
    lock.unlock();
    if (state != PendingWrite::State::kApplied) {
        const bool waiting = state == PendingWrite::State::kWaiting;
        throw ReplicationOutcomeUnknownError("write outcome unknown: " + std::string(
            waiting ? "no quorum confirmed it in time"
            : reason == "storage" ? "this member's replication log failed"
            : "the group's leadership changed before it was confirmed") +
            "; read the data or repeat the write with its ID", waiting ? std::string_view("quorum_timeout") : reason);
    }
    finish_edits(commit.tables, commit.decision);
    return std::move(commit.decision);
}

std::uint64_t ReplicationWrites::NextRevision(const ChunkStore& store) {
    auto& next = next_revision_[store.store_id()];
    next = std::max(next, store.ManagedRevisionFloor());
    if (next >= std::numeric_limits<std::uint64_t>::max() - 1U) throw std::overflow_error("chunk version clock exhausted");
    return next++;
}

void ReplicationWrites::Stage(ManagedCommit& commit, const WriteEntry& entry) {
    // Under the order mutex, with the chunks of the commit locked.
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
    auto pending = std::make_shared<PendingWrite>();
    pending->claims = commit.claims;
    pending->bytes = payload.size();
    if (entry.request)
        pending->request.emplace(entry.request->user, std::string(entry.request->id.begin(), entry.request->id.end()));

    // From here a stop cannot say "not applied".
    EnterStatementDecision();
    std::unique_lock lock(mutex_);
    std::string_view reason = "not_leader";
    if (serving_term_ == commit.session_term) {
        // Allocated first, so that a staged entry always has its waiter.
        const auto slot = pending_.try_emplace(std::numeric_limits<std::uint64_t>::max(), pending).first;
        if (pending->request) pending_requests_.insert(*pending->request);
        try {
            reason = election_->StageWrite(commit.session_term, std::move(payload), pending->position);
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
            commit.pending = std::move(pending);
            return;
        }
        if (pending->request) pending_requests_.erase(*pending->request);
    }
    lock.unlock();
    Refuse(reason);
}

void ReplicationWrites::Finish(PendingWrite& pending, PendingWrite::State state, std::string_view reason) noexcept {
    pending.state = state;
    pending.reason = reason;
    pending.done.notify_all();
    pending_bytes_ -= pending.bytes;
    room_.notify_all();
    if (pending.request) {
        pending_requests_.erase(*pending.request);
        requests_changed_.notify_all();
    }
}

void ReplicationWrites::LoseLeadership(std::string_view reason) noexcept {
    std::lock_guard lock(mutex_);
    serving_term_ = 0U;
    for (auto& item : pending_) Finish(*item.second, PendingWrite::State::kUnknown, reason);
    pending_.clear();
    claims_.Discard();
    room_.notify_all();
}

void ReplicationWrites::OpenSequence(std::uint64_t term) {
    std::scoped_lock lock(order_mutex_, mutex_);
    // A cut entry's numbers may be used again: no reader, feed or reply ever
    // carried them.
    next_revision_.clear();
    next_txn_ = catalog_.last_txn_.load() + 1U;
    serving_term_ = term;
}

void ReplicationWrites::Fail(const std::exception& error) noexcept {
    failed_.store(true, std::memory_order_release);
    election_->Fence();
    LoseLeadership("storage");
    try {
        LogMessage(LogLevel::kError, LogComponent::kRecovery,
            "a replicated write could not be stored or applied; this member is fenced until a restart",
            {{"applied_index", std::to_string(Applied())}, {"error", error.what()}});
    } catch (const std::exception&) {
        // The fence is in force; only the message is missing.
    }
}

void ReplicationWrites::ApplyEntry(TableCatalog& catalog, const WriteEntry& entry, bool redo) {
    std::vector<Table::Lease> leases;
    std::vector<ChunkStore*> stores;
    leases.reserve(entry.tables.size());
    stores.reserve(entry.tables.size());
    for (const auto& table : entry.tables) {
        if (table.chunks.empty()) {
            stores.push_back(nullptr);
            continue;
        }
        const auto found = catalog.Find(table.name);
        if (!found || found->store_id() != table.epoch)
            throw std::runtime_error("a replicated write names the unknown table '" + table.name + "'");
        auto lease = found->AcquireForApply();
        if (!lease) throw std::runtime_error("table '" + table.name + "' closed under a replicated write");
        stores.push_back(&lease->store());
        leases.push_back(std::move(*lease));
    }
    ChunkStore::ApplyManagedCommit(stores, entry, redo);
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

void ReplicationWrites::Apply(const DirectoryLogEntry& entry) {
    if (IsWriteEntry(entry)) {
        const auto write = DecodeWriteEntry(entry.payload);
        ApplyEntry(catalog_, write, /*redo=*/false);
        // After the tables changed and before the position moves, so that
        // whoever reads the position first and this set second syncs them.
        std::lock_guard lock(dirty_mutex_);
        for (const auto& table : write.tables)
            if (!table.chunks.empty()) dirty_.insert(table.name);
        if (dirty_entries_ == 0U) dirty_since_ = Clock::now();
        dirty_bytes_ += entry.payload.size();
        ++dirty_entries_;
    }
    applied_term_ = entry.position.term;
    applied_.store(entry.position.index, std::memory_order_release);
    if (IsWriteEntry(entry)) dirty_changed_.notify_all();
    std::lock_guard lock(mutex_);
    const auto found = pending_.find(entry.position.index);
    if (found == pending_.end() || found->second->position != entry.position) return;
    const auto pending = found->second;
    pending_.erase(found);
    Finish(*pending, PendingWrite::State::kApplied, {});
    claims_.Leave(*pending->claims);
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
    try {
        while (Applied() < progress.ready) {
            Apply(election_->ReadyEntry(Applied() + 1U));
            worked = true;
        }
    } catch (const std::exception& error) {
        Fail(error);
        return true;
    }
    // The term start is applied, and with it everything before it.
    if (progress.leading && serving == 0U && applied_term_ == progress.term) {
        OpenSequence(progress.term);
        worked = true;
    }
    return worked;
}

void ReplicationWrites::MakeTablesDurable(TableCatalog& catalog, const std::set<std::string>& tables) {
    for (const auto& name : tables) {
        const auto table = catalog.Find(name);
        auto lease = table ? table->AcquireForApply() : std::nullopt;
        if (!lease) throw std::runtime_error("table '" + name + "' closed before its writes were durable");
        lease->store().WalBarrier();
    }
    if (catalog.last_txn_.load() == 0U) return;
    PublishManagedTxnFiles(catalog.data_dir(), catalog.commit_owner_context_->scope(), catalog.last_txn_.load(),
        catalog.Requests().Records());
}

void ReplicationWrites::MakeAppliedDurable() {
    const std::lock_guard once(durable_mutex_);
    // Before the set: see Apply.
    const auto applied = Applied();
    std::set<std::string> tables;
    {
        std::lock_guard lock(dirty_mutex_);
        tables.swap(dirty_);
        dirty_bytes_ = dirty_entries_ = 0U;
    }
    try {
        MakeTablesDurable(catalog_, tables);
        election_->RecordApplied(applied, options_.retain_bytes);
    } catch (const std::exception&) {
        std::lock_guard lock(dirty_mutex_);
        dirty_.merge(tables);
        throw;
    }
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
        const auto seen = election_->Progress();
        if (Step()) continue;
        (void)election_->WaitForProgress(seen, std::nullopt, stop);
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
            Fail(error);
            return;
        }
        lock.lock();
    }
}

void ReplicationWrites::RepairTables(const std::filesystem::path& root, const ReplicationDirectoryLog& log) {
    std::map<std::string, std::set<ChunkCoord>> chunks;
    for (const auto& entry : log.entries().subspan(EntryOffset(log, log.applied() + 1U))) {
        if (!IsWriteEntry(entry)) continue;
        for (const auto& table : DecodeWriteEntry(entry.payload).tables)
            for (const auto& chunk : table.chunks) chunks[table.name].insert(chunk.coord);
    }
    for (const auto& [name, coords] : chunks) {
        RequireValidTableName(name);
        const auto table = root / "tables" / name;
        RequireNoPathLinks(root, table.lexically_relative(root));
        const auto manifest = ReadStoreManifest(table);
        if (!manifest) throw std::runtime_error("the replication log names the missing table '" + name + "'");
        const Geometry geometry(manifest->geometry, manifest->schema, *manifest->chunk_schema);
        for (const auto& coord : coords) RepairTail(table, *manifest, geometry, coord);
    }
}

void ReplicationWrites::Recover(TableCatalog& catalog, ReplicationDirectoryLog& log) {
    const auto entries = log.entries();
    auto committed = log.committed();
    // Only committed entries change a table, so a chunk at or above an
    // entry's revision proves that the entry, and all before it, committed.
    // The revisions of a table ascend in log order.
    for (auto index = log.last().index; index > committed; --index) {
        const auto& entry = entries[EntryOffset(log, index)];
        if (!IsWriteEntry(entry)) continue;
        const auto write = DecodeWriteEntry(entry.payload);
        const bool applied = std::ranges::any_of(write.tables, [&](const WriteEntryTable& table) {
            if (table.chunks.empty()) return false;
            const auto found = catalog.Find(table.name);
            if (!found || found->store_id() != table.epoch) return false;
            const auto lease = found->AcquireForApply();
            return lease && std::ranges::any_of(table.chunks, [&](const WriteEntryChunk& chunk) {
                return lease->store().ReadChunkState(chunk.coord).version >= table.revision;
            });
        });
        if (applied) committed = index;
    }
    log.Commit(committed);
    if (committed == log.applied()) return;

    std::set<std::string> tables;
    auto prefix = log.applied_prefix();
    auto position = log.applied_position();
    for (auto index = log.applied() + 1U; index <= committed; ++index) {
        const auto& entry = entries[EntryOffset(log, index)];
        if (IsWriteEntry(entry)) {
            const auto write = DecodeWriteEntry(entry.payload);
            ApplyEntry(catalog, write, /*redo=*/true);
            for (const auto& table : write.tables)
                if (!table.chunks.empty()) tables.insert(table.name);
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
