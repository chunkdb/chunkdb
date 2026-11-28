#include "chunkdb/table_catalog.hpp"

#include <algorithm>
#include <chrono>
#include <utility>

#include "change_feed.hpp"
#include "statement_control.hpp"

namespace chunkdb {
namespace {
[[noreturn]] void SnapshotWaitEnded(std::stop_token cancelled) {
    if (cancelled.stop_requested()) {
        CheckStatementCancellation();
        throw std::runtime_error("transaction snapshot cancelled");
    }
    throw TransactionConflictError(TxnConflictReason::kDuration, "transaction duration elapsed during snapshot capture");
}
[[noreturn]] void LeaseWaitEnded(std::stop_token cancelled) {
    if (cancelled.stop_requested()) {
        CheckStatementCancellation();
        throw std::runtime_error("transaction table admission cancelled");
    }
    throw TransactionConflictError(TxnConflictReason::kDuration, "transaction duration elapsed during table admission");
}

[[noreturn]] void TxnTableChanged(const Table& table) {
    throw TransactionConflictError(TxnConflictReason::kTableChanged,
        "table '" + table.name() + "' changed during the transaction");
}

Table::Lease RequireTxnSnapshotOwner(const CatalogTxnParticipant& participant, std::optional<Table::Lease> lease) {
    if (!lease || (participant.snapshot && !lease->store().OwnsTxnSnapshot(*participant.snapshot)))
        TxnTableChanged(*participant.table);
    return std::move(*lease);
}
}  // namespace

Table::AdmissionPause::~AdmissionPause() {
    if (!table_) return;
    table_->ResumeAdmission();
    if (auto* hook = table_->migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kAfterAdmissionResume, table_->name_);
}

void Table::ResumeAdmission() noexcept {
    {
        std::lock_guard lock(mutex_);
        // A concurrent feed or directory failure remains authoritative.
        const auto next = feed_cleanup_failed_.load(std::memory_order_acquire) ||
            migration_health_->failed.load(std::memory_order_acquire) ? State::kFailed : State::kOpen;
        state_.store(next, std::memory_order_seq_cst);
    }
    cv_.notify_all();
}

Table::AdmissionPause Table::PauseAdmission(std::stop_token cancelled) {
    auto self = shared_from_this();
    migration_health_->Check();
    const auto wait = [&](std::unique_lock<std::mutex>& lock, const auto& ready) {
        if (!cv_.wait(lock, cancelled, ready) || cancelled.stop_requested())
            throw std::runtime_error("backup cancelled");
    };
    {
        std::unique_lock lock(mutex_);
        wait(lock, [this] {
            return state_.load(std::memory_order_seq_cst) != State::kBusy ||
                feed_cleanup_failed_.load(std::memory_order_acquire);
        });
        migration_health_->Check();
        const auto state = state_.load(std::memory_order_seq_cst);
        if (state == State::kGone) throw TableNotFoundError("table was dropped during backup capture");
        if (state == State::kFailed || feed_cleanup_failed_.load(std::memory_order_acquire))
            throw FeedRecoveryRequiredError();
        state_.store(State::kBusy, std::memory_order_seq_cst);
    }
    AdmissionPause pause(std::move(self));
    cv_.notify_all();
    {
        std::unique_lock lock(mutex_);
        wait(lock, [this] {
            return active_leases_.load(std::memory_order_seq_cst) == 0U;
        });
        migration_health_->Check();
        if (feed_cleanup_failed_.load(std::memory_order_acquire)) throw FeedRecoveryRequiredError();
        store_->ThrowIfDurabilityPoisoned();
    }
    return pause;
}

std::vector<CatalogTxnSnapshot> TableCatalog::CaptureTxnSnapshots(
    std::chrono::milliseconds max_duration, std::stop_token cancelled) {
    if (max_duration.count() <= 0) throw std::invalid_argument("transaction duration must be positive");
    constexpr auto duration_cap = std::chrono::hours(24 * 365);
    const auto deadline = std::chrono::steady_clock::now() +
        std::min(max_duration, std::chrono::duration_cast<std::chrono::milliseconds>(duration_cap));
    // Keep directory membership and owners stable through both passes.
    // Ordinary mutations need no feature metadata admission.
    if (!feature_metadata_gate_.lock_until(deadline, cancelled)) SnapshotWaitEnded(cancelled);
    std::unique_lock metadata(feature_metadata_gate_, std::adopt_lock);
    migration_health_->Check();
    if (std::chrono::steady_clock::now() >= deadline) SnapshotWaitEnded(cancelled);
    std::vector<std::shared_ptr<Table>> tables;
    std::vector<std::string> fenced;
    {
        std::shared_lock lock(tables_mutex_);
        tables.reserve(tables_.size());
        for (const auto& [_, table] : tables_) tables.push_back(table);
        fenced.reserve(fenced_.size());
        for (const auto& [name, _] : fenced_) fenced.push_back(name);
    }
    std::sort(tables.begin(), tables.end(), [](const auto& first, const auto& second) {
        return first->store_id() < second->store_id();
    });
    std::vector<std::optional<Table::Lease>> leases;
    leases.reserve(tables.size());
    std::vector<CatalogTxnSnapshot> snapshots;
    snapshots.reserve(tables.size() + fenced.size());
    const auto busy = [](const std::string& name) {
        return std::make_exception_ptr(TransactionConflictError(TxnConflictReason::kSnapshotBusy,
            "table '" + name + "' could not join the completed snapshot cut"));
    };
    for (const auto& table : tables) {
        if (cancelled.stop_requested() || std::chrono::steady_clock::now() >= deadline) SnapshotWaitEnded(cancelled);
        auto& entry = snapshots.emplace_back(CatalogTxnSnapshot{.name = table->name(), .table = table});
        auto& lease = leases.emplace_back(table->TryAcquire());
        if (table->feed_cleanup_failed_.load(std::memory_order_acquire) ||
            table->state_.load(std::memory_order_seq_cst) == Table::State::kFailed) {
            entry.unavailable = std::make_exception_ptr(FeedRecoveryRequiredError());
        } else if (!lease) {
            entry.unavailable = busy(entry.name);
        } else {
            auto& store = lease->store();
            try { store.ThrowIfDurabilityPoisoned(); }
            catch (const std::runtime_error&) { entry.unavailable = std::current_exception(); }
            if (entry.unavailable) continue;
            auto snapshot = store.RegisterTxnSnapshot(deadline);
            if (store.write_producers_->Completed(store.version_clock_, snapshot->version()))
                entry.snapshot = std::move(snapshot);
            else entry.unavailable = busy(entry.name);
        }
    }
    // At the boundary between passes, every accepted store had already
    // completed its sampled revision. Its monotonic clock had not advanced
    // since registration. Keep only entries that certify that same instant.
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        auto& entry = snapshots[i];
        if (!entry.snapshot) continue;
        const auto next = leases[i]->store().version_clock_.load(std::memory_order_seq_cst);
        if (next - 1U == entry.snapshot->version()) continue;
        entry.snapshot.reset();
        entry.unavailable = busy(entry.name);
    }
    for (const auto& name : fenced) {
        try { (void)Require(name); }
        catch (const TableFencedError&) {
            snapshots.push_back({.name = name, .unavailable = std::current_exception()});
        }
    }
    if (cancelled.stop_requested() || std::chrono::steady_clock::now() >= deadline) SnapshotWaitEnded(cancelled);
    return snapshots;
}

std::optional<Table::Lease> Table::AcquireUntil(
    std::chrono::steady_clock::time_point deadline, std::stop_token cancelled) {
    for (;;) {
        if (cancelled.stop_requested() || std::chrono::steady_clock::now() >= deadline) LeaseWaitEnded(cancelled);
        migration_health_->Check();
        active_leases_.fetch_add(1, std::memory_order_seq_cst);
        const auto state = state_.load(std::memory_order_seq_cst);
        if (state == State::kOpen) return Lease(this, store_.get());
        ReleaseLease();
        if (state == State::kGone) return std::nullopt;
        if (state == State::kFailed || feed_cleanup_failed_.load(std::memory_order_acquire))
            throw FeedRecoveryRequiredError();
        if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
            hook->Run(MigrationTestHook::Point::kBeforeTxnLeaseWait, name_);
        std::unique_lock lock(mutex_);
        if (!cv_.wait_until(lock, cancelled, deadline, [this] {
                return state_.load(std::memory_order_seq_cst) != State::kBusy ||
                    feed_cleanup_failed_.load(std::memory_order_acquire);
            }) || cancelled.stop_requested()) LeaseWaitEnded(cancelled);
    }
}

Table::Lease TableCatalog::AcquireTxnTable(const CatalogTxnParticipant& participant,
    std::chrono::steady_clock::time_point deadline, std::stop_token cancelled) {
    const auto& table = participant.table;
    if (!table) throw std::invalid_argument("transaction table owner is missing");
    if (Find(table->name()) != table) TxnTableChanged(*table);
    auto lease = RequireTxnSnapshotOwner(participant, table->AcquireUntil(deadline, cancelled));
    lease.store().ThrowIfDurabilityPoisoned();
    return lease;
}

std::vector<CatalogTxnLease> TableCatalog::AcquireTxnTables(
    std::span<const CatalogTxnParticipant> participants,
    std::chrono::milliseconds max_duration, std::stop_token cancelled) {
    if (participants.empty()) throw std::invalid_argument("transaction table cohort is empty");
    if (max_duration.count() <= 0) throw std::invalid_argument("transaction duration must be positive");
    constexpr auto duration_cap = std::chrono::hours(24 * 365);
    const auto deadline = std::chrono::steady_clock::now() +
        std::min(max_duration, std::chrono::duration_cast<std::chrono::milliseconds>(duration_cap));
    for (const auto& participant : participants)
        if (!participant.table) throw std::invalid_argument("transaction table owner is missing");
    std::vector<CatalogTxnParticipant> ordered(participants.begin(), participants.end());
    std::sort(ordered.begin(), ordered.end(), [](const auto& first, const auto& second) {
        return first.table->store_id() < second.table->store_id();
    });
    for (std::size_t i = 1U; i < ordered.size(); ++i)
        if (ordered[i - 1U].table->store_id() == ordered[i].table->store_id())
            throw std::invalid_argument("transaction table cohort contains a duplicate epoch");
    if (!feature_metadata_gate_.lock_until(deadline, cancelled)) LeaseWaitEnded(cancelled);
    std::unique_lock metadata(feature_metadata_gate_, std::adopt_lock);
    migration_health_->Check();
    for (const auto& participant : ordered)
        if (Find(participant.table->name()) != participant.table) TxnTableChanged(*participant.table);
    // Declared after metadata so every partial cohort releases its leases
    // before another metadata owner can obtain admission.
    std::vector<CatalogTxnLease> leases;
    leases.reserve(ordered.size());
    for (const auto& participant : ordered) {
        auto lease = RequireTxnSnapshotOwner(participant, participant.table->AcquireUntil(deadline, cancelled));
        leases.push_back({participant.table, std::move(lease)});
    }
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeTxnCohortPublication, {});
    if (cancelled.stop_requested() || std::chrono::steady_clock::now() >= deadline) LeaseWaitEnded(cancelled);
    return leases;
}

}  // namespace chunkdb
