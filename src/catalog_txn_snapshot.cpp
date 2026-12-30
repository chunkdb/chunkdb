#include "chunkdb/table_catalog.hpp"
#include "chunkdb/server_defaults.hpp"

#include <algorithm>
#include <chrono>
#include <utility>

#include "change_feed.hpp"
#include "statement_control.hpp"
#include "table_part.hpp"
#include "wait_test_hook.hpp"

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
        "table '" + table.table_name() + "' changed during the transaction");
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
        application_paused_ = false;
        state_.store(next, std::memory_order_seq_cst);
    }
    cv_.notify_all();
}

Table::AdmissionPause Table::PauseAdmission(std::stop_token cancelled, bool application) {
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
        application_paused_ = application;
    }
    return pause;
}

std::optional<Table::AdmissionPause> Table::TryPauseAdmission(
    std::chrono::steady_clock::time_point deadline, std::stop_token cancelled) {
    auto self = shared_from_this();
    {
        std::lock_guard lock(mutex_);
        // An exclusive operation already waits for the lease of the caller.
        if (state_.load(std::memory_order_seq_cst) != State::kOpen ||
            feed_cleanup_failed_.load(std::memory_order_acquire)) return std::nullopt;
        state_.store(State::kBusy, std::memory_order_seq_cst);
    }
    AdmissionPause pause(std::move(self));
    {
        std::unique_lock lock(mutex_);
#ifdef CHUNKDB_FAILPOINTS
        if (active_leases_.load(std::memory_order_seq_cst) != 1U) WaitTestHook::Notify(WaitTestHook::Point::kLeases);
#endif
        if (!cv_.wait_until(lock, cancelled, deadline, [this] {
                return active_leases_.load(std::memory_order_seq_cst) == 1U;
            })) return std::nullopt;
    }
    return std::optional<AdmissionPause>(std::move(pause));
}

std::optional<Table::Lease> Table::TryAcquireForTransaction() {
    std::unique_lock lock(mutex_, std::try_to_lock);
    if (!lock.owns_lock() || state_.load(std::memory_order_seq_cst) != State::kOpen ||
        feed_cleanup_failed_.load(std::memory_order_acquire)) return std::nullopt;
    active_leases_.fetch_add(1, std::memory_order_seq_cst);
    return Lease(this, store_.get());
}

std::vector<CatalogTxnSnapshot> TableCatalog::CaptureTxnSnapshots(
    std::chrono::milliseconds max_duration, std::stop_token cancelled,
    const std::function<bool(const std::string&)>& reserve_entry, std::optional<std::uint64_t> range) {
    if (max_duration.count() <= 0) throw std::invalid_argument("transaction duration must be positive");
    const auto deadline = std::chrono::steady_clock::now() + std::min(max_duration, kMaxTxnDuration);
    std::vector<std::shared_ptr<Table>> tables;
    std::vector<std::optional<Table::Lease>> leases;
    std::vector<CatalogTxnSnapshot> snapshots;
    // Protect directory membership, without taking feature admission from
    // DDL that may wait for backup metadata or a table pin.
    std::shared_lock directory(tables_mutex_);
    migration_health_->Check();
    const auto admit = [&](const std::string& name) {
        if (cancelled.stop_requested() || std::chrono::steady_clock::now() >= deadline) SnapshotWaitEnded(cancelled);
        return !reserve_entry || reserve_entry(name);
    };
    // Another range can go to another group at any time, so a snapshot has one.
    for (const auto& [_, table] : tables_) {
        const auto* const part = table->part();
        const bool wanted = range ? part != nullptr && part->range == *range : part == nullptr;
        if (wanted && admit(table->table_name())) tables.push_back(table);
    }
    for (const auto& [name, fence] : fenced_) {
        const auto part = ParsePartName(name);
        const auto& table = part ? part->first : name;
        const bool wanted = range ? part && part->second == *range : !part;
        if (wanted && !tables_.contains(name) && admit(table)) snapshots.push_back({.name = table,
            .unavailable = std::make_exception_ptr(TableFencedError(FencedMessage(name, fence.reason)))});
    }
    const auto first_serving = snapshots.size();
    std::sort(tables.begin(), tables.end(), [](const auto& first, const auto& second) {
        return first->store_id() < second->store_id();
    });
    leases.reserve(tables.size());
    snapshots.reserve(first_serving + tables.size());
    const auto busy = [](const std::string& name) {
        return std::make_exception_ptr(TransactionConflictError(TxnConflictReason::kSnapshotBusy,
            "table '" + name + "' could not join the completed snapshot cut"));
    };
    for (const auto& table : tables) {
        if (cancelled.stop_requested() || std::chrono::steady_clock::now() >= deadline) SnapshotWaitEnded(cancelled);
        auto& entry = snapshots.emplace_back(CatalogTxnSnapshot{.name = table->table_name(), .table = table});
        auto& lease = leases.emplace_back(table->TryAcquireForTransaction());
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
        auto& entry = snapshots[first_serving + i];
        if (!entry.snapshot) continue;
        const auto next = leases[i]->store().version_clock_.load(std::memory_order_seq_cst);
        if (next - 1U == entry.snapshot->version()) continue;
        entry.snapshot.reset();
        entry.unavailable = busy(entry.name);
    }
    migration_health_->Check();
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
        const bool feed_failed = feed_cleanup_failed_.load(std::memory_order_acquire);
        if (state == State::kOpen && !feed_failed) return Lease(this, store_.get());
        ReleaseLease();
        if (state == State::kGone) return std::nullopt;
        if (state == State::kFailed || feed_failed)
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
    const auto deadline = std::chrono::steady_clock::now() + std::min(max_duration, kMaxTxnDuration);
    for (const auto& participant : participants)
        if (!participant.table) throw std::invalid_argument("transaction table owner is missing");
    std::vector<CatalogTxnParticipant> ordered(participants.begin(), participants.end());
    std::sort(ordered.begin(), ordered.end(), [](const auto& first, const auto& second) {
        return first.table->store_id() < second.table->store_id();
    });
    for (std::size_t i = 1U; i < ordered.size(); ++i)
        if (ordered[i - 1U].table->store_id() == ordered[i].table->store_id())
            throw std::invalid_argument("transaction table cohort contains a duplicate epoch");
    std::vector<CatalogTxnLease> leases;
    leases.reserve(ordered.size());
    const CatalogTxnParticipant* waited_for = nullptr;
    std::optional<Table::Lease> ready_lease;
    for (;;) {
        if (cancelled.stop_requested() || std::chrono::steady_clock::now() >= deadline) LeaseWaitEnded(cancelled);
        migration_health_->Check();
        const CatalogTxnParticipant* blocked = nullptr;
        {
            std::shared_lock directory(tables_mutex_);
            for (const auto& participant : ordered) {
                const auto found = tables_.find(participant.table->name());
                if (found == tables_.end() || found->second != participant.table) TxnTableChanged(*participant.table);
                auto lease = &participant == waited_for ? std::exchange(ready_lease, std::nullopt)
                                                        : participant.table->TryAcquireForTransaction();
                if (!lease) {
                    blocked = &participant;
                    break;
                }
                leases.push_back({participant.table, std::move(*lease)});
            }
        }
        if (!blocked) break;
        // A DDL operation or backup can drain tables in a different order.
        // Wait for the blocked table without holding any other lease.
        leases.clear();
        ready_lease.reset();
        ready_lease.emplace(RequireTxnSnapshotOwner(*blocked, blocked->table->AcquireUntil(deadline, cancelled)));
        waited_for = blocked;
    }
    for (std::size_t i = 0; i < ordered.size(); ++i)
        if (ordered[i].snapshot && !leases[i].lease.store().OwnsTxnSnapshot(*ordered[i].snapshot))
            TxnTableChanged(*ordered[i].table);
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeTxnCohortPublication, {});
    migration_health_->Check();
    if (cancelled.stop_requested() || std::chrono::steady_clock::now() >= deadline) LeaseWaitEnded(cancelled);
    return leases;
}

}  // namespace chunkdb
