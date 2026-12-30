// CREATE SLOT, DROP SLOT and the first owner of a slot in a replication group
// with synchronous writes (docs/design/SYNCHRONOUS_WRITES.md, Slots). The log entry
// is the journal. Positions go through the log apart from this
// (ReplicationWrites::StageSlotProgress).

#include <array>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>

#include "change_feed.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feed_slot_records.hpp"
#include "feed_slots.hpp"
#include "replication_group.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "slot_watch.hpp"
#include "statement_control.hpp"
#include "user_registry.hpp"

namespace chunkdb {
namespace {

// Runs `fn` when the scope ends. `fn` must not throw.
template <typename Fn>
class ScopeExit {
  public:
    explicit ScopeExit(Fn fn) : fn_(std::move(fn)) {}
    ScopeExit(const ScopeExit&) = delete;
    ScopeExit& operator=(const ScopeExit&) = delete;
    ~ScopeExit() { fn_(); }

  private:
    Fn fn_;
};

ChangeEntry SlotChange(const Table& table, ChangeSlot::Action action, std::string_view name,
    std::optional<FeedSlotRecord> record) {
    ChangeEntry entry;
    auto& slot = entry.slots.emplace_back();
    slot.action = action;
    slot.epoch = table.store_id();
    slot.name = std::string(name);
    if (record) slot.record = EncodeSlotRecord(slot.epoch, table.geometry().dims(), std::move(*record));
    return entry;
}

}  // namespace

void TableCatalog::CreateFeedSlot(const std::shared_ptr<Table>& table, std::string_view name, bool if_not_exists,
    const FeedSlotFilters& filters, std::optional<std::string> owner, bool owner_given, std::uint32_t partitions) {
    if (!managed_writes_) {
        (void)table->CreateFeedSlot(name, if_not_exists, filters, std::move(owner), owner_given, partitions);
        return;
    }
    const auto wanted = Table::NewFeedSlot(name, filters, std::move(owner), partitions);
    const std::lock_guard ddl(table->ddl_mutex_);
    if (if_not_exists && table->KeepsFeedSlot(wanted, owner_given)) return;
    RequireUserFeedSlotName(name);
    {
        // What can refuse the slot does so before the table closes, too.
        const auto lease = table->Acquire();
        if (!lease) throw TableNotFoundError("table '" + table->name_ + "' was dropped");
        table->RequireNewFeedSlot(lease->store(), wanted);
    }
    MakeSlotChange(table, SlotChange(*table, ChangeSlot::Action::kCreate, name, wanted),
        [&](ChunkStore& store) { table->RequireNewFeedSlot(store, wanted); });
}

void TableCatalog::DropFeedSlot(const std::shared_ptr<Table>& table, std::string_view name, bool if_exists) {
    if (!managed_writes_) {
        table->DropFeedSlot(name, if_exists);
        return;
    }
    RequireValidFeedSlotName(name);
    const std::lock_guard ddl(table->ddl_mutex_);
    try {
        const auto lease = table->Acquire();
        if (!lease) throw TableNotFoundError("table '" + table->name_ + "' was dropped");
        (void)lease->store().feed_slots_->Get(name);
    } catch (const FeedSlotNotFoundError&) {
        if (!if_exists) throw;
        return;
    }
    MakeSlotChange(table, SlotChange(*table, ChangeSlot::Action::kDrop, name, std::nullopt));
}

std::string TableCatalog::BindFeedSlotOwner(SlotWatch& watch, const std::shared_ptr<Table>& table,
    std::uint64_t session_term, const std::function<void(std::string_view)>& authorize_owner) {
    if (!managed_writes_) return watch.BindOwner(authorize_owner);
    return watch.BindOwner(authorize_owner, [&](const std::string& name, const std::string& user) {
        ChangeDirectory(CatalogChange::kSlot, session_term, [&] {
            const std::lock_guard ddl(table->ddl_mutex_);
            {
                const auto lease = table->Acquire();
                if (!lease) throw TableNotFoundError("table '" + table->name_ + "' was dropped");
                // A watch of another partition can have been first.
                if (lease->store().feed_slots_->Get(name).owner) return;
            }
            FeedSlotRecord bound;
            bound.name = name;
            bound.owner = user;
            MakeSlotChange(table, SlotChange(*table, ChangeSlot::Action::kOwner, name, std::move(bound)),
                [&](ChunkStore& store) { store.feed_slots_->RequireOwnerRoom(name, user); });
        });
    });
}

std::shared_ptr<const SlotLeadership> TableCatalog::LeadSlots(std::uint64_t session_term, std::stop_token stop) const {
    if (!managed_writes_) return nullptr;
    // A watch can outlive the catalog for a moment while a server stops.
    const std::weak_ptr<ReplicationWrites> weak = replication_group_->writes;
    const auto writes = [weak] {
        auto found = weak.lock();
        if (!found) throw ReplicationWriteRefused("not_leader", {}, {});
        return found;
    };
    auto leadership = std::make_shared<SlotLeadership>();
    leadership->term = session_term;
    leadership->serving = [weak, session_term] {
        const auto found = weak.lock();
        return found && found->Serves(session_term);
    };
    leadership->refuse = [writes] { writes()->RefuseSlotWatch(); };
    leadership->await_progress = [writes, session_term, stop = std::move(stop)](const std::function<bool()>& reached) {
        writes()->AwaitSlotProgress(session_term, reached, stop);
    };
    return leadership;
}

void TableCatalog::MakeSlotChange(const std::shared_ptr<Table>& table, ChangeEntry entry,
    const std::function<void(ChunkStore&)>& admit) {
    using Action = ChangeSlot::Action;
    StopIndexBuild(*table);
    const auto options = table->Info().options;
    auto store = table->BeginExclusive();
    if (!store) throw TableNotFoundError("table '" + table->name_ + "' was dropped");
    const ScopeExit serving([&] { table->EndExclusive(std::move(store), options); });
    store->ThrowIfDurabilityPoisoned();
    if (admit) admit(*store);
    // As in Table::CreateFeedSlot, but the lock of evictions is free while this
    // thread waits for the log: an entry of another table can need one.
    store->StopMaintenanceThread();
    const ScopeExit maintenance([&] {
        try {
            store->StartMaintenanceThread();
        } catch (const std::exception& error) {
            store->PoisonDurability("cannot resume maintenance: " + std::string(error.what()));
        }
    });
    if (entry.slots.front().action == Action::kCreate) {
        if (!table->feed_)
            table->feed_ = std::make_shared<ChangeFeed>(table->store_id_, table->FeedBufferBytes(), store->resources_->feed_budget());
        // The history of the slot starts at this entry on every member. The table
        // is closed, so no chunk gets a WAL between this and the new record.
        const std::unique_lock eviction(store->resources_->stores_mutex_);
        table->PrepareFeedSlotBaseline(*store);
    }
    // A restart takes every write and position before the decision for durable.
    store->MakeAppliedDurable();
    const std::array<const ChunkStore*, 1U> stores{store.get()};
    entry = ReplicationWrites::DecideDefinition(stores, std::move(entry));
    const auto& change = entry.slots.front();
    auto record = DecodeSlotRecord(change);
    auto& slots = *store->feed_slots_;
    // No file names a revision above the reserved ones.
    if (change.position != 0U) store->ReserveReplicatedRevision(change.position);
    {
        // Eviction for another table reads without a lease whether slots exist.
        const std::unique_lock eviction(store->resources_->stores_mutex_);
        if (change.action == Action::kCreate) slots.CreateDecided(std::move(record.value()), change.position);
        else if (change.action == Action::kOwner) slots.SetDecidedOwner(change.name, record.value().owner.value());
        else slots.Drop(change.name, /*if_exists=*/true);
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_SLOT_AFTER_RECORDS_ONCE");
    if (change.action == Action::kDrop) {
        table->InvalidateFeedSlotClaims(change.name);
        slots.Retain();
    }
    // No chunk has this revision, so the clock takes it from here.
    if (change.position != 0U) (void)store->ApplyReplicatedProgress(change.position);
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "replicated slot changed",
        {{"table", table->name_}, {"slot", change.name},
            {"change", change.action == Action::kCreate ? "create" : change.action == Action::kDrop ? "drop" : "owner"}});
}

}  // namespace chunkdb
