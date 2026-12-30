#include "txn_group.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <map>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_group_wal.hpp"
#include "commit_owner_bootstrap.hpp"
#include "feature_flags.hpp"
#include "populated_index_format.hpp"
#include "replication_group.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "txn_requests.hpp"
#include "wal_replay.hpp"
#include "wal_writer.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
namespace fs = std::filesystem;
constexpr std::size_t kGroupBytes = kWalTlvHeaderSize + kWalGroupRefBytes;
constexpr std::size_t kSlotHeader = kCommitCounterBytes + 24U;
enum class Phase : std::uint8_t { kIdle, kPrepared, kCommitted };

[[noreturn]] void Damage(const char* reason) {
    throw std::runtime_error(std::string("cross-table transaction: ") + reason);
}

struct Slot {
    CommitCounterRecord counter;
    std::uint64_t previous = 0U;
    // The transaction of the last record in the retained-ID inventory.
    std::uint64_t last_request = 0U;
    Phase phase = Phase::kIdle;
    CommitGroupDecision decision;
};

Bytes Encode(const CommitCounterRecord& counter, std::uint64_t previous, std::uint64_t last_request, Phase phase,
    std::span<const std::uint8_t> record = {}) {
    const auto reservation = SerializeCommitCounter(counter);
    Bytes bytes;
    bytes.reserve(kSlotHeader + record.size() + 4U);
    bytes.insert(bytes.end(), reservation.begin(), reservation.end());
    WriteLe64(bytes, previous);
    bytes.push_back(static_cast<std::uint8_t>(phase));
    bytes.resize(kSlotHeader - 8U, 0U);
    WriteLe64(bytes, last_request);
    bytes.insert(bytes.end(), record.begin(), record.end());
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

std::optional<Slot> ReadSlot(const fs::path& path, const std::optional<CommitOwnerScope>& scope) {
    const auto read_slot = [&] {
        return ReadOptionalRegularFile(path, kSlotHeader + kMaxCommitDecisionBytes + 4U, "cross-table transaction journal");
    };
    // First use publishes the slot, its owner, then the reservation. A reader
    // beside a live writer reads them in the order that keeps this evidence.
    auto raw = read_slot();
    const auto owner = ReadOptionalRegularFile(path.parent_path() / kTxnGroupOwner, kCommitCounterBytes,
        "cross-table transaction owner");
    if (owner && !raw) raw = read_slot();
    if (owner && !raw) Damage("missing transaction journal");
    if (!raw) return {};
    if (!scope || scope->role != CommitOwnerRole::kCatalog) Damage("missing catalog commit owner");
    if (owner && ParseCommitCounter(*owner, *scope) != CommitCounterRecord{*scope, scope->owner_id})
        Damage("invalid transaction owner");
    const auto& bytes = *raw;
    if (bytes.size() < kSlotHeader + 4U ||
        ReadLe32(bytes, bytes.size() - 4U) != Crc32(bytes.data(), bytes.size() - 4U))
        Damage("invalid journal length or checksum");
    Slot slot;
    slot.counter = ParseCommitCounter(std::span(bytes).first(kCommitCounterBytes), *scope);
    if (!owner && slot.counter.generation != 1U) Damage("missing transaction owner");
    slot.previous = ReadLe64(bytes, kCommitCounterBytes);
    slot.phase = static_cast<Phase>(bytes[kCommitCounterBytes + 8U]);
    slot.last_request = ReadLe64(bytes, kSlotHeader - 8U);
    if (slot.counter.counter_owner != scope->owner_id || slot.counter.generation != slot.counter.exclusive_ceiling ||
        slot.previous >= slot.counter.exclusive_ceiling || slot.last_request > slot.previous ||
        slot.phase > Phase::kCommitted ||
        std::any_of(bytes.begin() + kCommitCounterBytes + 9U, bytes.begin() + kSlotHeader - 8U,
            [](auto value) { return value != 0U; })) Damage("invalid counter or phase");
    if (slot.phase == Phase::kIdle) {
        if (bytes.size() != kSlotHeader + 4U) Damage("unexpected idle record");
        return slot;
    }
    slot.decision = ParseCommitGroupDecision(std::span(bytes).subspan(kSlotHeader, bytes.size() - kSlotHeader - 4U),
        scope->directory_id);
    const auto& decision = slot.decision;
    if (decision.txn <= slot.previous || decision.txn != slot.counter.exclusive_ceiling - 1U ||
        decision.durability != CommitGroupDurability::kSynced ||
        decision.versions.size() < (decision.request ? 1U : 2U) || decision.members.empty())
        Damage("invalid group decision");
    return slot;
}

// The inventory ends at the slot's last retained transaction, except that a
// committed group with an ID may have added its own record, whole or in part.
std::optional<TxnRequestsExtent> CheckRequests(const fs::path& root, const std::optional<Slot>& slot) {
    const auto path = root / kTxnRequestsFile;
    if (!slot) {
        if (fs::exists(fs::symlink_status(path))) Damage("missing transaction journal for retained IDs");
        return {};
    }
    auto requests = ReadTxnRequests(path, slot->counter.scope.directory_id);
    const auto last = requests ? requests->last_txn : 0U;
    const bool adding = slot->phase == Phase::kCommitted && slot->decision.request.has_value();
    if (last != slot->last_request && !(adding && last == slot->decision.txn))
        Damage("retained IDs are missing or damaged");
    if (requests && requests->file_bytes != requests->bytes && !(adding && last == slot->last_request))
        Damage("retained IDs have an invalid last record");
    return requests;
}

// A grouped frame is the native frame with a final GROUP TLV. Only the
// checked header changes. The independent body and its CRC are identical.
void SetTlvLength(Bytes& bytes, std::size_t at, std::size_t length) {
    bytes[at + 22U] = static_cast<std::uint8_t>(length);
    bytes[at + 23U] = static_cast<std::uint8_t>(length >> 8U);
    const auto end = at + kWalFrameFixedHeaderSize + length;
    const auto crc = Crc32(bytes.data() + at + kWalFrameMagicSize, end - at - kWalFrameMagicSize);
    for (unsigned i = 0; i < 4U; ++i) bytes[end + i] = static_cast<std::uint8_t>(crc >> (8U * i));
}

void AddGroup(Bytes& bytes, std::size_t at, const WalGroupRef& group) {
    if (bytes.size() < at + kWalFrameFixedHeaderSize + kWalFrameHeaderCrcSize ||
        bytes.size() - at > kMaxWalFrameBytes - kGroupBytes)
        throw std::invalid_argument("transaction member exceeds the grouped frame limit");
    const auto length = ReadLe16(bytes, at + 22U);
    const auto end = at + kWalFrameFixedHeaderSize + length;
    if (length > std::numeric_limits<std::uint16_t>::max() - kGroupBytes ||
        end + kWalFrameHeaderCrcSize > bytes.size() ||
        ReadLe32(bytes, end) != Crc32(bytes.data() + at + kWalFrameMagicSize, end - at - kWalFrameMagicSize))
        Damage("invalid native frame header");
    const auto ref = SerializeWalGroupRef(group);
    Bytes tlv;
    WriteLe16(tlv, kWalTlvGroup);
    WriteLe16(tlv, kWalGroupRefBytes);
    tlv.insert(tlv.end(), ref.begin(), ref.end());
    bytes.insert(bytes.begin() + static_cast<std::ptrdiff_t>(end), tlv.begin(), tlv.end());
    SetTlvLength(bytes, at, length + kGroupBytes);
}

Bytes NativeFrame(SharedFileHandle& input, const CommitGroupMember& member, const WalGroupRef& group) {
    if (member.frame_bytes > kMaxWalFrameBytes ||
        member.frame_bytes < kWalFrameFixedHeaderSize + kGroupBytes + kWalFrameHeaderCrcSize)
        Damage("invalid grouped frame extent");
    auto bytes = input.ReadAt(member.frame_offset, static_cast<std::size_t>(member.frame_bytes));
    if (bytes.size() != member.frame_bytes || crypto::Sha256Of(bytes) != member.frame_sha256)
        Damage("grouped WAL digest mismatch");
    const auto length = ReadLe16(bytes, 22U);
    const auto end = kWalFrameFixedHeaderSize + length;
    const auto ref = SerializeWalGroupRef(group);
    if (length < kGroupBytes || end + kWalFrameHeaderCrcSize > bytes.size() ||
        ReadLe16(bytes, end - kGroupBytes) != kWalTlvGroup ||
        ReadLe16(bytes, end - kGroupBytes + 2U) != kWalGroupRefBytes ||
        !std::equal(ref.begin(), ref.end(), bytes.data() + end - kWalGroupRefBytes))
        Damage("grouped WAL reference mismatch");
    bytes.erase(bytes.begin() + static_cast<std::ptrdiff_t>(end - kGroupBytes),
        bytes.begin() + static_cast<std::ptrdiff_t>(end));
    SetTlvLength(bytes, 0U, length - kGroupBytes);
    return bytes;
}

std::optional<ChunkIndexRecord> Retained(const fs::path& table, const Geometry& geometry,
    const CommitGroupMember& member) {
    const auto large = geometry.ChunkToLarge(member.coord);
    SharedFileInput inventory(table / kChunkIndexFileName);
    std::optional<IndexInventoryEntry> selected;
    const auto header = ReadIndexInventory(inventory, inventory.Size(), geometry, member.table_epoch,
        [&](const IndexInventoryEntry& entry) { if (entry.coord == large) selected = entry; });
    if (header.compaction_pending) Damage("unsettled coordinate inventory");
    if (!selected) return {};
    const auto wal = ChunkWalPath(table, geometry, member.coord);
    SharedFileInput log(wal.parent_path() / kChunkIndexFileName);
    auto retained = ReadChunkIndexEmptyBoundary(log, selected->committed_bytes, geometry,
        member.table_epoch, member.coord, log.Size());
    if (retained && retained->kind == ChunkIndexKind::kForget && retained->revision > header.retained_deletion_floor)
        Damage("unowned deletion floor");
    return retained;
}

CommitRollbackBase ReadBase(const fs::path& table, const Geometry& geometry, FeatureFlags features,
    const CommitGroupMember& member, const ChunkIndexRecord* retained, ChunkState& state) {
    CommitRollbackBase base;
    const auto path = ChunkDataPath(table, geometry, member.coord);
    if (fs::exists(fs::symlink_status(path))) {
        RequirePlainPath(path);
        const auto bytes = LoadChunkImageFile(path, geometry, member.coord, member.table_epoch, features);
        auto image = ParseChunkImage(bytes, geometry, member.coord, member.table_epoch, features);
        base = {CommitRollbackBaseKind::kImage, image.revision, image.commit_time_ms,
            image.schema_version, bytes.size(), crypto::Sha256Of(bytes)};
        state = {.version = image.revision, .payload = std::move(image.payload),
            .presence_bitmap = std::move(image.presence_bitmap), .vars = std::move(image.vars),
            .written = true, .commit_time_ms = image.commit_time_ms, .chunk_columns = std::move(image.chunk_columns)};
    }
    if (retained) {
        auto schema = base.schema_version;
        if (ApplyRetainedEmptyBase(geometry, *retained, state.version, state.commit_time_ms, schema,
                state.payload, state.presence_bitmap, state.vars, state.chunk_columns)) {
            if (base.kind == CommitRollbackBaseKind::kImage) Damage("superseded rollback image");
            if (retained->kind == ChunkIndexKind::kDeleted) {
                base = {CommitRollbackBaseKind::kRetainedEmpty, state.version, state.commit_time_ms, schema};
                state.written = true;
            }
        }
    }
    if (base.revision >= member.revision) Damage("rollback base covers the member");
    return base;
}

enum class Action { kRollback, kInstall, kInstalled };

struct Repair {
    fs::path wal;
    Action action;
};

// A synced transaction owns the entire suffix from the certified boundary.
// No other append or checkpoint can follow it before retirement.
Action CheckMember(const fs::path& table, const Geometry& geometry, FeatureFlags features, const fs::path& wal,
    const CommitGroupDecision& decision, std::size_t ordinal, bool committed) {
    const auto& member = decision.members[ordinal];
    if (member.kind != CommitGroupMemberKind::kChanged || member.dims != geometry.dims() ||
        member.schema_version > geometry.layout().schema().version ||
        member.certified_prefix.bytes != member.wal_before_bytes || member.frame_bytes > kMaxWalFrameBytes ||
        member.frame_bytes < kWalFrameFixedHeaderSize + kGroupBytes + kWalFrameHeaderCrcSize)
        Damage("invalid member context");
    RequireNoPathLinks(table, wal.lexically_relative(table));
    const auto retained = Retained(table, geometry, member);
    ChunkState base;
    if (ReadBase(table, geometry, features, member, retained ? &*retained : nullptr, base) != member.rollback_base)
        Damage("rollback base differs");
    if (!fs::exists(fs::symlink_status(wal))) {
        if (committed || member.wal_before_bytes) Damage("required WAL is missing");
        return Action::kRollback;
    }
    SharedFileInput input(wal);
    const auto size = input.Size();
    const auto end = member.frame_offset + member.frame_bytes;
    if (size < member.wal_before_bytes || size > end) Damage("unexpected WAL extent");
    const WalGroupRef ref{decision.id, decision.members.size(), ordinal};
    const auto validate = [&](const CommitGroupWalFrame& frame) {
        ValidateCommitGroupWalMember(decision, frame);
        if (frame.group != ref) Damage("wrong group ordinal");
    };
    const auto schema = member.rollback_base.schema_version;
    if (!committed) {
        if (member.wal_before_bytes != 0U) {
            const auto replay = ReplayWalPrefixForEvidence(input, member.wal_before_bytes, geometry,
                member.coord, member.table_epoch, features, std::move(base), schema, {}, member.certified_prefix);
            if (replay.revision >= member.revision) Damage("rollback prefix covers the member");
        }
        if (size != member.wal_before_bytes) {
            input.clear();
            input.seekg(0);
            bool grouped = false;
            const auto scan = ScanCommitGroupWal(input, size, geometry, member.coord, member.table_epoch,
                features, [&](const auto& frame) { validate(frame); grouped = true; });
            if (!grouped && scan.complete_bytes > member.frame_offset) Damage("unrelated frame after rollback cut");
        }
        return Action::kRollback;
    }
    const bool installed = size == end - kGroupBytes;
    if (!installed && size != end) Damage("committed member is incomplete");
    bool grouped = false;
    const auto replay = ReplayWalPrefixForEvidence(input, size, geometry, member.coord, member.table_epoch,
        features, std::move(base), schema, [&](const auto& frame) { validate(frame); grouped = true; },
        member.certified_prefix);
    if (replay.revision != member.revision || replay.commit_time_ms != member.commit_time_ms ||
        replay.schema_version != member.schema_version || grouped == installed)
        Damage("committed WAL identity differs");
    SharedFileHandle file(wal);
    if (!installed) {
        (void)NativeFrame(file, member, ref);
        return Action::kInstall;
    }
    auto frame = file.ReadAt(member.frame_offset, static_cast<std::size_t>(size - member.frame_offset));
    AddGroup(frame, 0U, ref);
    if (crypto::Sha256Of(frame) != member.frame_sha256) Damage("installed member differs from decision");
    return Action::kInstalled;
}

std::vector<Repair> CheckGroup(const fs::path& root, const Slot& slot) {
    const auto& decision = slot.decision;
    std::vector<Repair> repairs;
    repairs.reserve(decision.members.size());
    for (const auto& result : decision.versions) {
        RequireValidTableName(result.table_name);
        const auto table = root / "tables" / result.table_name;
        RequireNoPathLinks(root, table.lexically_relative(root));
        const auto manifest = ReadStoreManifest(table);
        if (!manifest || manifest->store_id != result.table_epoch || manifest->commit_owner != slot.counter.scope)
            Damage("table identity or owner differs");
        // The group owns a synced native suffix even on a shared-log table.
        // Its certified prefix can contain earlier materialized shared frames.
        RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite, kKnownFeatures);
        RequireFeature(manifest->features, *FindFeature("commit_groups"));
        const Geometry geometry(manifest->geometry, manifest->schema, *manifest->chunk_schema);
        const auto cuts = ReadWalRollbackCuts(table, geometry, result.table_epoch);
        std::map<ChunkCoord, std::uint64_t> rollback;
        const auto begin = repairs.size();
        while (repairs.size() < decision.members.size()) {
            const auto& member = decision.members[repairs.size()];
            if (member.table_epoch != result.table_epoch) break;
            if (member.revision != result.revision || cuts.contains(member.coord))
                Damage("member revision or rollback ownership differs");
            const auto wal = ChunkWalPath(table, geometry, member.coord);
            const auto action = CheckMember(table, geometry, manifest->features, wal, decision, repairs.size(),
                slot.phase == Phase::kCommitted);
            if (action == Action::kRollback) rollback.emplace(member.coord, member.wal_before_bytes);
            repairs.push_back({wal, action});
        }
        if ((begin == repairs.size()) != (result.revision == 0U)) Damage("missing table members");
        ValidateRollbackArchiveAliases(table, geometry, rollback);
    }
    if (repairs.size() != decision.members.size()) Damage("unowned group member");
    return repairs;
}

void Rollback(const fs::path& wal, std::uint64_t boundary) {
    if (boundary != 0U) {
        (void)ResizeWalPreservingLinks(wal, boundary, true);
        SyncFilePath(wal);
    } else {
        fs::remove(wal);
    }
    if (fs::exists(wal.parent_path())) SyncDirectoryPath(wal.parent_path());
    else SyncDirectoryPath(wal.parent_path().parent_path());
}

}  // namespace

void BindTxnGroupMember(CommitGroupMember& member, const fs::path& table, const Geometry& geometry,
    FeatureFlags features, const ChunkIndexRecord* retained, const WalGroupRef& group, Bytes& batch) {
    const auto wal = ChunkWalPath(table, geometry, member.coord);
    RequireNoPathLinks(table, wal.lexically_relative(table));
    ChunkState base;
    member.rollback_base = ReadBase(table, geometry, features, member, retained, base);
    if (member.wal_before_bytes) {
        SharedFileInput input(wal);
        if (input.Size() != member.wal_before_bytes) Damage("WAL changed before group append");
        const auto prefix = ReplayWalPrefixForEvidence(input, member.wal_before_bytes, geometry, member.coord,
            member.table_epoch, features, std::move(base), member.rollback_base.schema_version);
        if (prefix.revision >= member.revision) Damage("WAL revision covers new member");
        member.certified_prefix = {member.wal_before_bytes, prefix.sha256};
    }
    const auto header = member.wal_before_bytes ? 0U : ChunkWalHeaderBytes(member.dims);
    AddGroup(batch, header, group);
    member.frame_offset = member.wal_before_bytes + header;
    member.frame_bytes = batch.size() - header;
    member.frame_sha256 = crypto::Sha256Of(std::span(batch).subspan(header));
}

void InstallTxnGroupMember(const fs::path& wal, const CommitGroupMember& member, const WalGroupRef& group) {
    SharedFileHandle input(wal);
    if (input.Size() != member.frame_offset + member.frame_bytes) Damage("changed member extent");
    const auto frame = NativeFrame(input, member, group);
    AtomicWriteStream(wal, [&](const AtomicFileSink& sink) {
        std::array<std::uint8_t, 65536U> buffer{};
        crypto::Sha256 prefix;
        std::uint64_t offset = 0U;
        while (offset < member.frame_offset) {
            const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(), member.frame_offset - offset));
            auto piece = std::span(buffer).first(count);
            if (input.ReadAt(offset, piece) != count) Damage("short WAL prefix during installation");
            prefix.Update(piece);
            sink(piece);
            offset += count;
        }
        if (member.wal_before_bytes && prefix.Finish() != member.certified_prefix.sha256)
            Damage("WAL prefix changed during installation");
        sink(frame);
    }, true, true, nullptr, nullptr, true, [&] { input.Close(); });
}

std::uint64_t TxnGroupJournal::Open(const fs::path& root, const std::optional<CommitOwnerScope>& scope,
    TxnGroupOpen mode, std::vector<CommitGroupMember>* verified) {
    const auto path = root / kTxnGroupFile;
    auto slot = ReadSlot(path, scope);
    if (mode == TxnGroupOpen::kRecover && !verified) {
        CleanupAtomicTmpArtifacts(path);
        CleanupAtomicTmpArtifacts(root / kTxnGroupOwner);
        CleanupAtomicTmpArtifacts(root / kTxnRequestsFile);
    }
    // A live writer can be adding a record, and a reader serves no ID.
    auto requests = mode == TxnGroupOpen::kObserve && !verified ? std::nullopt : CheckRequests(root, slot);
    if (!slot) return 0U;
    if (slot->phase == Phase::kIdle) return slot->previous;
    const auto& decision = slot->decision;
    const auto last = slot->phase == Phase::kCommitted ? decision.txn : slot->previous;
    if (!verified && mode == TxnGroupOpen::kObserve) return last;
    if (!verified && mode == TxnGroupOpen::kSettled) Damage("pending group requires exclusive writer recovery");
    const auto repairs = CheckGroup(root, *slot);
    if (verified) {
        *verified = std::move(slot->decision.members);
        return last;
    }

    // Confirm a visible decision after a process crash before relying on
    // it across another crash. Re-sync already installed names as well.
    SyncFilePath(path);
    SyncDirectoryPath(root);
    for (std::size_t i = 0; i < repairs.size(); ++i) {
        const auto& repair = repairs[i];
        const auto& member = decision.members[i];
        switch (repair.action) {
            case Action::kRollback:
                Rollback(repair.wal, member.wal_before_bytes);
                break;
            case Action::kInstall:
                // Members install in order, so only the first one left can
                // have an interrupted copy of its WAL beside it.
                if (std::none_of(repairs.begin(), repairs.begin() + static_cast<std::ptrdiff_t>(i),
                        [](const Repair& earlier) { return earlier.action == Action::kInstall; }))
                    CleanupAtomicTmpArtifacts(repair.wal);
                InstallTxnGroupMember(repair.wal, member, {decision.id, repairs.size(), i});
                break;
            case Action::kInstalled:
                SyncFilePath(repair.wal);
                SyncDirectoryPath(repair.wal.parent_path());
                break;
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_RECOVERY_AFTER_MEMBER_ONCE");
    }
    if (slot->phase == Phase::kCommitted && decision.request) {
        // The decision keeps the result until the inventory durably has it.
        // A record that is there already is written again: after a failed
        // sync, another sync alone can succeed without storing its bytes.
        const auto file = root / kTxnRequestsFile;
        if (requests && requests->last_txn == decision.txn) requests->bytes = requests->last_offset;
        AppendTxnRequest(file, decision.directory_id, requests,
            SerializeCommitGroupDecision(RetainedTxnRequest(decision)));
        SyncDirectoryPath(root);
        slot->last_request = decision.txn;
    }
    AtomicWrite(path, Encode(slot->counter, last, slot->last_request, Phase::kIdle), true, true);
    return last;
}

TxnGroupJournal::TxnGroupJournal(TableCatalog& catalog, const CommitRequestBinding* request)
    : catalog_(catalog), requests_(request ? &catalog.Requests() : nullptr),
      path_(catalog.data_dir() / kTxnGroupFile), previous_(catalog.last_txn_.load()) {
    if (!catalog.process_lock_ || !catalog.commit_owner_context_)
        throw std::invalid_argument("cross-table transactions require an exclusive commit_groups directory");
    catalog.commit_owner_context_->RequireInactive();
    const auto& scope = catalog.commit_owner_context_->scope();
    const auto slot = ReadSlot(path_, scope);
    if (slot && (slot->phase != Phase::kIdle || slot->previous != previous_)) Damage("unsettled or changed journal");
    if (!slot && previous_ != 0U) Damage("missing transaction counter");
    if (request) decision.request = *request;
    if (slot) last_request_ = slot->last_request;
    counter_ = slot ? slot->counter : CommitCounterRecord{scope, scope.owner_id};
    if (counter_.exclusive_ceiling == std::numeric_limits<std::uint64_t>::max())
        Damage("transaction counter exhausted");
    decision.directory_id = scope.directory_id;
    decision.id = NewStoreId();
    decision.durability = CommitGroupDurability::kSynced;
    decision.created_ms = UnixMillisNow();
    decision.txn = counter_.exclusive_ceiling;
    const auto before = counter_;
    ++counter_.generation;
    ++counter_.exclusive_ceiling;
    ValidateCommitCounterSuccessor(before, counter_);
}

void TxnGroupJournal::Prepare(bool& visible) {
    if (requests_) requests_->Begin(decision);
    const auto record = SerializeCommitGroupDecision(decision);
    committed_ = Encode(counter_, previous_, last_request_, Phase::kCommitted, record);
    if (decision.txn == 1U) {
        // The only valid slot without its owner is this empty first-use
        // state. A lost journal after any reservation must stop startup.
        const CommitCounterRecord initial{counter_.scope, counter_.scope.owner_id};
        AtomicWrite(path_, Encode(initial, 0U, 0U, Phase::kIdle), true, true);
        const auto bytes = SerializeCommitCounter(initial);
        AtomicWrite(path_.parent_path() / kTxnGroupOwner, Bytes(bytes.begin(), bytes.end()), true, true);
    }
    AtomicWrite(path_, Encode(counter_, previous_, last_request_, Phase::kPrepared, record), true, true, &visible);
}

void TxnGroupJournal::Decide(bool& visible, std::chrono::steady_clock::time_point deadline) {
    AtomicWrite(path_, committed_, true, true, &visible,
        "CHUNKDB_FAILPOINT_TXN_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", true, [&] {
            if (std::chrono::steady_clock::now() >= deadline)
                throw TransactionConflictError(TxnConflictReason::kDuration, "transaction expired before group decision");
            EnterStatementDecision();
        });
}

void TxnGroupJournal::Retire(bool committed) {
    if (committed && requests_) {
        // While the slot still holds the decision, so that no crash leaves
        // the write without its ID.
        requests_->Append();
        last_request_ = decision.txn;
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_REQUEST_AFTER_APPEND_ONCE");
    }
    AtomicWrite(path_, Encode(counter_, committed ? decision.txn : previous_, last_request_, Phase::kIdle), true, true);
}

void TxnGroupJournal::Published() noexcept { catalog_.last_txn_.store(decision.txn); }
void TxnGroupJournal::Fence() noexcept {
    catalog_.txn_group_failed_.store(true);
    if (requests_) requests_->Fail();
}

std::string TxnGroupReply(const CommitGroupDecision& decision) {
    std::string reply;
    Protocol::AppendMapHeader(reply, 2U);
    Protocol::AppendBulk(reply, "txn");
    Protocol::AppendInteger(reply, decision.txn);
    Protocol::AppendBulk(reply, "versions");
    AppendTxnVersions(reply, decision);
    return reply;
}

void AppendTxnVersions(std::string& reply, const CommitGroupDecision& decision) {
    // The decision has them in epoch order. A restore changes the epochs, and a
    // repeat still gets the same reply.
    std::vector<const CommitTableResult*> by_name;
    by_name.reserve(decision.versions.size());
    for (const auto& result : decision.versions) by_name.push_back(&result);
    std::sort(by_name.begin(), by_name.end(),
        [](const auto* left, const auto* right) { return left->table_name < right->table_name; });
    Protocol::AppendMapHeader(reply, by_name.size());
    for (const auto* result : by_name) {
        Protocol::AppendBulk(reply, result->table_name);
        if (result->revision) Protocol::AppendInteger(reply, result->revision);
        else Protocol::AppendNull(reply);
    }
}

TxnGroupFiles BuildTxnGroupFiles(const CommitOwnerScope& scope, std::uint64_t last_txn, std::uint64_t last_request,
    const std::vector<std::vector<std::uint8_t>>& records) {
    if (last_request > last_txn || records.empty() != (last_request == 0U) ||
        last_txn == std::numeric_limits<std::uint64_t>::max())
        throw std::logic_error("retained IDs without their transactions");
    CommitCounterRecord counter{scope, scope.owner_id};
    const auto owner = SerializeCommitCounter(counter);
    counter.exclusive_ceiling = last_txn + 1U;
    counter.generation = counter.exclusive_ceiling;
    return {.slot = Encode(counter, last_txn, last_request, Phase::kIdle), .owner = Bytes(owner.begin(), owner.end()),
        .requests = records.empty() ? Bytes{} : EncodeTxnRequests(scope.directory_id, records)};
}

namespace {
void PublishIdleSlot(const fs::path& root, const CommitOwnerScope& scope, std::uint64_t last_txn,
    std::uint64_t last_request) {
    CommitCounterRecord counter{scope, scope.owner_id};
    if (!fs::exists(fs::symlink_status(root / kTxnGroupOwner))) {
        // As for a first transaction: only this empty state has no owner.
        AtomicWrite(root / kTxnGroupFile, Encode(counter, 0U, 0U, Phase::kIdle), true, true);
        const auto owner = SerializeCommitCounter(counter);
        AtomicWrite(root / kTxnGroupOwner, Bytes(owner.begin(), owner.end()), true, true);
    }
    counter.exclusive_ceiling = last_txn + 1U;
    counter.generation = counter.exclusive_ceiling;
    AtomicWrite(root / kTxnGroupFile, Encode(counter, last_txn, last_request, Phase::kIdle), true, true);
}
}  // namespace

void PublishManagedTxnFiles(const fs::path& root, const CommitOwnerScope& scope, std::uint64_t last_txn,
    const std::vector<Bytes>& records) {
    std::uint64_t last_request = 0U;
    if (!records.empty()) last_request = ParseCommitGroupDecision(records.back(), scope.directory_id).txn;
    // Application goes on meanwhile and adds a result before its counter.
    last_txn = std::max(last_txn, last_request);
    AtomicWrite(root / kTxnRequestsFile, EncodeTxnRequests(scope.directory_id, records), true, true);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_REQUESTS_AFTER_PUBLISH_ONCE");
    PublishIdleSlot(root, scope, last_txn, last_request);
}

void SettleManagedTxnFiles(const fs::path& root, const CommitOwnerScope& scope) {
    CleanupAtomicTmpArtifacts(root / kTxnRequestsFile);
    const auto requests = ReadTxnRequests(root / kTxnRequestsFile, scope.directory_id);
    if (!requests) return;
    if (requests->file_bytes != requests->bytes) Damage("retained IDs have an invalid last record");
    const auto slot = ReadSlot(root / kTxnGroupFile, scope);
    if (slot && slot->phase != Phase::kIdle) Damage("a replication group has an unsettled local decision");
    if (slot && slot->last_request == requests->last_txn) return;
    PublishIdleSlot(root, scope, std::max(slot ? slot->previous : 0U, requests->last_txn), requests->last_txn);
}

bool CheckManagedTxnFiles(const fs::path& root, const CommitOwnerScope& scope) {
    const auto requests = ReadTxnRequests(root / kTxnRequestsFile, scope.directory_id);
    const auto slot = ReadSlot(root / kTxnGroupFile, scope);
    if (requests && requests->file_bytes != requests->bytes) Damage("retained IDs have an invalid last record");
    if (slot && slot->phase != Phase::kIdle) Damage("a replication group has an unsettled local decision");
    // The results are published before the slot that names their end.
    if (!requests) {
        if (slot && slot->last_request != 0U) Damage("retained IDs are missing");
        return true;
    }
    return slot && slot->last_request == requests->last_txn;
}

bool IsTxnGroupFile(std::string_view name) noexcept {
    return name == kTxnGroupFile || name == kTxnGroupOwner || name == kTxnRequestsFile;
}

bool CheckTxnGroupFiles(const fs::path& root, const std::optional<CommitOwnerScope>& scope) {
    const auto slot = ReadSlot(root / kTxnGroupFile, scope);
    if (slot && slot->phase != Phase::kIdle) Damage("a backup has an unsettled decision");
    (void)CheckRequests(root, slot);
    return slot.has_value();
}

void RebindTxnGroupFiles(const fs::path& root, const CommitOwnerScope& source, const CommitOwnerScope& target,
    const std::map<CommitGroupId, CommitGroupId>& epochs) {
    const auto slot = ReadSlot(root / kTxnGroupFile, source);
    if (!slot) return;
    std::vector<Bytes> records;
    const auto extent = ReadTxnRequests(root / kTxnRequestsFile, source.directory_id,
        [&](Bytes&&, CommitGroupDecision&& result) {
            result.directory_id = target.directory_id;
            // A table that is not restored keeps its old epoch, which no table has.
            for (auto& version : result.versions)
                if (const auto epoch = epochs.find(version.table_epoch); epoch != epochs.end())
                    version.table_epoch = epoch->second;
            std::sort(result.versions.begin(), result.versions.end(),
                [](const auto& left, const auto& right) { return left.table_epoch < right.table_epoch; });
            records.push_back(SerializeCommitGroupDecision(result));
        });
    // A restore from an archive can keep the counter and no result.
    if (!extent && slot->last_request != 0U) Damage("a backup has no retained IDs");
    const auto files = BuildTxnGroupFiles(target, slot->previous, extent ? extent->last_txn : 0U, records);
    if (files.requests.empty()) fs::remove(root / kTxnRequestsFile);
    else AtomicWrite(root / kTxnRequestsFile, files.requests, true, true);
    AtomicWrite(root / kTxnGroupOwner, files.owner, true, true);
    AtomicWrite(root / kTxnGroupFile, files.slot, true, true);
}

TxnRequestLedger& TableCatalog::Requests() const {
    if (!requests_) throw std::invalid_argument("an ID needs the exclusive writer of the data directory");
    return *requests_;
}

std::string TableCatalog::CommitTxnGroup(std::vector<TxnGroupTable> tables, std::chrono::milliseconds remaining,
    const CommitRequestBinding* request, const CommitTxn* source) {
    if (request && source) throw std::logic_error("a replicated group takes no local ID");
    if (replication_group_ && replication_group_->writes)
        throw std::logic_error("a managed directory commits through its replication log");
    const auto deadline = std::chrono::steady_clock::now() + remaining;
    if (!commit_owner_context_)
        throw FeatureAdmissionError("feature_disabled", "commit_groups",
            "feature 'commit_groups' is disabled; use ENABLE FEATURE 'commit_groups'");
    const auto stop = StatementStopToken();
    {
        std::unique_lock lock(txn_group_mutex_);
        if (!txn_group_changed_.wait_for(lock, stop, remaining, [&] { return !txn_group_busy_; })) {
            CheckStatementCancellation();
            throw TransactionConflictError(TxnConflictReason::kDuration, "transaction expired during group admission");
        }
        if (txn_group_failed_.load()) throw TransactionRecoveryRequiredError();
        txn_group_busy_ = true;
    }
    struct Release {
        TableCatalog& catalog;
        ~Release() {
            {
                std::lock_guard lock(catalog.txn_group_mutex_);
                catalog.txn_group_busy_ = false;
            }
            // A failed group refuses every waiter, not only the next one.
            catalog.txn_group_changed_.notify_all();
        }
    } release{*this};
    CheckStatementCancellation();
    TxnGroupJournal journal(*this, request);
    return ChunkStore::CommitTransactionGroup(journal, std::move(tables), deadline, source);
}

}  // namespace chunkdb
