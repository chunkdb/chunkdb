#include "txn_requests.hpp"

#include <stdexcept>
#include <system_error>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/wal_append_stream.hpp"
#include "durability_io.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'R', 'Q'};
// Superseded, expired and evicted records may take as much of the file as the
// live ones, and this much more, before an append rewrites it.
constexpr std::uint64_t kRewriteSlackBytes = 1024U * 1024U;

[[noreturn]] void Damage(const char* reason) {
    throw std::runtime_error(std::string("request ID inventory: ") + reason);
}

Bytes Header(const CommitGroupId& directory_id) {
    Bytes bytes;
    bytes.reserve(kTxnRequestsHeaderBytes);
    bytes.insert(bytes.end(), kMagic.begin(), kMagic.end());
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory_id.begin(), directory_id.end());
    bytes.resize(kTxnRequestsHeaderBytes - 4U, 0U);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

TxnRequestHold::Key KeyOf(const CommitRequestBinding& request) {
    return {request.user, std::string(request.id.begin(), request.id.end())};
}

}  // namespace

CommitGroupDecision RetainedTxnRequest(const CommitGroupDecision& decision) {
    if (!decision.request || decision.durability != CommitGroupDurability::kSynced || decision.versions.empty())
        throw std::logic_error("a retained result needs a synced commit with an ID");
    return {.directory_id = decision.directory_id, .id = decision.id, .durability = decision.durability,
        .txn = decision.txn, .created_ms = decision.created_ms, .request = decision.request, .tag = {},
        .members = {}, .versions = decision.versions};
}

std::optional<TxnRequestsExtent> ReadTxnRequests(const std::filesystem::path& path,
    const CommitGroupId& directory_id, const TxnRequestVisitor& visit) {
    if (std::filesystem::symlink_status(path).type() == std::filesystem::file_type::not_found) return {};
    RequirePlainPath(path);
    SharedFileHandle input(path);
    TxnRequestsExtent extent{.bytes = kTxnRequestsHeaderBytes, .file_bytes = input.Size(), .last_txn = 0U,
        .last_offset = kTxnRequestsHeaderBytes};
    if (extent.file_bytes < kTxnRequestsHeaderBytes ||
        input.ReadAt(0U, kTxnRequestsHeaderBytes) != Header(directory_id))
        Damage("invalid header");
    while (extent.file_bytes - extent.bytes >= kCommitRecordHeaderBytes) {
        Bytes record;
        CommitGroupDecision result;
        try {
            const auto header = input.ReadAt(extent.bytes, kCommitRecordHeaderBytes);
            const auto size = InspectCommitGroupRecordHeader(header, directory_id).record_bytes;
            if (size > extent.file_bytes - extent.bytes) break;
            record = input.ReadAt(extent.bytes, static_cast<std::size_t>(size));
            result = ParseCommitGroupDecision(record, directory_id);
        } catch (const std::invalid_argument&) {
            break;
        }
        // A complete record of another shape is never an interrupted append.
        if (!result.request || !result.members.empty() || result.tag || result.versions.empty() ||
            result.durability != CommitGroupDurability::kSynced || result.txn <= extent.last_txn)
            Damage("invalid record");
        extent.last_txn = result.txn;
        extent.last_offset = extent.bytes;
        extent.bytes += record.size();
        if (visit) visit(std::move(record), std::move(result));
    }
    return extent;
}

std::vector<std::uint8_t> EncodeTxnRequests(const CommitGroupId& directory_id,
    std::span<const std::vector<std::uint8_t>> records) {
    auto bytes = Header(directory_id);
    for (const auto& record : records) bytes.insert(bytes.end(), record.begin(), record.end());
    return bytes;
}

void AppendTxnRequest(const std::filesystem::path& path, const CommitGroupId& directory_id,
    const std::optional<TxnRequestsExtent>& extent, const std::vector<std::uint8_t>& record) {
    if (!extent) {
        AtomicWrite(path, EncodeTxnRequests(directory_id, std::span(&record, 1U)), true, true);
        return;
    }
    if (extent->file_bytes != extent->bytes) std::filesystem::resize_file(path, extent->bytes);
    WalAppendStream output(path, std::ios::binary | std::ios::app);
    if (output.is_open())
        output.write(reinterpret_cast<const char*>(record.data()), static_cast<std::streamsize>(record.size())).flush();
    output.close();
    if (!output.good())
        throw std::system_error(output.error(), std::generic_category(), "failed to append " + path.string());
    SyncFilePath(path);
}

TxnRequestHold::TxnRequestHold(TxnRequestHold&& other) noexcept
    : request_(std::move(other.request_)), retained_(std::move(other.retained_)),
      ledger_(std::exchange(other.ledger_, nullptr)), entry_(other.entry_) {}

TxnRequestHold::~TxnRequestHold() {
    if (ledger_ == nullptr) return;
    {
        std::lock_guard lock(ledger_->mutex_);
        ledger_->in_flight_.erase(entry_);
    }
    ledger_->changed_.notify_all();
}

TxnRequestLedger::TxnRequestLedger(std::filesystem::path file, std::chrono::milliseconds window, std::size_t max_bytes)
    : file_(std::move(file)), window_ms_(static_cast<std::uint64_t>(window.count())), max_bytes_(max_bytes) {
    if (window.count() <= 0 || max_bytes == 0U)
        throw std::invalid_argument("the request ID window and byte bound must be positive");
}

void TxnRequestLedger::Load(const CommitGroupId& directory_id) {
    std::lock_guard lock(mutex_);
    directory_id_ = directory_id;
    extent_ = ReadTxnRequests(file_, directory_id, [&](Bytes&& record, CommitGroupDecision&& result) {
        Stage({.key = KeyOf(*result.request), .record = std::move(record), .created_ms = result.created_ms,
            .txn = result.txn});
        AdoptLocked();
    });
    ExpireLocked(UnixMillisNow());
}

void TxnRequestLedger::Stage(Entry entry) {
    entry.charged = entry.record.size() + entry.key.first.size() + entry.key.second.size() + kTxnRequestOverheadBytes;
    pending_index_.clear();
    pending_.clear();
    pending_.push_back(std::move(entry));
    pending_index_.emplace(pending_.front().key, pending_.begin());
}

// Moves the staged result in. A newer result replaces an older one of the same
// ID, and the oldest leave until the bound holds.
void TxnRequestLedger::AdoptLocked() noexcept {
    const auto entry = pending_.begin();
    if (const auto old = index_.find(entry->key); old != index_.end()) DropLocked(old->second);
    charged_ += entry->charged;
    live_bytes_ += entry->record.size();
    // Splicing keeps the iterator the staged index node holds.
    entries_.splice(entries_.end(), pending_);
    index_.insert(pending_index_.extract(pending_index_.begin()));
    while (charged_ > max_bytes_ && !entries_.empty()) DropLocked(entries_.begin());
}

void TxnRequestLedger::DropLocked(Entries::iterator entry) noexcept {
    charged_ -= entry->charged;
    live_bytes_ -= entry->record.size();
    index_.erase(entry->key);
    entries_.erase(entry);
}

bool TxnRequestLedger::Expired(const Entry& entry, std::uint64_t now_ms) const noexcept {
    return now_ms > entry.created_ms && now_ms - entry.created_ms >= window_ms_;
}

void TxnRequestLedger::ExpireLocked(std::uint64_t now_ms) noexcept {
    while (!entries_.empty() && Expired(entries_.front(), now_ms)) DropLocked(entries_.begin());
}

void TxnRequestLedger::WaitLocked(std::unique_lock<std::mutex>& lock, const Key& key, Deadline deadline,
    const std::stop_token& stop) {
    if (!changed_.wait_until(lock, stop, deadline, [&] { return !in_flight_.contains(key); })) {
        lock.unlock();
        CheckStatementCancellation();
        throw TransactionConflictError(TxnConflictReason::kDuration,
            "the statement waited too long for the running commit with its ID; nothing was written by this statement");
    }
    if (uncertain_ && !pending_.empty() && pending_.front().key == key)
        throw WriteOutcomeUnknownError("the outcome of the commit with this ID is known after a writer restart",
            WriteOutcomeUnknownError::Stage::kTransactionCommitSync, /*restart_required=*/true);
}

std::optional<CommitGroupDecision> TxnRequestLedger::FindLocked(const Key& key) {
    const auto now = UnixMillisNow();
    ExpireLocked(now);
    const auto found = index_.find(key);
    if (found == index_.end()) return {};
    // A clock step can leave an expired result behind a newer one.
    if (Expired(*found->second, now)) {
        DropLocked(found->second);
        return {};
    }
    return ParseCommitGroupDecision(found->second->record, directory_id_);
}

TxnRequestHold TxnRequestLedger::Admit(CommitRequestBinding request, Deadline deadline, std::stop_token stop) {
    const auto key = KeyOf(request);
    std::unique_lock lock(mutex_);
    WaitLocked(lock, key, deadline, stop);
    if (auto retained = FindLocked(key)) {
        if (retained->request->fingerprint != request.fingerprint)
            throw TableArgumentError("id_reused", "the ID was used by a commit with other statements, parameters or tag");
        return {std::move(request), std::move(retained)};
    }
    TxnRequestHold hold(std::move(request), std::nullopt);
    hold.entry_ = in_flight_.insert(key).first;
    hold.ledger_ = this;
    return hold;
}

std::optional<CommitGroupDecision> TxnRequestLedger::Find(const Key& key, Deadline deadline, std::stop_token stop) {
    std::unique_lock lock(mutex_);
    WaitLocked(lock, key, deadline, stop);
    return FindLocked(key);
}

namespace {
TableArgumentError ResultTooLarge(std::size_t max_bytes) {
    return TableArgumentError("id_result_too_large",
        "the result this ID retains exceeds --request-id-max-bytes (" + std::to_string(max_bytes) + ")");
}
}  // namespace

void TxnRequestLedger::Begin(const CommitGroupDecision& decision) {
    Entry entry{.key = KeyOf(decision.request.value()),
        .record = SerializeCommitGroupDecision(RetainedTxnRequest(decision)), .created_ms = decision.created_ms,
        .txn = decision.txn};
    std::lock_guard lock(mutex_);
    directory_id_ = decision.directory_id;
    Stage(std::move(entry));
    if (pending_.front().charged > max_bytes_) {
        pending_index_.clear();
        pending_.clear();
        throw ResultTooLarge(max_bytes_);
    }
}

void TxnRequestLedger::Append() {
    // Only the running group changes the file and the staged result.
    const auto& record = pending_.front().record;
    std::unique_lock lock(mutex_);
    ExpireLocked(UnixMillisNow());
    auto extent = extent_;
    if (extent && extent->bytes + record.size() > kTxnRequestsHeaderBytes + 2U * (live_bytes_ + record.size()) + kRewriteSlackBytes) {
        // Lookups wait for this rare copy, which reads the live records.
        const auto header = Header(directory_id_);
        AtomicWriteStream(file_, [&](const AtomicFileSink& sink) {
            sink(header);
            for (const auto& entry : entries_) sink(entry.record);
            sink(record);
        }, true, true);
        extent->bytes = header.size() + live_bytes_;
    } else {
        lock.unlock();
        AppendTxnRequest(file_, directory_id_, extent, record);
        lock.lock();
        if (!extent) extent = TxnRequestsExtent{.bytes = kTxnRequestsHeaderBytes};
    }
    extent->last_offset = extent->bytes;
    extent->bytes += record.size();
    extent->file_bytes = extent->bytes;
    extent->last_txn = pending_.front().txn;
    extent_ = extent;
    AdoptLocked();
}

void TxnRequestLedger::RequireRoom(const CommitGroupDecision& decision) const {
    const auto& request = decision.request.value();
    if (SerializeCommitGroupDecision(RetainedTxnRequest(decision)).size() + request.user.size() + request.id.size() +
            kTxnRequestOverheadBytes > max_bytes_)
        throw ResultTooLarge(max_bytes_);
}

void TxnRequestLedger::Retain(const CommitGroupDecision& decision) {
    Entry entry{.key = KeyOf(decision.request.value()),
        .record = SerializeCommitGroupDecision(RetainedTxnRequest(decision)), .created_ms = decision.created_ms,
        .txn = decision.txn};
    std::lock_guard lock(mutex_);
    directory_id_ = decision.directory_id;
    Stage(std::move(entry));
    AdoptLocked();
    ExpireLocked(UnixMillisNow());
}

std::optional<CommitGroupDecision> TxnRequestLedger::Retained(const CommitRequestBinding& request) {
    std::lock_guard lock(mutex_);
    auto retained = FindLocked(KeyOf(request));
    if (retained && retained->request->fingerprint != request.fingerprint)
        throw TableArgumentError("id_reused", "the ID was used by a commit with other statements, parameters or tag");
    return retained;
}

void TxnRequestLedger::Fail() noexcept {
    std::lock_guard lock(mutex_);
    uncertain_ = true;
}

std::uint64_t TxnRequestLedger::LastTxn() const {
    std::lock_guard lock(mutex_);
    return extent_ ? extent_->last_txn : 0U;
}

std::vector<std::vector<std::uint8_t>> TxnRequestLedger::Records() {
    std::lock_guard lock(mutex_);
    ExpireLocked(UnixMillisNow());
    // A log replayed from an older position adds results behind newer ones.
    entries_.sort([](const Entry& lhs, const Entry& rhs) { return lhs.txn < rhs.txn; });
    std::vector<Bytes> records;
    records.reserve(entries_.size());
    for (const auto& entry : entries_) records.push_back(entry.record);
    return records;
}

}  // namespace chunkdb
