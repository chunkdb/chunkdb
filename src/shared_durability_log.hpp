#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <istream>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/wal_append_stream.hpp"

namespace chunkdb {

inline constexpr std::string_view kSharedDurabilityDirectory = ".chunkdb.durability";
inline constexpr std::string_view kSharedDurabilitySegment = "segment-0000000000000001";
inline constexpr std::string_view kSharedDurabilitySettled = "settled";

// Prepare the empty log before publishing a manifest that claims it, under
// exclusive table ownership. May resume a matching empty segment left by
// interrupted preparation. A marked table requires its segment at open.
void InitializeSharedDurabilityLog(const std::filesystem::path& table, const StoreId& epoch, std::uint8_t dims,
    bool preallocate, std::uint64_t segment_bytes = kDefaultSharedDurabilitySegmentBytes);
// An exclusive writer may discard a checked, unclaimed initial preparation
// after confirming that no feature decision can claim it.
void RemoveSharedDurabilityPreparation(const std::filesystem::path& table, const StoreId& epoch, std::uint8_t dims);
// The caller has durably published a native manifest and still owns the table.
void RetireConvertedSharedDurabilityLog(const std::filesystem::path& table);
void RequireValidSharedDurabilitySegmentBytes(std::uint64_t segment_bytes);

struct MaterializedDurabilityCut {
    std::string segment_name{};
    std::vector<std::uint8_t> segment{};
    std::vector<std::uint8_t> settled{};
};

// A private copy whose native files already cover the cut starts with an
// empty log, a settled native frontier and a clean-close certificate.
[[nodiscard]] MaterializedDurabilityCut BuildMaterializedDurabilityCut(const StoreId& epoch,
    std::uint8_t dims, std::uint64_t revision, std::uint64_t snapshot);

struct SharedDurabilityWal {
    std::unique_ptr<std::istream> input{};
    std::uint64_t bytes = 0U;
    bool needs_repair = false;
};

// An offline observation. The table must stay exclusively owned or
// quiescent, and a WAL view must be consumed before the plan is destroyed.
class SharedDurabilityRecovery {
  public:
    SharedDurabilityRecovery(const std::filesystem::path& table, const Geometry& geometry,
        const StoreId& epoch, FeatureFlags features, std::optional<std::uint64_t> previous_snapshot = std::nullopt);
    ~SharedDurabilityRecovery();
    [[nodiscard]] std::vector<ChunkCoord> RedoCoordinates() const;
    [[nodiscard]] SharedDurabilityWal OpenWal(const ChunkCoord& coord,
        std::optional<std::uint64_t> rollback_cut = std::nullopt) const;
    [[nodiscard]] bool has_torn_group() const noexcept;
    [[nodiscard]] const std::filesystem::path& active_path() const noexcept;
    [[nodiscard]] bool has_clean_close() const noexcept;

  private:
    friend class SharedDurabilityLog;
    friend class SharedDurabilitySettlement;
    // `removed` names a chunk whose files the caller takes out of the table.
    // It and other chunks may then have a damaged native WAL that no redo
    // needs; those WALs stay as they are.
    [[nodiscard]] std::uint64_t Recover(bool keep_padding, const ChunkCoord* removed = nullptr);
    struct State;
    std::unique_ptr<State> state_;
};

// Empties the log of a stopped table for an offline tool that takes one
// chunk's native files away. The caller holds the exclusive writer lock.
class SharedDurabilitySettlement {
  public:
    // Brings every native WAL up to the log, as a writer start does. Throws
    // when the log holds writes of `removed` that its WAL cannot take.
    // `snapshot` is the table's persisted snapshot generation.
    SharedDurabilitySettlement(const std::filesystem::path& table, const Geometry& geometry, const StoreId& epoch,
        FeatureFlags features, std::uint64_t snapshot, const ChunkCoord& removed);
    // Certifies the native files and retires all redo, before the chunk's
    // files go: redo left behind would bring the chunk back or refuse to
    // open. `issued_revision` is at or above every revision the table issued.
    void Publish(std::uint64_t issued_revision);

  private:
    const StoreId epoch_;
    const std::uint8_t dims_;
    std::optional<SharedDurabilityRecovery> recovery_;
    std::uint64_t end_ = 0U;
};

class SharedDurabilityLog {
  public:
    // Recovers native WALs before admitting appends. With no previous snapshot,
    // the caller has just activated an empty log under exclusive admission.
    SharedDurabilityLog(const std::filesystem::path& table, const Geometry& geometry,
        const StoreId& epoch, FeatureFlags features, std::atomic<bool>& fenced,
        std::atomic<std::uint64_t>& syncs, std::atomic<std::uint64_t>& synced_writes,
        std::optional<std::uint64_t> previous_snapshot, std::function<void()> request_reclamation,
        WalDurabilityTiming* timing, bool preallocate, std::uint64_t segment_bytes);

    // Called with exclusive table ownership and no active writers.
    void PublishRecovered(std::uint64_t revision);
    void PublishCleanClose(std::uint64_t revision, std::uint64_t snapshot);

    // One maintenance task, or exclusive close, owns reclamation. Private
    // successor preparation drops the barrier lock and reacquires it before
    // publication. The caller then completes producers and syncs their WALs.
    [[nodiscard]] bool BeginReclamation(bool under_pressure, std::unique_lock<std::mutex>& barrier_lock);
    void RetirePrefix(std::uint64_t revision);
    void FinishRetiredUnlinks();

    // The caller owns the chunk lock and retains the bytes until return.
    void Append(const ChunkCoord& coord, std::uint64_t boundary, std::span<const std::uint8_t> frame);
    // The native WAL and namespace are already synced under the chunk lock.
    // Once this returns, checkpoint publication may remove that WAL.
    void Cover(const ChunkCoord& coord);

  private:
    struct Request {
        ChunkCoord coord{};
        std::uint64_t boundary = 0U;
        std::span<const std::uint8_t> frame{};
        Request* next = nullptr;
        bool committed = false;
        bool record_attempted = false;
        std::chrono::steady_clock::time_point enqueued_at{};
    };

    void Submit(Request& request);
    void WakePending() noexcept;
    [[nodiscard]] bool WriteGroup(Request* first, std::chrono::steady_clock::time_point detached_at);
    void PublishSettled(std::uint64_t end, std::uint64_t revision, std::uint64_t snapshot);
    void RemoveRetiredSegments(bool sync_cut);

    const std::filesystem::path directory_;
    const StoreId epoch_;
    const std::uint8_t dims_;
    std::atomic<bool>& fenced_;
    std::atomic<std::uint64_t>& syncs_;
    std::atomic<std::uint64_t>& synced_writes_;
    const std::function<void()> request_reclamation_;
    WalDurabilityTiming* const timing_;
    const std::uint64_t segment_target_;
    const bool preallocate_;
    // Accessed by the leader, or during rotation with the leader excluded.
    std::filesystem::path path_;
    WalAppendStream stream_;
    std::uint64_t end_ = 0U;
    // The physical end is the greater of this and the last synced group end.
    std::uint64_t opened_size_ = 0U;
    std::uint64_t next_notice_ = 0U;
    // Only the serialized barrier and exclusive open and close use these.
    std::uint64_t segment_ = 1U;
    std::uint64_t first_required_ = 1U;
    std::uint64_t settled_end_ = 0U;
    std::uint64_t settled_revision_ = 0U;
    std::uint64_t settled_snapshot_ = 0U;
    bool retired_unlinks_pending_ = false;
    bool retired_unlinks_need_sync_ = false;
    bool recovery_needs_publication_ = true;

    std::mutex mutex_;
    // The detached group and the pending list have separate waiters. Flip
    // on detach. A completed request never waits again, even if the next
    // group finishes before it reacquires mutex_.
    std::array<std::condition_variable, 2> groups_;
    std::size_t pending_group_ = 0U;
    std::condition_variable rotation_;
    Request* pending_ = nullptr;
    Request** pending_end_ = &pending_;
    bool leader_active_ = false;
    bool rotation_waiting_ = false;
    std::exception_ptr failure_{};
    bool rollback_failed_ = false;
};

#ifdef CHUNKDB_FAILPOINTS
struct SharedDurabilityLogTestHook {
    virtual ~SharedDurabilityLogTestHook() = default;
    // Queued runs with the queue lock held. It must not wait for a writer.
    virtual void Queued() noexcept = 0;
    virtual void BeforeSync() noexcept = 0;
    virtual void BeforeWalReplace(const std::filesystem::path&) {}
    virtual void RecoveryScan(std::uint64_t) {}
    virtual void BeforeReadOnlyCertificate() {}
    virtual void RecoveryWal(const ChunkCoord&) {}
    virtual void BeforeSuccessorPadding() {}
    // RotationWaiting runs with the queue lock held.
    virtual void RotationWaiting() noexcept {}
    virtual std::uint64_t SegmentTargetBytes(std::uint64_t target) const noexcept { return target; }
};
void SetSharedDurabilityLogTestHook(SharedDurabilityLogTestHook* hook) noexcept;
void RunSharedDurabilityReadOnlyCertificateHook();
#endif

}  // namespace chunkdb
