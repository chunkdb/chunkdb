#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <istream>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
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
void InitializeSharedDurabilityLog(const std::filesystem::path& table, const StoreId& epoch, std::uint8_t dims);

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
    [[nodiscard]] bool has_clean_close() const noexcept;
    [[nodiscard]] std::uint64_t settled_revision() const noexcept;
    [[nodiscard]] std::uint64_t Recover();

  private:
    struct State;
    std::unique_ptr<State> state_;
};

class SharedDurabilityLog {
  public:
    // Recovers native WALs before making the segment available for append.
    SharedDurabilityLog(const std::filesystem::path& table, const Geometry& geometry,
        const StoreId& epoch, FeatureFlags features, std::atomic<bool>& fenced,
        std::atomic<std::uint64_t>& syncs, std::atomic<std::uint64_t>& synced_writes,
        std::uint64_t previous_snapshot);

    // Called with exclusive table ownership and no active writers.
    void PublishRecovered(std::uint64_t revision);
    void PublishCleanClose(std::uint64_t revision, std::uint64_t snapshot);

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
    };

    void Submit(Request& request);
    void WriteGroup(Request* first);
    void PublishSettled(std::uint64_t revision, std::uint64_t snapshot);

    const std::filesystem::path path_;
    const StoreId epoch_;
    const std::uint8_t dims_;
    std::atomic<bool>& fenced_;
    std::atomic<std::uint64_t>& syncs_;
    std::atomic<std::uint64_t>& synced_writes_;
    // Only the leader accesses the stream and end after startup.
    WalAppendStream stream_;
    std::uint64_t end_ = 0U;
    std::uint64_t settled_revision_ = 0U;
    bool recovery_needs_publication_ = true;

    std::mutex mutex_;
    std::condition_variable completed_;
    Request* pending_ = nullptr;
    Request** pending_end_ = &pending_;
    bool leader_active_ = false;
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
    virtual void RecoveryWal(const ChunkCoord&) {}
};
void SetSharedDurabilityLogTestHook(SharedDurabilityLogTestHook* hook) noexcept;
#endif

}  // namespace chunkdb
