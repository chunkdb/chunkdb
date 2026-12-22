#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"
#include "replication_log_entry.hpp"

namespace chunkdb {

class WalAppendStream;

inline constexpr std::string_view kReplicationSegmentsName = "chunkdb.replication.segments";
inline constexpr std::uint64_t kReplicationSegmentBytes = 16U * 1024U * 1024U;

// The append-only entry files of a version 4 directory log
// (docs/storage-format/replication-log.md). One write and one sync cover a
// batch. A batch that starts below the current end replaces the suffix.
class ReplicationLogSegments {
  public:
    ReplicationLogSegments(std::filesystem::path root, const StoreId& directory, const crypto::Sha256Digest& membership);
    ~ReplicationLogSegments();
    ReplicationLogSegments(const ReplicationLogSegments&) = delete;
    ReplicationLogSegments& operator=(const ReplicationLogSegments&) = delete;

    // Removes what an interrupted conversion left and starts segment `number`
    // with these entries, which follow `base`.
    void Create(std::uint64_t base, std::span<const DirectoryLogEntry> entries, std::uint64_t number = 1U);

    struct Contents {
        // Contiguous entries after the base.
        std::vector<DirectoryLogEntry> entries{};
        // The highest commit index a batch carried. Only a hint.
        std::uint64_t commit = 0U;
        // Bytes of an interrupted last append, which was never acknowledged.
        std::uint64_t torn_bytes = 0U;
    };
    // Reads the segments from `first`. Throws for any damage but a torn last
    // batch. Changes no file.
    [[nodiscard]] Contents Load(std::uint64_t first, std::uint64_t base);
    // The exclusive writer replaces the last segment with a synced copy of
    // the batches that Load accepted, removes retired segments and opens the
    // last one for appends. Syncing it in place would not do: after a failed
    // sync the page cache can hold bytes that no later sync writes.
    void Repair();

    // The batch that puts `entries` right after the entry `previous`.
    [[nodiscard]] static std::vector<std::uint8_t> EncodeBatch(std::uint64_t previous, std::uint64_t commit,
        std::span<const DirectoryLogEntry> entries);
    // The entries of exactly one such batch, which also crosses the network.
    [[nodiscard]] static std::vector<DirectoryLogEntry> DecodeBatch(const std::vector<std::uint8_t>& bytes,
        std::uint64_t previous);
    // Appends and syncs. After an error the end of the log is unknown and
    // only another Load may use it.
    void Append(std::uint64_t previous, std::span<const std::uint8_t> batch);

    // The first segment that a log starting at `base` still needs.
    [[nodiscard]] std::uint64_t FirstFor(std::uint64_t base) const;
    // Once the header names `first`, earlier segments have no owner.
    void Retire(std::uint64_t first);
    [[nodiscard]] std::uint64_t first() const { return files_.front().number; }
    // The number that no segment has used yet.
    [[nodiscard]] std::uint64_t next() const { return files_.back().number + 1U; }

  private:
    struct File {
        std::uint64_t number = 0U;
        // The entry that precedes its first batch.
        std::uint64_t previous = 0U;
    };
    [[nodiscard]] std::filesystem::path Path(std::uint64_t number) const;
    void Start(std::uint64_t number, std::uint64_t previous);
    [[nodiscard]] std::vector<std::uint8_t> Header(std::uint64_t number, std::uint64_t previous) const;

    const std::filesystem::path directory_path_;
    const StoreId directory_;
    const crypto::Sha256Digest membership_;
    std::vector<File> files_{};
    std::unique_ptr<WalAppendStream> output_;
    std::uint64_t output_bytes_ = 0U;
    // The last segment as Load accepted it, until Repair.
    std::vector<std::uint8_t> loaded_{};
};

}  // namespace chunkdb
