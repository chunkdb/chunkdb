#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"
#include "durability_io.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {

// The most table bytes one peer request returns or one receiver holds.
inline constexpr std::size_t kReplicationPieceBytes = std::size_t{1} << 20U;
inline constexpr std::string_view kReplicationTreePrefix = "tables/";

class ReplicationTreeError final : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// A complete `tables/` tree, named by the SHA-256 of its records. The records
// have the order and encoding of the sealed inventory, so a member names its
// live tables without reading their contents again.
struct ReplicationTree {
    crypto::Sha256Digest digest{};
    std::uint64_t record_bytes = 0;
    std::uint64_t content_bytes = 0;
    friend bool operator==(const ReplicationTree&, const ReplicationTree&) = default;
};

struct ReplicationTreeRecord {
    std::string name{};
    bool directory = false;
    std::uint64_t size = 0;
    crypto::Sha256Digest digest{};
    // Where the record starts among the encoded records of its tree.
    std::uint64_t position = 0;
};

// The encoded records of `tree`, starting at `offset` of `file`.
struct ReplicationTreeRecords {
    std::filesystem::path file{};
    std::uint64_t offset = 0;
    ReplicationTree tree{};
};

// Table names and their epochs.
using TableNamespace = std::map<std::string, StoreId, std::less<>>;

void AppendTreeRecord(std::vector<std::uint8_t>& bytes, const ReplicationTreeRecord& record);

class ReplicationTreeDigest {
  public:
    ReplicationTreeDigest();
    // `encoded` can be any part of a record. `content` counts file bytes once.
    void Add(std::span<const std::uint8_t> encoded, std::uint64_t content);
    [[nodiscard]] ReplicationTree Finish();

  private:
    crypto::Sha256 hash_;
    ReplicationTree tree_{};
};

// Reads records one at a time with bounded memory. A pass from the first
// record to the end also checks the digest of the tree.
class ReplicationTreeReader {
  public:
    explicit ReplicationTreeReader(ReplicationTreeRecords records);
    std::optional<ReplicationTreeRecord> Next();
    void Seek(std::uint64_t position);

  private:
    void Take(std::size_t count);

    ReplicationTreeRecords records_;
    SharedFileHandle file_;
    ReplicationTreeDigest digest_;
    std::vector<std::uint8_t> buffer_{};
    std::size_t buffer_at_ = 0;
    std::vector<std::uint8_t> encoded_{};
    std::string previous_{};
    std::uint64_t position_ = 0;
    std::uint64_t content_ = 0;
    bool whole_ = true;
};

// Serve one piece of the records, or of the file contents. A content piece
// starts at byte `offset` of the file named by the record at `position` and
// continues through the files that follow it. Both throw
// std::invalid_argument for a position outside the tree.
[[nodiscard]] std::vector<std::uint8_t> ReadTreeRecords(const ReplicationTreeRecords& records,
    std::uint64_t offset, std::size_t limit);
[[nodiscard]] std::vector<std::uint8_t> ReadTreeContent(const ReplicationTreeRecords& records,
    const std::filesystem::path& tables, std::uint64_t position, std::uint64_t offset, std::size_t limit);

// kMetadata compares every name, type and size, and the contents that a
// managed start reads. Chunk images and WALs are then checked on load.
enum class ReplicationTreeCheck { kMetadata, kContents };
void CheckReplicationTree(const ReplicationTreeRecords& records, const std::filesystem::path& tables,
    ReplicationTreeCheck check);

// How much of a tree is in private storage and checked. Bytes that an earlier attempt
// left or that a local file has count as soon as they are found to fit. A file whose
// bytes prove wrong at its end counts no more, so the numbers can fall.
struct ReplicationTreeProgress {
    std::uint64_t bytes = 0;
    std::uint64_t files = 0;
    std::uint64_t total_files = 0;
};
using ReplicationTreeReport = std::function<void(const ReplicationTreeProgress&)>;

// The first two return exactly `limit` bytes, or throw. `report`, if any, learns of
// every piece.
struct ReplicationTreeSource {
    std::function<std::vector<std::uint8_t>(std::uint64_t offset, std::size_t limit)> records{};
    std::function<std::vector<std::uint8_t>(std::uint64_t position, std::uint64_t offset, std::size_t limit)> content{};
    ReplicationTreeReport report{};
};

// Makes `tree` complete in the member's private storage or throws. It also
// receives the names and epochs which the tree must hold.
using ReplicationTreeStager = std::function<void(const ReplicationTree&, const TableNamespace&)>;

// Staged trees live under `.chunkdb.lock/replication.trees/`. An unfinished
// one keeps every checked byte, so the next attempt fetches only the rest. It
// is also the starting point when the source moves to another tree. `local`
// names a file that may hold the same bytes, or returns an empty path.
void StageReplicationTree(const std::filesystem::path& root, const ReplicationTree& tree,
    const ReplicationTreeSource& source, const std::function<std::filesystem::path(std::string_view)>& local);
// Reads the files under `tables` and gives their records to `sink`, if any.
[[nodiscard]] ReplicationTree DescribeReplicationTree(const std::filesystem::path& tables,
    const AtomicFileSink& sink = {});
[[nodiscard]] std::filesystem::path StagedReplicationTables(const std::filesystem::path& root,
    const crypto::Sha256Digest& digest);
[[nodiscard]] ReplicationTreeRecords StagedReplicationRecords(const std::filesystem::path& root,
    const ReplicationTree& tree);
// Removes complete trees other than `keep`. With `reuse`, the files of an
// unused tree become the start of the next transfer if none is unfinished.
void PruneReplicationTrees(const std::filesystem::path& root, std::span<const crypto::Sha256Digest> keep, bool reuse);
// Removes the start of a transfer that a complete cut has made useless.
void DiscardUnfinishedReplicationTree(const std::filesystem::path& root);

}  // namespace chunkdb
