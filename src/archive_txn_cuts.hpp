#pragma once

#include <cstddef>
#include <cstdint>
#include <set>
#include <string>
#include <vector>

#include "chunkdb/change_feed.hpp"
#include "chunkdb/chunk_store.hpp"

namespace chunkdb {

// A restore from a WAL archive starts with one cut for each table. Here the
// cuts fall until every commit over several tables is in all of its restored
// tables or in none (docs/design/WAL_ARCHIVE.md, Commits over several tables).

// The epochs of the tables that a commit changed, in ascending order.
using ArchiveTxnTables = std::vector<StoreId>;

// Keeps each table list once. The commits point to the lists.
class ArchiveTxnLists {
  public:
    [[nodiscard]] const ArchiveTxnTables* Intern(const CommitTxn& txn);

  private:
    std::set<ArchiveTxnTables> lists_;
};

// A commit over several tables, as the frames of one of them name it.
struct ArchiveTxnCommit {
    std::uint64_t txn = 0U;
    std::uint64_t revision = 0U;
    const ArchiveTxnTables* tables = nullptr;
};

// The seal that supplies the names of the restored tables.
struct ArchiveTxnCatalog {
    std::uint64_t last_txn = 0U;
    // Every table that the seal names, restored or not.
    std::set<StoreId> epochs{};
    // A fenced name without an epoch: a missing epoch can be this table.
    bool unknown_epoch = false;
    // Tables that only later seals of the chain name.
    std::set<StoreId> later{};
    // The restore takes one table. It leaves out a newer table too, so a lower
    // cut would keep nothing whole.
    bool one_table = false;
};

struct ArchiveTxnTable {
    StoreId epoch{};
    std::string name{};
    // The cut that the restore point selects, then the aligned one.
    std::uint64_t cut = 0U;
    // `last_txn` of the seal that certifies the cut: the table has a frame of
    // every commit through it that names the table.
    std::uint64_t sealed_txn = 0U;
    // The transactions of a follower are those of its source. The seals say
    // nothing about them.
    bool follower = false;
    // The commits above the backup's revision through the certifying seal.
    std::vector<ArchiveTxnCommit> commits{};
};

// A cut that fell because `txn` is not whole at the restore point.
struct ArchiveMovedCut {
    std::string table{};
    std::uint64_t from = 0U;
    std::uint64_t to = 0U;
    std::uint64_t txn = 0U;
    friend bool operator==(const ArchiveMovedCut&, const ArchiveMovedCut&) = default;
};

struct ArchiveTxnReport {
    std::vector<ArchiveMovedCut> moved{};
    // Commits whose other tables the restore leaves out.
    std::set<std::uint64_t> split{};
    // The results of request IDs that the restored directory still answers.
    std::size_t request_ids = 0U;
};

// What a commit is without a table that the restore does not have.
enum class ArchiveTxnAbsence {
    // The table was dropped, or a follower server never had it.
    kWhole,
    // The restore leaves the table out.
    kSplit,
    // The table is newer than the restored catalog.
    kLater,
};
[[nodiscard]] ArchiveTxnAbsence ClassifyArchiveTxnAbsence(const ArchiveTxnCatalog& catalog, bool follower,
    std::uint64_t txn, const StoreId& epoch);

// Lowers the cuts of `tables`, the restored ones, by as little as possible and
// sorts their commits. Throws std::runtime_error if a sealed table lacks its
// frame of a commit that the cuts keep.
[[nodiscard]] ArchiveTxnReport AlignArchiveTxnCuts(const ArchiveTxnCatalog& catalog, std::vector<ArchiveTxnTable>& tables);

}  // namespace chunkdb
