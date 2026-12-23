#include "archive_txn_cuts.hpp"

#include <algorithm>
#include <cstddef>
#include <map>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace chunkdb {
namespace {

[[noreturn]] void Damaged(std::uint64_t txn, const std::string& table, const std::string& detail) {
    throw std::runtime_error("WAL archive is damaged: transaction " + std::to_string(txn) + " " + detail + " table '" +
        table + "'");
}

const ArchiveTxnCommit* FindCommit(const ArchiveTxnTable& table, std::uint64_t txn) {
    const auto it = std::lower_bound(table.commits.begin(), table.commits.end(), txn,
        [](const ArchiveTxnCommit& commit, std::uint64_t value) { return commit.txn < value; });
    return it != table.commits.end() && it->txn == txn ? &*it : nullptr;
}

// One slot in the directory orders these commits, so within one epoch the
// transactions rise with the revisions, and one search finds a commit by either.
void SortCommits(ArchiveTxnTable& table) {
    auto& commits = table.commits;
    const auto key = [](const ArchiveTxnCommit& commit) { return std::tie(commit.revision, commit.txn, commit.tables); };
    std::sort(commits.begin(), commits.end(), [&](const auto& left, const auto& right) { return key(left) < key(right); });
    commits.erase(std::unique(commits.begin(), commits.end(),
        [&](const auto& left, const auto& right) { return key(left) == key(right); }), commits.end());
    for (std::size_t i = 0U; i < commits.size(); ++i) {
        if (i != 0U && (commits[i].txn <= commits[i - 1U].txn || commits[i].revision == commits[i - 1U].revision))
            Damaged(commits[i].txn, table.name, "is out of order in");
        if (!std::binary_search(commits[i].tables->begin(), commits[i].tables->end(), table.epoch))
            Damaged(commits[i].txn, table.name, "does not name its own");
    }
}

}  // namespace

const ArchiveTxnTables* ArchiveTxnLists::Intern(const CommitTxn& txn) {
    ArchiveTxnTables epochs;
    epochs.reserve(txn.tables.size());
    for (const auto& table : txn.tables) epochs.push_back(table.epoch);
    std::sort(epochs.begin(), epochs.end());
    return &*lists_.insert(std::move(epochs)).first;
}

ArchiveTxnAbsence ClassifyArchiveTxnAbsence(const ArchiveTxnCatalog& catalog, bool follower, std::uint64_t txn,
    const StoreId& epoch) {
    if (catalog.epochs.contains(epoch)) return ArchiveTxnAbsence::kSplit;
    // A commit holds its tables until the directory has stored its transaction.
    // So a table that a commit through `last_txn` names existed before the
    // seal's catalog was read, and one that a later commit names existed after.
    if (follower ? catalog.later.contains(epoch) : txn > catalog.last_txn)
        return catalog.one_table ? ArchiveTxnAbsence::kSplit : ArchiveTxnAbsence::kLater;
    return catalog.unknown_epoch ? ArchiveTxnAbsence::kSplit : ArchiveTxnAbsence::kWhole;
}

ArchiveTxnReport AlignArchiveTxnCuts(const ArchiveTxnCatalog& catalog, std::vector<ArchiveTxnTable>& tables) {
    std::map<StoreId, std::size_t> restored;
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        SortCommits(tables[i]);
        if (!restored.emplace(tables[i].epoch, i).second) throw std::logic_error("a restore selects one table twice");
    }
    const auto find_table = [&](const StoreId& epoch) -> ArchiveTxnTable* {
        const auto it = restored.find(epoch);
        return it == restored.end() ? nullptr : &tables[it->second];
    };
    const auto covered = [](const ArchiveTxnTable& table, std::uint64_t txn) {
        return !table.follower && txn <= table.sealed_txn;
    };

    struct Move {
        std::uint64_t from = 0U;
        std::uint64_t txn = 0U;
    };
    std::map<StoreId, Move> moves;
    // The commits of one table in (through, from] left the restore.
    struct Lowered {
        ArchiveTxnTable* table;
        std::uint64_t from;
        std::uint64_t through;
    };
    std::vector<Lowered> pending;
    const auto lower = [&](ArchiveTxnTable& table, const ArchiveTxnCommit& commit) {
        const auto from = std::exchange(table.cut, commit.revision - 1U);
        const auto [move, first] = moves.try_emplace(table.epoch, Move{from, commit.txn});
        if (!first) move->second.txn = commit.txn;
        pending.push_back({&table, from, table.cut});
    };

    // Commits that cannot be whole at the selected cuts, first of each table.
    // The later ones of that table go with it.
    for (auto& table : tables) {
        const auto goes = [&](const ArchiveTxnCommit& commit) {
            return std::any_of(commit.tables->begin(), commit.tables->end(), [&](const StoreId& epoch) {
                if (epoch == table.epoch) return false;
                const auto* other = find_table(epoch);
                if (!other)
                    return ClassifyArchiveTxnAbsence(catalog, table.follower, commit.txn, epoch) == ArchiveTxnAbsence::kLater;
                const auto* found = FindCommit(*other, commit.txn);
                return found ? found->revision > other->cut : !covered(*other, commit.txn);
            });
        };
        for (const auto& commit : table.commits) {
            if (commit.revision > table.cut) break;
            if (!goes(commit)) continue;
            lower(table, commit);
            break;
        }
    }
    // Each commit that left one table leaves the others too.
    while (!pending.empty()) {
        const auto item = pending.back();
        pending.pop_back();
        const auto& commits = item.table->commits;
        for (auto commit = std::upper_bound(commits.begin(), commits.end(), item.through,
                 [](std::uint64_t value, const ArchiveTxnCommit& entry) { return value < entry.revision; });
             commit != commits.end() && commit->revision <= item.from; ++commit) {
            for (const auto& epoch : *commit->tables) {
                auto* other = find_table(epoch);
                if (!other || other == item.table) continue;
                const auto* found = FindCommit(*other, commit->txn);
                if (found && found->revision <= other->cut) lower(*other, *found);
            }
        }
    }

    ArchiveTxnReport report;
    for (const auto& table : tables) {
        if (const auto move = moves.find(table.epoch); move != moves.end())
            report.moved.push_back({table.name, move->second.from, table.cut, move->second.txn});
        for (const auto& commit : table.commits) {
            if (commit.revision > table.cut) break;
            for (const auto& epoch : *commit.tables) {
                if (epoch == table.epoch) continue;
                if (const auto* other = find_table(epoch)) {
                    // Only a covered table can still lack a kept commit.
                    const auto* found = FindCommit(*other, commit.txn);
                    if (!found) Damaged(commit.txn, other->name, "has no frame in");
                    if (found->tables != commit.tables) Damaged(commit.txn, other->name, "names other tables in");
                } else if (ClassifyArchiveTxnAbsence(catalog, table.follower, commit.txn, epoch) == ArchiveTxnAbsence::kSplit) {
                    report.split.insert(commit.txn);
                }
            }
        }
    }
    return report;
}

}  // namespace chunkdb
