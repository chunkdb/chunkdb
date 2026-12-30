// chunkdb_restore: restores a completed backup offline.
//
//   chunkdb_restore <backup> <data-dir>
//   chunkdb_restore --check <backup>
//   chunkdb_restore --table <table> [--as <name>] [--area <cx0> <cy0> [<cz0>] TO <cx1> <cy1> [<cz1>]]
//                   [--allow-split] <backup> <data-dir>
//   chunkdb_restore <backup-directory> <data-dir> --archive <path> --seal-ms <capture-ms> [--allow-split]
//   chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-revision <revision> [--table <table>]
//                   [--allow-split]
//   chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-time <unix-ms> [--table <table>]
//                   [--allow-split]

#include <charconv>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <optional>
#include <string>
#include <vector>

#include "archive_txn_cuts.hpp"
#include "backup.hpp"
#include "chunkdb/table_catalog.hpp"
#include "store_manifest.hpp"

namespace {

constexpr const char* kUsage =
    "Usage: chunkdb_restore <backup-directory-or-stream> <data-dir>\n"
    "       chunkdb_restore --check <backup-directory-or-stream>\n"
    "       chunkdb_restore --table <table> [--as <name>] [--area <cx0> <cy0> [<cz0>] TO <cx1> <cy1> [<cz1>]]\n"
    "                       [--allow-split] <backup> <data-dir>\n"
    "       chunkdb_restore <backup-directory> <data-dir> --archive <path> --seal-ms <capture-ms> [--allow-split]\n"
    "       chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-revision <revision> [--table <table>]\n"
    "                       [--allow-split]\n"
    "       chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-time <unix-ms> [--table <table>]\n"
    "                       [--allow-split]\n"
    "  --check runs the checks of a restore, prints the backup's tables and size, and restores nothing.\n"
    "  It unpacks a stream into the temporary directory (TMPDIR) and removes that copy.\n"
    "  --until-revision restores one table into a new data directory through the given revision (inclusive).\n"
    "  --until-time restores the catalog as of that time and each table through its inclusive WAL commit-time prefix.\n"
    "  Without --archive or --table, restores the whole backup into an absent or empty <data-dir>.\n"
    "  Without --archive, --table adds a backed-up table to <data-dir>, an existing data directory or a new one,\n"
    "  as a new table named <name> (default <table>); the server must be stopped.\n"
    "  --area restores only the chunks in that range; --allow-split restores an area that splits commits\n"
    "  which also changed chunks outside it, or a table whose transactions also changed other backed-up tables.\n"
    "  With --archive, --allow-split restores tables whose transactions also changed tables that the restore leaves out.\n"
    "  For data copied from a replication group, restore prints that group and the last log entry of the copy.\n";

std::optional<std::int64_t> Coordinate(const std::string& text) {
    std::int64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc{} || end != text.data() + text.size()) return std::nullopt;
    return value;
}

struct Arguments {
    std::string table;
    std::string name;
    std::optional<chunkdb::ChunkAreaSelector> area;
    bool allow_split = false;
    bool check = false;
    std::string archive;
    std::optional<std::uint64_t> captured_ms;
    std::optional<std::uint64_t> revision{};
    std::optional<std::uint64_t> until_ms{};
    std::vector<std::string> positional;
};

// Throws std::invalid_argument for arguments that do not fit the usage.
Arguments Parse(const std::vector<std::string>& args) {
    Arguments parsed;
    bool area_given = false;
    for (std::size_t i = 0; i < args.size(); ++i) {
        const auto& arg = args[i];
        if ((arg == "--table" || arg == "--as") && i + 1 < args.size()) {
            auto& name = arg == "--table" ? parsed.table : parsed.name;
            if (!name.empty() || args[i + 1U].empty() || args[i + 1U].starts_with("--"))
                throw std::invalid_argument("invalid or repeated " + arg);
            name = args[++i];
        } else if (arg == "--area" && !area_given) {
            area_given = true;
            std::vector<std::int64_t> first, last;
            while (i + 1 < args.size() && Coordinate(args[i + 1])) first.push_back(*Coordinate(args[++i]));
            if (i + 1 >= args.size() || (args[i + 1] != "TO" && args[i + 1] != "to"))
                throw std::invalid_argument("--area takes <cx0> <cy0> [<cz0>] TO <cx1> <cy1> [<cz1>]");
            ++i;
            while (i + 1 < args.size() && last.size() < first.size() && Coordinate(args[i + 1]))
                last.push_back(*Coordinate(args[++i]));
            if ((first.size() != 2U && first.size() != 3U) || last.size() != first.size())
                throw std::invalid_argument("--area takes two or three coordinates on each side of TO");
            chunkdb::ChunkAreaSelector area;
            area.dims = static_cast<std::uint8_t>(first.size());
            area.first = {first[0], first[1], area.dims == 3U ? first[2] : 0};
            area.last = {last[0], last[1], area.dims == 3U ? last[2] : 0};
            if (area.first.x > area.last.x || area.first.y > area.last.y || area.first.z > area.last.z)
                throw std::invalid_argument("--area corners are reversed");
            parsed.area = area;
        } else if (arg == "--allow-split") {
            parsed.allow_split = true;
        } else if (arg == "--check") {
            parsed.check = true;
        } else if (arg == "--archive" && parsed.archive.empty() && i + 1 < args.size()) {
            parsed.archive = args[++i];
            if (parsed.archive.empty()) throw std::invalid_argument("--archive needs a path");
        } else if ((arg == "--seal-ms" || arg == "--until-revision" || arg == "--until-time") && i + 1 < args.size()) {
            if (parsed.captured_ms || parsed.revision || parsed.until_ms)
                throw std::invalid_argument("choose exactly one archive restore point");
            const auto& point = args[++i];
            std::uint64_t value = 0;
            const auto [end, error] = std::from_chars(point.data(), point.data() + point.size(), value);
            if (error != std::errc{} || end != point.data() + point.size() || (arg == "--seal-ms" && value == 0U))
                throw std::invalid_argument("invalid value for " + arg);
            if (arg == "--seal-ms") parsed.captured_ms = value;
            else if (arg == "--until-revision") parsed.revision = value;
            else parsed.until_ms = value;
        } else if (arg.starts_with("--")) {
            throw std::invalid_argument("unknown or incomplete option " + arg);
        } else {
            parsed.positional.push_back(arg);
        }
    }
    if (parsed.check) {
        if (parsed.positional.size() != 1U || args.size() != 2U)
            throw std::invalid_argument("--check takes one backup and no other option");
        return parsed;
    }
    if (parsed.positional.size() != 2U) throw std::invalid_argument("give a backup and a data directory");
    const bool has_archive = !parsed.archive.empty();
    if (has_archive != (parsed.captured_ms.has_value() || parsed.revision.has_value() || parsed.until_ms.has_value()))
        throw std::invalid_argument("--archive requires --seal-ms, --until-revision or --until-time and vice versa");
    if (has_archive && (!parsed.name.empty() || parsed.area || (parsed.captured_ms && !parsed.table.empty())))
        throw std::invalid_argument("archive restore accepts --table with --until-revision or --until-time; --as and --area are unavailable");
    if (!has_archive && parsed.table.empty() && (!parsed.name.empty() || parsed.area || parsed.allow_split))
        throw std::invalid_argument("--as, --area and --allow-split need --table");
    if (parsed.name.empty()) parsed.name = parsed.table;
    return parsed;
}

template <typename Transactions>
void PrintSplitTransactions(const Transactions& transactions) {
    if (transactions.empty()) return;
    std::cout << "split transactions:";
    for (const auto txn : transactions) std::cout << ' ' << txn;
    std::cout << "\n";
}

// The restore itself refuses a backup without a manifest.
std::optional<chunkdb::ReplicationOrigin> OriginOf(const std::filesystem::path& backup) {
    if (!std::filesystem::is_directory(backup)) return std::nullopt;
    const auto manifest = chunkdb::ReadDataDirManifest(backup);
    if (!manifest) return std::nullopt;
    return chunkdb::DataDirReplicationOrigin(*manifest);
}

// One stable line, so that a script can compare the backups of the members of one
// group. A standalone server restored from such a backup keeps it, whatever it
// writes later.
void PrintOrigin(const std::optional<chunkdb::ReplicationOrigin>& origin) {
    if (!origin) return;
    std::cout << "replication origin: copied from group=" << chunkdb::StoreIdHex(origin->group) << " term=" << origin->position.term
              << " index=" << origin->position.index << "\n";
}

int RestoreTable(const Arguments& arguments) {
    const auto backup = std::filesystem::canonical(arguments.positional[0]);
    const auto data_dir = std::filesystem::weakly_canonical(std::filesystem::absolute(arguments.positional[1]));
    const auto inside = [](const std::filesystem::path& path, const std::filesystem::path& root) {
        const auto relative = path.lexically_relative(root);
        return !relative.empty() && *relative.begin() != "..";
    };
    if (inside(data_dir, backup) || inside(backup, data_dir))
        throw std::invalid_argument("the data directory and the backup must not contain each other");
    chunkdb::TableRestoreRequest request;
    request.backup = backup;
    request.table = arguments.table;
    request.name = arguments.name;
    request.area = arguments.area;
    request.allow_split = arguments.allow_split;
    // Read first, so that nothing can fail once the table is there.
    const auto origin = OriginOf(backup);
    const auto result = chunkdb::RestoreTableOffline(data_dir, request);
    std::cout << "restored table " << arguments.table << " as " << result.name << ": epoch "
              << chunkdb::StoreIdHex(result.epoch) << ", parent epoch " << chunkdb::StoreIdHex(result.parent_epoch)
              << " at revision " << result.fork_revision << ", " << result.files << " files";
    if (arguments.area) std::cout << ", " << result.chunks << " chunks in the area";
    std::cout << "\n";
    if (!result.split_revisions.empty()) {
        std::cout << "split commits:";
        for (const auto revision : result.split_revisions) std::cout << ' ' << revision;
        std::cout << "\n";
    }
    PrintSplitTransactions(result.split_transactions);
    PrintOrigin(origin);
    return 0;
}

int Check(const std::string& backup) {
    std::optional<chunkdb::ReplicationOrigin> origin;
    const auto record = chunkdb::CheckBackup(backup, &origin);
    PrintOrigin(origin);
    for (const auto& table : record.tables)
        std::cout << "table " << table.name << ": epoch " << chunkdb::StoreIdHex(table.epoch) << " at revision "
                  << table.revision << "\n";
    std::uint64_t bytes = 0U;
    for (const auto& file : record.files) bytes += file.size;
    std::cout << "backup checked: tables=" << record.tables.size() << " files=" << record.files.size() << " bytes=" << bytes
              << " skipped_chunks=" << record.skipped.size() << " created_at_ms=" << record.created_at_ms << "\n";
    return 0;
}

void PrintArchiveTransactions(const chunkdb::ArchiveTxnReport& report) {
    for (const auto& move : report.moved)
        std::cout << "table " << move.table << " ends at revision " << move.to << " instead of " << move.from
                  << ": transaction " << move.txn << " is not whole at the restore point\n";
    PrintSplitTransactions(report.split);
    if (report.request_ids != 0U) std::cout << "kept results of request IDs: " << report.request_ids << "\n";
}

}  // namespace

int main(int argc, char** argv) {
    const std::vector<std::string> args(argv + 1, argv + argc);
    if (args.size() == 1U && (args[0] == "--help" || args[0] == "-h")) {
        std::cout << kUsage;
        return 0;
    }
    Arguments arguments;
    try {
        arguments = Parse(args);
    } catch (const std::exception& error) {
        std::cerr << "chunkdb_restore: " << error.what() << '\n' << kUsage;
        return 2;
    }
    try {
        if (arguments.check) return Check(arguments.positional[0]);
        chunkdb::ArchiveTxnReport report;
        if (arguments.until_ms) {
            const auto tables = chunkdb::RestoreArchiveTime(arguments.positional[0], arguments.positional[1],
                arguments.archive, *arguments.until_ms, arguments.table, arguments.allow_split, &report);
            for (const auto& table : tables) {
                std::cout << "restored table " << table.name << ": epoch " << chunkdb::StoreIdHex(table.epoch)
                          << " at revision " << table.revision << '\n';
            }
        } else if (arguments.revision) {
            const auto restored = chunkdb::RestoreArchiveRevision(arguments.positional[0], arguments.positional[1],
                arguments.archive, *arguments.revision, arguments.table, nullptr, arguments.allow_split, &report);
            std::cout << "restored table " << restored.name << ": epoch " << chunkdb::StoreIdHex(restored.epoch)
                      << " at revision " << restored.revision << '\n';
        } else if (!arguments.table.empty()) {
            return RestoreTable(arguments);
        } else if (arguments.captured_ms) {
            for (const auto& diagnosis : chunkdb::RestoreArchiveSeal(arguments.positional[0], arguments.positional[1],
                     arguments.archive, *arguments.captured_ms, arguments.allow_split, &report))
                std::cerr << "chunkdb_restore: " << diagnosis << '\n';
        } else {
            std::optional<chunkdb::ReplicationOrigin> origin;
            chunkdb::RestoreBackup(arguments.positional[0], arguments.positional[1], nullptr, &origin);
            PrintOrigin(origin);
        }
        PrintArchiveTransactions(report);
    } catch (const chunkdb::BackupPublicationUnknownError& error) {
        std::cerr << "chunkdb_restore: " << error.what() << '\n';
        return 3;
    } catch (const std::exception& error) {
        std::cerr << "chunkdb_restore: " << error.what() << '\n';
        return 1;
    }
    return 0;
}
