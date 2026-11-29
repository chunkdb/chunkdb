#include "table_stats.hpp"

#include <algorithm>
#include <system_error>
#include <utility>
#include <vector>

#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunk_coordinate_index.hpp"
#include "populated_index_format.hpp"
#include "secondary_index.hpp"
#include "statement_control.hpp"
#include "wal_archive.hpp"

namespace chunkdb {
namespace {

// Engine filenames are ASCII. Check the native spelling before narrowing
// it so unrelated Unicode filenames stay countable on Windows.
bool AsciiName(const std::filesystem::path& name) {
    return std::ranges::all_of(name.native(), [](auto ch) { return static_cast<unsigned int>(ch) <= 0x7fU; });
}

bool Gone(const std::error_code& error) { return error == std::errc::no_such_file_or_directory; }

}  // namespace

// SHOW TABLE STATS: the regular files under table `table`'s directory and
// their sizes, listed without a lease, so that no statement on the table
// waits for it. A file or directory removed during the walk is not counted,
// and a table directory removed before it is a dropped table; any other
// error fails the statement. It stops when the statement is stopped.
[[nodiscard]] TableFileUsage ReadTableFileUsage(
    const std::filesystem::path& root, const std::string& table, const Geometry& geometry, bool include_totals) {
    namespace fs = std::filesystem;
    CheckStatementCancellation();
    enum class Place { kRoot, kLarge, kIndexes, kIndexFiles, kOther };
    const auto child = [&](Place parent, const fs::path& path) {
        if (parent == Place::kIndexes) return Place::kIndexFiles;
        if (parent != Place::kRoot) return Place::kOther;
        const auto name = path.filename();
        if (name == kIndexesDirectoryName) return Place::kIndexes;
        LargeChunkCoord coord;
        return AsciiName(name) && ParseLargeChunkName(name.string(), geometry.dims(), &coord) ? Place::kLarge : Place::kOther;
    };
    using Bucket = std::uint64_t TableFileUsage::*;
    const auto bucket = [&](Place place, const fs::path& file) -> Bucket {
        if ((place == Place::kRoot || place == Place::kLarge) && file.filename() == kChunkIndexFileName)
            return &TableFileUsage::index_bytes;
        if (place == Place::kIndexFiles && AsciiName(file.filename()) && IsSecondaryIndexDataFile(file.filename().string()))
            return &TableFileUsage::index_bytes;
        if (place != Place::kLarge || !AsciiName(file.stem())) return nullptr;
        const auto extension = file.extension();
        ChunkCoord coord;
        if (extension == kChunkCountExtension && ParseChunkCountPath(file.lexically_relative(root), geometry, &coord))
            return &TableFileUsage::index_bytes;
        if ((extension == ".chk" || extension == ".wal") &&
            ParseChunkFilePath(file.lexically_relative(root), geometry, &coord))
            return extension == ".chk" ? &TableFileUsage::image_bytes : &TableFileUsage::wal_bytes;
        return nullptr;
    };
    TableFileUsage usage;
    std::vector<std::pair<fs::path, Place>> pending{{root, Place::kRoot}};
    while (!pending.empty()) {
        const auto [dir, place] = std::move(pending.back());
        pending.pop_back();
        std::error_code error;
        fs::directory_iterator it(dir, error);
        if (dir == root && Gone(error)) throw TableNotFoundError("table '" + table + "' does not exist");
        if (error && !Gone(error)) throw fs::filesystem_error("cannot list table files", dir, error);
        for (const fs::directory_iterator end{}; !error && it != end; it.increment(error)) {
            CheckStatementCancellation();
            const auto status = it->symlink_status(error);
            if (!error && fs::is_directory(status)) {
                const auto next = child(place, it->path());
                if (include_totals || next != Place::kOther) pending.emplace_back(it->path(), next);
            }
            if (!error && fs::is_regular_file(status)) {
                const auto part = bucket(place, it->path());
                if (include_totals || part != nullptr) {
                    const auto size = fs::file_size(it->path(), error);
                    if (!error) {
                        ++usage.files;
                        usage.bytes += size;
                        if (part != nullptr) usage.*part += size;
                    }
                }
            }
            if (error && !Gone(error)) throw fs::filesystem_error("cannot read table files", it->path(), error);
            error.clear();
        }
        if (error && !Gone(error)) throw fs::filesystem_error("cannot list table files", dir, error);
    }
    return usage;
}

std::uint64_t ReadArchivedWalBytes(const std::filesystem::path& directory, std::uint8_t dims) {
    namespace fs = std::filesystem;
    CheckStatementCancellation();
    std::error_code error;
    const auto status = fs::symlink_status(directory, error);
    if (Gone(error) || (!error && !fs::exists(status))) return 0U;
    if (error) throw fs::filesystem_error("cannot inspect archive directory", directory, error);
    if (!fs::is_directory(status))
        throw fs::filesystem_error("cannot list archive WALs", directory, std::make_error_code(std::errc::not_a_directory));
    std::uint64_t bytes = 0U;
    fs::directory_iterator it(directory, error);
    for (const fs::directory_iterator end{}; !error && it != end; it.increment(error)) {
        CheckStatementCancellation();
        const auto& path = it->path();
        const auto name = path.filename();
        if (!AsciiName(name) || !ParseWalArchiveSegmentName(name.string(), dims)) continue;
        if (fs::is_regular_file(it->symlink_status(error))) {
            const auto size = fs::file_size(path, error);
            if (!error) bytes += size;
        }
        if (error && !Gone(error)) throw fs::filesystem_error("cannot read archive WAL", path, error);
        error.clear();
    }
    if (error && !Gone(error)) throw fs::filesystem_error("cannot list archive WALs", directory, error);
    return bytes;
}

}  // namespace chunkdb
