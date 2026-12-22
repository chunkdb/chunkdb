#include "table_stats.hpp"

#include <algorithm>
#include <limits>
#include <new>
#include <stdexcept>
#include <system_error>
#include <utility>
#include <vector>

#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_store_internal.hpp"
#include "feed_slot_records.hpp"
#include "populated_index_format.hpp"
#include "replication_group.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"
#include "wal_archive.hpp"

namespace chunkdb {
namespace {

namespace fs = std::filesystem;

// Engine filenames are ASCII. Check the native spelling before narrowing
// it so unrelated Unicode filenames stay countable on Windows.
bool AsciiName(const fs::path& name) {
    return std::ranges::all_of(name.native(), [](auto ch) { return static_cast<unsigned int>(ch) <= 0x7fU; });
}

bool Gone(const std::error_code& error) { return error == std::errc::no_such_file_or_directory; }

enum class Place { kRoot, kLarge, kIndexes, kIndexFiles, kLocalArchive, kOther };
struct TableStatsSampleStopped {};
constexpr std::size_t kTableStatsBatchEntries = 256U;

void CheckProgress(const std::function<void()>& progress) {
    if (progress) progress();
    else CheckStatementCancellation();
}

// Depth-first so a batch need only retain the active ancestors' iterators.
// The background walk visits the chunk, index and feed archive paths. The
// statement also includes auxiliary files in its legacy file and byte totals.
template <typename Descend, typename Bucket>
void WalkFiles(const fs::path& root, Place initial, const std::function<void()>& progress, Descend descend, Bucket bucket) {
    struct Directory {
        fs::path path{};
        Place place = Place::kOther;
        fs::directory_iterator next{};
    };
    const auto open = [](const fs::path& path, Place place) {
        std::error_code error;
        fs::directory_iterator next(path, error);
        if (error && !Gone(error)) throw fs::filesystem_error("cannot list table stats files", path, error);
        return Directory{path, place, std::move(next)};
    };
    std::vector<Directory> stack;
    stack.push_back(open(root, initial));
    while (!stack.empty()) {
        auto& dir = stack.back();
        if (dir.next == fs::directory_iterator{}) {
            stack.pop_back();
            continue;
        }
        CheckProgress(progress);
        std::error_code error;
        const auto entry = *dir.next;
        dir.next.increment(error);
        if (error && !Gone(error)) throw fs::filesystem_error("cannot list table stats files", dir.path, error);
        error.clear();
        const auto status = entry.symlink_status(error);
        if (error && !Gone(error)) throw fs::filesystem_error("cannot inspect table stats entry", entry.path(), error);
        if (error) continue;
        if (fs::is_directory(status)) {
            if (const auto place = descend(dir.place, entry.path())) stack.push_back(open(entry.path(), *place));
        } else if (fs::is_regular_file(status)) bucket(dir.place, entry);
    }
}

std::optional<std::uintmax_t> FileLength(const fs::directory_entry& entry) {
    std::error_code error;
    const auto size = entry.file_size(error);
    if (Gone(error)) return std::nullopt;
    if (error) throw fs::filesystem_error("cannot size table stats file", entry.path(), error);
    return size;
}

}  // namespace

void AddFileUsage(std::uint64_t& total, std::uintmax_t size) {
    if (size > std::numeric_limits<std::uint64_t>::max() - total)
        throw std::out_of_range("table file usage exceeds the unsigned 64-bit stats limit");
    total += static_cast<std::uint64_t>(size);
}

void RequireTableFileEpoch(const fs::path& root, const std::string& table, const StoreId& epoch) {
    std::optional<StoreManifest> manifest;
    try {
        manifest = ReadStoreManifest(root);
    } catch (const std::runtime_error&) {
        throw TableFileEpochUnreadable("cannot verify the directory epoch for table '" + table + "'");
    }
    if (!manifest || manifest->store_id != epoch)
        throw TableNotFoundError("table '" + table + "' changed while reading its file stats");
}

TableFileUsage ReadTableFileUsage(const fs::path& root, const std::string& table,
    const Geometry& geometry, const StoreId& epoch, bool include_totals, const std::function<void()>& progress) {
    CheckProgress(progress);
    RequireTableFileEpoch(root, table, epoch);
    const auto child = [&](Place parent, const fs::path& path) -> std::optional<Place> {
        if (parent == Place::kLocalArchive) return Place::kLocalArchive;
        if (parent == Place::kIndexFiles ||
            (parent == Place::kIndexes && AsciiName(path.filename()) && OwnsTableIndexDirectory(path, epoch)))
            return Place::kIndexFiles;
        if (parent == Place::kRoot) {
            const auto name = path.filename();
            if (name == kIndexesDirectoryName) return Place::kIndexes;
            if (name == kFeedArchiveDirName) return Place::kLocalArchive;
            LargeChunkCoord coord;
            if (AsciiName(name) && ParseLargeChunkName(name.string(), geometry.dims(), &coord)) return Place::kLarge;
        }
        if (include_totals) return Place::kOther;
        return std::nullopt;
    };
    TableFileUsage usage;
    using Bucket = std::uint64_t TableFileUsage::*;
    const auto part = [&](Place place, const fs::path& file) -> Bucket {
        if (place == Place::kLocalArchive) return &TableFileUsage::archive_bytes;
        if ((place == Place::kRoot || place == Place::kLarge) && file.filename() == kChunkIndexFileName)
            return &TableFileUsage::index_bytes;
        if (place == Place::kIndexFiles)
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
    WalkFiles(root, Place::kRoot, progress, child, [&](Place place, const fs::directory_entry& entry) {
        const auto bucket = part(place, entry.path());
        if (!include_totals && !bucket) return;
        const auto size = FileLength(entry);
        if (!size) return;
        if (include_totals) {
            AddFileUsage(usage.files, 1U);
            AddFileUsage(usage.bytes, *size);
        }
        if (bucket) AddFileUsage(usage.*bucket, *size);
    });
    RequireTableFileEpoch(root, table, epoch);
    return usage;
}

WalArchiveUsage WalArchiver::SampledUsage(const StoreId& epoch) const {
    std::lock_guard lock(usage_mutex_);
    const auto found = published_usage_.find(epoch);
    if (found == published_usage_.end() || !found->second) return {"unavailable", std::nullopt};
    return {"available", found->second};
}

void WalArchiver::InvalidateUsage(const StoreId& epoch) {
    if (const auto at = usage_scans_.find(epoch); at != usage_scans_.end()) {
        at->second.modified.reset();
        at->second.next = {};
    }
}

void WalArchiver::SampleUsage(std::stop_token stop) {
    try {
        std::map<StoreId, std::optional<std::uint64_t>> next;
        for (const auto& table : catalog_.List()) {
            if (stop.stop_requested()) return;
            const auto& epoch = table.store_id;
            auto& scan = usage_scans_[epoch];
            auto& published = next[epoch];
            const auto directory = (destination_.empty() ? staging_ : destination_) / WalArchiveTableDirName(epoch);
            std::error_code error;
            const auto status = fs::symlink_status(directory, error);
            if (Gone(error) || (!error && !fs::exists(status))) {
                const bool lost_directory = !destination_.empty() && (scan.seen_directory || last_captured_.contains(epoch));
                InvalidateUsage(epoch);
                scan.complete_bytes = lost_directory ? std::nullopt : std::optional<std::uint64_t>{0U};
                published = scan.complete_bytes;
                continue;
            }
            const auto failed = [&] {
                InvalidateUsage(epoch);
                scan.complete_bytes.reset();
            };
            if (error || !fs::is_directory(status)) {
                failed();
                continue;
            }
            scan.seen_directory = true;
            const auto modified = fs::last_write_time(directory, error);
            if (error) {
                failed();
                continue;
            }
            // Open the directory even for an unchanged timestamp. A chmod
            // can revoke listing access without changing its write time.
            fs::directory_iterator opened(directory, error);
            if (!error && scan.modified != modified) {
                scan.modified = modified;
                scan.bytes = 0U;
                scan.next = std::move(opened);
            }
            try {
                for (std::size_t entries = 0U; !error && scan.next != fs::directory_iterator{} &&
                    entries < kTableStatsBatchEntries; ++entries) {
                    if (stop.stop_requested()) return;
                    const auto entry = *scan.next;
                    scan.next.increment(error);
                    if (error) break;
                    const auto name = entry.path().filename();
                    if (!AsciiName(name) || !ParseWalArchiveSegmentName(name.string(), table.geometry.dims)) continue;
                    if (fs::is_regular_file(entry.symlink_status(error))) {
                        if (const auto size = FileLength(entry)) AddFileUsage(scan.bytes, *size);
                        else error = std::make_error_code(std::errc::no_such_file_or_directory);
                    }
                }
                if (!error && fs::last_write_time(directory, error) == modified && !error) {
                    if (scan.next == fs::directory_iterator{}) scan.complete_bytes = scan.bytes;
                    published = scan.complete_bytes;
                    continue;
                }
            } catch (const fs::filesystem_error&) {
                // The current observation is incomplete.
            } catch (const std::out_of_range&) {
            }
            failed();
        }
        std::erase_if(usage_scans_, [&](const auto& entry) { return !next.contains(entry.first); });
        std::lock_guard lock(usage_mutex_);
        published_usage_.swap(next);
    } catch (const std::bad_alloc&) {
        // A diagnostic allocation failure leaves the prior samples in place.
    }
}

Table::FileStats Table::SampledFileStats() const {
    std::lock_guard lock(file_stats_mutex_);
    return file_stats_;
}

void TableCatalog::StartTableStatsSampler() {
    try {
        std::lock_guard lock(table_stats_sampler_mutex_);
        if (table_stats_sampler_started_) return;
        // Commit the start only after thread creation succeeds. An exception
        // must leave the next metrics request free to try again.
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLE_STATS_THREAD_START_FAIL_ONCE"))
            throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again));
        table_stats_sampler_ = std::jthread([this](std::stop_token stop) { RunTableStatsSampler(stop); });
        table_stats_sampler_started_ = true;
    } catch (const std::system_error& error) {
        LogMessage(LogLevel::kWarn, LogComponent::kStore, "cannot start table file metrics sampler", {{"error", error.what()}});
    }
}

void TableCatalog::SampleTableFiles(std::stop_token stop, const std::function<void()>& between_batches) {
    // The sampler pins a read-only store after releasing its lease. Keep
    // its directory and chunk inventory together until the sample finishes.
    std::shared_lock<BackupMaintenanceGate> publication;
    if (replication_group_) {
        publication = std::shared_lock(replication_group_->publication);
        if (replication_group_->recovery_required) return;
    }
    std::vector<std::shared_ptr<Table>> tables;
    {
        std::shared_lock lock(tables_mutex_);
        tables.reserve(tables_.size());
        for (const auto& [_, table] : tables_) tables.push_back(table);
    }
    std::size_t entries = 0U;
    const auto progress = [&] {
        if (stop.stop_requested()) throw TableStatsSampleStopped{};
        if (++entries == kTableStatsBatchEntries) {
            entries = 0U;
            // Readers queue behind a waiting publisher. Do not pause then.
            if (between_batches && (!publication || replication_group_->publication.SharedAdmissionOpen()))
                between_batches();
        }
    };
    for (const auto& table : tables) {
        progress();
        std::optional<Geometry> geometry;
        std::shared_ptr<ChunkStore> read_only_store;
        {
            const auto lease = table->TryAcquire();
            if (!lease) continue;
            geometry.emplace(lease->store().geometry());
            if (config_.access_mode == AccessMode::kReadOnly) read_only_store = table->store_;
        }
        if (read_only_store) {
            // The store is pinned without a lease, and this rebuild never
            // waits for a concurrent scan. Cancellation stops it between chunks.
            StatementControl control(StatementControl::Clock::now(), 0U);
            (void)control.Start();
            std::stop_callback cancel(stop, [&] { (void)control.RequestStop(StatementStopReason::kCancelled); });
            ScopedStatementControl scope(&control);
            try {
                (void)read_only_store->CoordinateIndexForScan(/*only_if_idle=*/true);
            } catch (const StatementStoppedError&) {
                return;
            } catch (const std::runtime_error&) {
                // A failed generation check or unreadable artifact leaves
                // the previous complete coordinate count in place.
            }
        }
        Table::FileStats next;
        try {
            const auto files = ReadTableFileUsage(table->dir_, table->name_, *geometry, table->store_id_, false, progress);
            next.image_bytes = files.image_bytes;
            next.wal_bytes = files.wal_bytes;
            next.archive_bytes = files.archive_bytes;
            next.index_bytes = files.index_bytes;
        } catch (const TableNotFoundError&) {
            // Clear old gauges if the same entry remains in the catalog.
        } catch (const TableFileEpochUnreadable&) {
            // Publish no local file gauges for an incomplete sample.
        } catch (const fs::filesystem_error&) {
        } catch (const std::out_of_range&) {
        }
        // The sample belongs to this Table instance, never to a new instance
        // under the same name. DROP, RENAME and SWAP replace catalog entries.
        if (Find(table->name_) != table) continue;
        std::lock_guard lock(table->file_stats_mutex_);
        table->file_stats_ = next;
    }
}

void TableCatalog::RunTableStatsSampler(std::stop_token stop) {
    std::mutex mutex;
    std::condition_variable_any wait;
    const auto pause = [&](auto duration) {
        std::unique_lock lock(mutex);
        wait.wait_for(lock, stop, duration, [] { return false; });
    };
    while (!stop.stop_requested()) {
        try {
            SampleTableFiles(stop, [&] { pause(std::chrono::milliseconds(10)); });
        } catch (const TableStatsSampleStopped&) {
            return;
        } catch (const std::bad_alloc&) {
            // Keep completed samples and try again on the next scheduled pass.
        }
        pause(std::chrono::seconds(1));
    }
}

}  // namespace chunkdb
