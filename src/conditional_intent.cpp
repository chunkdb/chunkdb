#include <algorithm>
#include <array>
#include <cstdlib>
#include <limits>
#include <map>
#include <mutex>
#include <new>
#include <random>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <vector>

#include "chunk_store_internal.hpp"
#include "checkpoint.hpp"
#include "durability_io.hpp"
#include "statement_control.hpp"
#include "chunkdb/bit_codec.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "txn_history.hpp"
#include "wal_writer.hpp"
#include "chunk_coordinate_index.hpp"
#include "shared_file_input.hpp"
#include "txn_intent_format.hpp"

namespace chunkdb {

namespace {

constexpr std::array<std::uint8_t, 4> kRollbackIntentMagic = {'C', 'K', 'R', 'B'};
constexpr std::array<std::uint8_t, 4> kCommittedIntentMagic = {'C', 'K', 'R', 'C'};
constexpr std::string_view kRollbackIntentSuffix = ".rollback";

[[nodiscard]] std::vector<std::uint8_t> SerializeConditionalIntent(
    ConditionalIntentState state,
    std::uint64_t committed_wal_size) {
    std::vector<std::uint8_t> bytes;
    bytes.reserve(kRollbackIntentRecordSize);
    const auto& magic =
        state == ConditionalIntentState::kRollback
            ? kRollbackIntentMagic
            : kCommittedIntentMagic;
    bytes.insert(bytes.end(), magic.begin(), magic.end());
    WriteLe64(bytes, committed_wal_size);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

[[nodiscard]] bool TryParseIntent(
    const std::vector<std::uint8_t>& bytes,
    ConditionalIntentState* out_state,
    std::uint64_t* out_committed_wal_size) {
    if (bytes.size() != kRollbackIntentRecordSize ||
        ReadLe32(bytes, 12U) != Crc32(bytes.data(), 12U)) {
        return false;
    }
    if (std::equal(kRollbackIntentMagic.begin(), kRollbackIntentMagic.end(), bytes.begin())) {
        *out_state = ConditionalIntentState::kRollback;
    } else if (
        std::equal(kCommittedIntentMagic.begin(), kCommittedIntentMagic.end(), bytes.begin())) {
        *out_state = ConditionalIntentState::kCommitted;
    } else {
        return false;
    }
    *out_committed_wal_size = ReadLe64(bytes, 4U);
    return true;
}

}  // namespace

std::filesystem::path ConditionalIntentDirectory(
    const std::filesystem::path& data_dir) {
    return data_dir / std::string(kConditionalIntentDirName);
}

std::filesystem::path ConditionalIntentPath(
    const std::filesystem::path& data_dir,
    const Geometry& geometry,
    const ChunkCoord& coord) {
    return ConditionalIntentDirectory(data_dir) / CanonicalConditionalIntentFileName(geometry, coord);
}

bool TryParseConditionalRollbackIntent(
    const std::vector<std::uint8_t>& bytes,
    std::uint64_t* out_committed_wal_size) {
    ConditionalIntentState state = ConditionalIntentState::kRollback;
    return TryParseIntent(bytes, &state, out_committed_wal_size) &&
           state == ConditionalIntentState::kRollback;
}

bool TryParseConditionalIntent(
    const std::vector<std::uint8_t>& bytes,
    ConditionalIntentState* out_state,
    std::uint64_t* out_committed_wal_size) {
    return TryParseIntent(bytes, out_state, out_committed_wal_size);
}

std::vector<std::uint8_t> ReadConditionalIntentBytes(const std::filesystem::path& path) {
    SharedFileHandle input(path);
    const auto size = input.Size();
    if (size != kRollbackIntentRecordSize)
        throw std::runtime_error("invalid conditional rollback intent length: " + path.string());
    return ReadMeasuredFile(input, size, path);
}

ConditionalIntentRecord ReadConditionalIntent(const std::filesystem::path& path) {
    const auto bytes = ReadConditionalIntentBytes(path);
    ConditionalIntentRecord record;
    if (!TryParseIntent(bytes, &record.state, &record.wal_boundary))
        throw std::runtime_error("invalid conditional rollback intent: " + path.string());
    return record;
}

std::map<ChunkCoord, std::uint64_t> ReadWalRollbackCuts(const std::filesystem::path& table,
    const Geometry& geometry, const StoreId& epoch) {
    std::map<ChunkCoord, std::uint64_t> cuts;
    const auto directory = ConditionalIntentDirectory(table);
    if (!std::filesystem::exists(directory)) return cuts;
    RequirePlainPath(directory, true);
    const auto admit_cut = [&](const ChunkCoord& coord, std::uint64_t cut) {
        const auto [at, inserted] = cuts.emplace(coord, cut);
        if (!inserted && at->second != cut)
            throw std::runtime_error("conflicting pending rollback boundaries for one chunk");
    };
    for (const auto& file : std::filesystem::directory_iterator(directory)) {
        const auto name = file.path().filename().string();
        if (name.find(".tmp.") != std::string::npos || file.path().extension() != ".rollback") continue;
        RequirePlainPath(file.path());
        if (IsTxnIntentArtifactName(name)) {
            TxnIntent intent;
            if (!IsTxnIntentFileName(name) ||
                !TryParseTxnIntent(LoadRecoveryTxnIntent(file.path(), geometry.dims(), epoch), &intent, geometry.dims(), epoch) ||
                file.path().filename() != TxnIntentPath(table, intent.version).filename())
                throw std::runtime_error("malformed transaction visibility record");
            if (intent.state == TxnIntentState::kRollback)
                for (const auto& member : intent.entries) admit_cut(member.coord, member.wal_boundary);
        } else {
            ChunkCoord coord;
            if (!ParseConditionalIntentFileName(name, geometry, &coord))
                throw std::runtime_error("malformed conditional visibility record");
            const auto intent = ReadConditionalIntent(file.path());
            if (intent.state == ConditionalIntentState::kRollback) admit_cut(coord, intent.wal_boundary);
        }
    }
    return cuts;
}

void ChunkStore::RecoverConditionalRollbackIntents(bool validate_only) {
    if (access_mode_ == AccessMode::kReadOnly) {
        return;
    }

    // Intents live in one dedicated shallow directory, so recovery cost is
    // proportional to the number of pending intents, not to world size.
    const auto intent_dir = ConditionalIntentDirectory(data_dir_);
    std::error_code dir_exists_ec;
    const bool intent_dir_present =
        std::filesystem::exists(intent_dir, dir_exists_ec);
    if (dir_exists_ec) {
        throw std::runtime_error(
            "failed to inspect conditional intent directory " +
            intent_dir.string() + ": " + dir_exists_ec.message());
    }
    if (!intent_dir_present) {
        return;
    }

    std::error_code iterator_ec;
    std::filesystem::directory_iterator iterator(
        intent_dir,
        std::filesystem::directory_options::none,
        iterator_ec);
    if (iterator_ec) {
        throw std::runtime_error(
            "failed to inspect conditional rollback intents under " +
            intent_dir.string() + ": " + iterator_ec.message());
    }

    const std::filesystem::directory_iterator end;
    // Intents whose temp files a crash left behind; removed after the scan.
    std::vector<std::filesystem::path> interrupted_intents;
    struct Pending {
        std::filesystem::path path;
        ChunkCoord coord;
        ConditionalIntentState state;
        std::uint64_t boundary;
    };
    std::vector<Pending> pending;
    std::map<ChunkCoord, std::uint64_t> rollback_cuts;
    const auto admit_cut = [&](ChunkCoord coord, std::uint64_t boundary) {
        const auto [position, inserted] = rollback_cuts.emplace(coord, boundary);
        if (!inserted && position->second != boundary)
            throw std::runtime_error("conflicting pending rollback boundaries for one chunk");
    };
    while (iterator != end) {
        std::error_code type_ec;
        const bool regular = std::filesystem::is_regular_file(iterator->symlink_status(type_ec));
        if (type_ec) {
            throw std::runtime_error(
                "failed to inspect conditional rollback artifact " +
                iterator->path().string() + ": " + type_ec.message());
        }
        const auto intent_path = iterator->path();
        iterator.increment(iterator_ec);
        if (iterator_ec) {
            throw std::runtime_error(
                "failed while scanning conditional rollback intents under " +
                intent_dir.string() + ": " + iterator_ec.message());
        }
        if (IsTxnIntentArtifactName(intent_path.filename().string())) {
            const auto name = intent_path.filename().string();
            if (name.find(".tmp.") != std::string::npos) continue;
            TxnIntent transaction;
            if (!regular || !IsTxnIntentFileName(name) ||
                !TryParseTxnIntent(LoadRecoveryTxnIntent(intent_path, geometry_.dims(), store_id_), &transaction, geometry_.dims(), store_id_) ||
                TxnIntentPath(data_dir_, transaction.version).filename() != intent_path.filename())
                throw std::runtime_error("invalid transaction intent: " + intent_path.string());
            if (transaction.state == TxnIntentState::kRollback)
                for (const auto& member : transaction.entries) admit_cut(member.coord, member.wal_boundary);
            continue;
        }
        if (const auto name = intent_path.filename().string();
            regular && name.find(std::string(kRollbackIntentSuffix) + ".tmp.") != std::string::npos) {
            const auto base = name.substr(0, name.find(".tmp."));
            ChunkCoord coord;
            if (!ParseConditionalIntentFileName(base, geometry_, &coord))
                throw std::runtime_error("invalid interrupted conditional intent name: " + name);
            interrupted_intents.push_back(intent_dir / base);
            continue;
        }
        if (!intent_path.filename().string().ends_with(kRollbackIntentSuffix)) {
            continue;
        }
        ChunkCoord coord;
        if (!regular || !ParseConditionalIntentFileName(intent_path.filename().string(), geometry_, &coord))
            throw std::runtime_error("invalid conditional intent name: " + intent_path.string());
        const auto [intent_state, committed_size] = ReadConditionalIntent(intent_path);
        if (intent_state == ConditionalIntentState::kRollback) {
            admit_cut(coord, committed_size);
            const auto retained = coordinate_index_->EmptyBoundary(coord);
            ValidateRollbackWalBoundary(data_dir_, geometry_, store_id_, features_, coord,
                committed_size, retained ? &*retained : nullptr);
        }
        pending.push_back({intent_path, coord, intent_state, committed_size});
    }
    ValidateRollbackArchiveAliases(data_dir_, geometry_, rollback_cuts);
    if (validate_only) return;
    for (const auto& action : pending) {
        const auto& intent_path = action.path;
        const auto wal_path = ChunkWalPath(data_dir_, geometry_, action.coord);
        const auto intent_state = action.state;
        const auto committed_size = action.boundary;
        if (intent_state == ConditionalIntentState::kRollback) {
            std::error_code exists_ec;
            const bool wal_present = std::filesystem::exists(wal_path, exists_ec);
            if (exists_ec) {
                throw std::runtime_error(
                    "failed to inspect WAL while recovering rollback intent " +
                    intent_path.string() + ": " + exists_ec.message());
            }
            if (wal_present) {
                std::error_code size_ec;
                const auto actual_size = std::filesystem::file_size(wal_path, size_ec);
                if (size_ec) {
                    throw std::runtime_error(
                        "failed to inspect WAL size while recovering rollback intent " +
                        intent_path.string() + ": " + size_ec.message());
                }
                if (actual_size < committed_size) {
                    throw std::runtime_error(
                        "WAL is shorter than the committed rollback boundary for " +
                        intent_path.string());
                }
                if (committed_size == 0U) {
                    std::error_code remove_ec;
                    std::filesystem::remove(wal_path, remove_ec);
                    if (remove_ec) {
                        throw std::runtime_error(
                            "failed to remove rejected WAL while recovering " +
                            intent_path.string() + ": " + remove_ec.message());
                    }
                    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_RECOVERY_AFTER_WAL_UNLINK_ONCE");
                } else {
                    if (actual_size != committed_size) {
                        std::error_code resize_ec;
                        std::filesystem::resize_file(wal_path, committed_size, resize_ec);
                        if (resize_ec) {
                            throw std::runtime_error(
                                "failed to truncate rejected WAL while recovering " +
                                intent_path.string() + ": " + resize_ec.message());
                        }
                    }
                    SyncFilePath(wal_path);
                }
            } else if (committed_size != 0U) {
                throw std::runtime_error(
                    "WAL required by conditional rollback intent is missing: " +
                    intent_path.string());
            }
            // A previous recovery may have unlinked the WAL without syncing
            // its directory. Confirm the removal before clearing CKRB.
            if (committed_size == 0U) SyncRemovedWalDirectory(wal_path);
        }

        std::error_code remove_intent_ec;
        std::filesystem::remove(intent_path, remove_intent_ec);
        if (remove_intent_ec) {
            throw std::runtime_error(
                "failed to clear recovered conditional rollback intent " +
                intent_path.string() + ": " + remove_intent_ec.message());
        }
        SyncDirectoryPath(intent_path.parent_path());
    }
    for (const auto& intent_path : interrupted_intents) {
        CleanupAtomicTmpArtifacts(intent_path);
    }
}

void ChunkStore::EnsureIntentDirectoryPrepared(const std::filesystem::path& directory) {
    if (intent_dir_prepared_.load(std::memory_order_acquire)) return;
    // Another publisher can be between mkdir and its parent sync, or a
    // previous attempt may have failed there. Only a completed parent sync
    // lets either kind of writer rely on this directory.
    if (!EnsureDirectoryPathExists(directory, /*durable_sync=*/true)) {
        SyncParentDirectory(directory);
    }
    intent_dir_prepared_.store(true, std::memory_order_release);
}

std::filesystem::path ChunkStore::WriteConditionalRollbackIntent(
    const ChunkCoord& chunk_coord,
    RegularChunk& chunk,
    std::uint64_t committed_size) {
    const auto intent_path = ConditionalIntentPath(data_dir_, geometry_, chunk_coord);
    const auto fence_chunk = [&]() noexcept {
        chunk.wal_repair_failed = true;
        durability_poisoned_.store(true, std::memory_order_release);
    };
    EnsureIntentDirectoryPrepared(intent_path.parent_path());

    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ROLLBACK_INTENT_INSPECT_FAIL_ONCE")) {
        throw std::runtime_error(
            "injected conditional intent inspection failure: " +
            intent_path.string());
    }
    std::error_code exists_ec;
    const auto status = std::filesystem::symlink_status(intent_path, exists_ec);
    if (exists_ec && exists_ec != std::errc::no_such_file_or_directory) {
        fence_chunk();
        throw std::runtime_error(
            "failed to inspect conditional intent " + intent_path.string() +
            ": " + exists_ec.message());
    }
    if (std::filesystem::exists(status)) {
        try {
            if (!std::filesystem::is_regular_file(status))
                throw std::runtime_error("conditional rollback intent is not a regular file: " + intent_path.string());
            if (ReadConditionalIntent(intent_path).state == ConditionalIntentState::kRollback)
                throw std::runtime_error(
                    "unresolved rollback intent appeared while the store was live: " +
                    intent_path.string());
        } catch (const std::exception& error) {
            fence_chunk();
            try { PoisonDurability(error.what()); }
            catch (const std::bad_alloc&) {
                // The store is already fail-closed if saving the diagnostic fails.
            }
            throw;
        }
        // A committed marker retained after a prior unlink failure is safe,
        // but it must be durably removed before publishing a new rollback
        // boundary for this chunk.
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ROLLBACK_INTENT_REPLACE_FAIL_ONCE")) {
            throw std::runtime_error(
                "injected failure replacing pre-existing committed intent: " +
                intent_path.string());
        }
        ClearCommittedConditionalIntent(intent_path);
    }

    PauseConditionalMutationForTests(
        ConditionalMutationPausePoint::kBeforeRollbackIntentPublish);
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CONDITIONAL_BEFORE_INTENT_PUBLISH_ONCE")) {
        throw std::runtime_error(
            "injected conditional failure before rollback-intent publication");
    }
    CrashAtFailpoint(
        "CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_INTENT_PUBLISH_ONCE");
    bool published = false;
    try {
        AtomicWrite(
            intent_path,
            SerializeConditionalIntent(
                ConditionalIntentState::kRollback, committed_size),
            /*fsync_file=*/true,
            /*fsync_directory=*/true,
            &published,
            "CHUNKDB_FAILPOINT_ROLLBACK_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
    } catch (const std::exception&) {
        if (published) {
            // The WAL has not been touched. The visible but not yet
            // directory-synced intent must be removed durably before another
            // operation can append to this WAL.
            try {
                ThrowIfDurabilityPoisoned();
                if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ROLLBACK_INTENT_CLEANUP_UNLINK_FAIL_ONCE")) {
                    throw std::runtime_error("injected rollback-intent cleanup unlink failure");
                }
                std::error_code remove_ec;
                const bool removed =
                    std::filesystem::remove(intent_path, remove_ec);
                if (remove_ec || !removed) {
                    throw std::runtime_error(
                        "failed to remove ambiguously published rollback intent");
                }
                SyncDirectoryPath(intent_path.parent_path());
            } catch (const std::exception& cleanup_error) {
                // A queued writer may have already passed the table check.
                // Keep this WAL closed to appends while rollback may survive.
                fence_chunk();
                PoisonDurability(
                    "rollback-intent publication failed and cleanup was not "
                    "durable: " +
                    std::string(cleanup_error.what()));
            }
        }
        throw;
    }
    PauseConditionalMutationForTests(
        ConditionalMutationPausePoint::kAfterRollbackIntentPublish);
    CrashAtFailpoint(
        "CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_INTENT_PUBLISH_ONCE");
    return intent_path;
}

bool ChunkStore::PublishConditionalCommitIntent(
    const std::filesystem::path& intent_path,
    std::uint64_t committed_size) {
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CONDITIONAL_BEFORE_COMMIT_PUBLISH_ONCE")) {
        throw std::runtime_error(
            "injected conditional failure before commit-intent publication");
    }
    CrashAtFailpoint(
        "CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_COMMIT_PUBLISH_ONCE");
    bool replaced = false;
    try {
        AtomicWrite(
            intent_path,
            SerializeConditionalIntent(
                ConditionalIntentState::kCommitted, committed_size),
            /*fsync_file=*/true,
            /*fsync_directory=*/true,
            &replaced,
            "CHUNKDB_FAILPOINT_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", true, EnterStatementDecision);
    } catch (...) {
        if (!replaced) {
            throw;
        }
        // The decision is visible, but another sync cannot confirm it.
        ScopedDurabilitySync::Fail();
        return false;
    }
    PauseConditionalMutationForTests(
        ConditionalMutationPausePoint::kAfterCommitIntentPublish);
    CrashAtFailpoint(
        "CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_COMMIT_PUBLISH_ONCE");
    return true;
}

void ChunkStore::ClearCommittedConditionalIntent(
    const std::filesystem::path& intent_path) {
    CrashAtFailpoint(
        "CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_INTENT_CLEAR_ONCE");
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CONDITIONAL_INTENT_UNLINK_FAIL_ONCE")) {
        throw std::runtime_error(
            "injected conditional commit-intent unlink failure: " +
            intent_path.string());
    }
    std::error_code remove_ec;
    const bool removed = std::filesystem::remove(intent_path, remove_ec);
    if (remove_ec) {
        throw std::runtime_error(
            "failed to clear conditional rollback intent " +
            intent_path.string() + ": " + remove_ec.message());
    }
    if (!removed) {
        throw std::runtime_error(
            "conditional committed intent disappeared before cleanup: " +
            intent_path.string());
    }
    PauseConditionalMutationForTests(
        ConditionalMutationPausePoint::kAfterCommitIntentUnlink);
    CrashAtFailpoint(
        "CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_INTENT_UNLINK_ONCE");
#ifdef CHUNKDB_FAILPOINTS
    SyncDirectoryPath(intent_path.parent_path(),
        ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CONDITIONAL_INTENT_AFTER_UNLINK_BEFORE_DIR_SYNC_ONCE"));
#else
    SyncDirectoryPath(intent_path.parent_path());
#endif
}

void ChunkStore::PoisonDurability(std::string reason) noexcept {
    try {
        std::lock_guard lock(poison_mutex_);
        if (poison_reason_.empty()) {
            poison_reason_ = std::move(reason);
        }
    } catch (...) {
        // Setting the reason string is best-effort; the atomic flag below is
        // the authoritative fail-closed signal.
    }
    durability_poisoned_.store(true, std::memory_order_release);
}

void ChunkStore::ThrowIfDurabilityPoisoned() const {
    if (!durability_poisoned_.load(std::memory_order_acquire)) {
        return;
    }
    std::string reason;
    {
        std::lock_guard lock(poison_mutex_);
        reason = poison_reason_;
    }
    throw std::runtime_error(
        "store is fail-closed after an unrecoverable durability error: " +
        (reason.empty() ? std::string("a required sync or durability rollback failed")
                        : reason) +
        "; reopen the store (RECOVER TABLE or a restart) to run crash recovery");
}

}  // namespace chunkdb
