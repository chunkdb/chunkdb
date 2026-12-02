#include "replication_genesis.hpp"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "replication_directory_log.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "txn_history.hpp"

namespace chunkdb {
namespace {

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'G', 'I'};
constexpr std::size_t kHeaderBytes = 40U;
constexpr std::size_t kEntryBytes = 45U;
constexpr std::size_t kMaxInventoryBytes = 256U * 1024U * 1024U;

[[noreturn]] void BadCut(std::string_view reason, const std::filesystem::path& path) {
    throw std::runtime_error("replication genesis inventory: " + std::string(reason) + ": " + path.string());
}

bool Excluded(const std::filesystem::path& relative) {
    const auto leaf = relative.filename().string();
    if (leaf == ".chunkdb.lock") return true;
    if (!relative.parent_path().empty())
        return leaf == "chunkdb.snapshot.live" || leaf == "chunkdb.snapshot.changes";
    return leaf == kDataDirManifestFileName || leaf == kReplicationGenesisFileName ||
        leaf == kReplicationDirectoryLogName || leaf == kReplicationInventoryName ||
        leaf.starts_with("chunkdb.replication.log.tmp.") || leaf.starts_with("chunkdb.replication.inventory.tmp.") ||
        leaf.starts_with("chunkdb.manifest.tmp.") || leaf.starts_with("chunkdb.feature.pending.tmp.") ||
        leaf.starts_with("chunkdb.replication.pending.tmp.");
}

std::vector<std::pair<std::string, bool>> CutNames(const std::filesystem::path& root) {
    std::vector<std::pair<std::string, bool>> entries;
    for (auto it = std::filesystem::recursive_directory_iterator(root);
            it != std::filesystem::recursive_directory_iterator(); ++it) {
        const auto relative = it->path().lexically_relative(root);
        const auto type = it->symlink_status().type();
        if (Excluded(relative)) {
            it.disable_recursion_pending();
            continue;
        }
        const bool directory = type == std::filesystem::file_type::directory;
        if (!directory && type != std::filesystem::file_type::regular)
            BadCut("expected a plain file or directory", it->path());
        RequirePlainPath(it->path(), directory);
        entries.emplace_back(relative.generic_string(), directory);
    }
    std::ranges::sort(entries);
    return entries;
}

// Only live chunk images and WALs are deferred. Other inventory files,
// including durable coordinate and secondary indexes, are checked at open.
bool DeferredPayload(const std::filesystem::path& relative) {
    const auto extension = relative.extension();
    if (extension != ".wal" && extension != ".chk") return false;
    const auto large = relative.parent_path();
    const auto table = large.parent_path();
    if (table.parent_path() != "tables" || !IsValidTableName(table.filename().string())) return false;
    const auto leaf = relative.stem().string();
    const auto parent = large.filename().string();
    ChunkCoord coord;
    LargeChunkCoord large_coord;
    return (ParseChunkFileStem(leaf, 2U, &coord) && ParseLargeChunkName(parent, 2U, &large_coord)) ||
        (ParseChunkFileStem(leaf, 3U, &coord) && ParseLargeChunkName(parent, 3U, &large_coord));
}

std::vector<std::uint8_t> GenesisManifest(const DataDirManifest& manifest) {
    auto baseline = manifest;
    baseline.features.incompat &= ~kFeatureQuorumFailover;
    baseline.replication_membership.reset();
    baseline.replication_log_required = false;
    return SerializeDataDirManifest(baseline);
}

void HashNumber(crypto::Sha256& hash, std::uint64_t value) {
    std::array<std::uint8_t, 8> bytes{};
    for (auto& byte : bytes) {
        byte = static_cast<std::uint8_t>(value);
        value >>= 8U;
    }
    hash.Update(bytes);
}

crypto::Sha256Digest HashFile(SharedFileHandle& input, const std::filesystem::path& path, std::uint64_t left,
    crypto::Sha256* genesis = nullptr) {
    crypto::Sha256 hash;
    std::array<std::uint8_t, 65536> buffer{};
    while (left != 0U) {
        const auto got = input.Read(std::span(buffer).first(static_cast<std::size_t>(
            std::min<std::uint64_t>(left, buffer.size()))));
        if (got == 0U) BadCut("file shortened during verification", path);
        const auto bytes = std::span(buffer).first(got);
        hash.Update(bytes);
        if (genesis) genesis->Update(bytes);
        left -= got;
    }
    if (input.Read(std::span(buffer).first(1U)) != 0U) BadCut("file grew during verification", path);
    return hash.Finish();
}

}  // namespace

crypto::Sha256Digest ReplicationGenesis::Digest(const std::filesystem::path& root,
    const DataDirManifest& manifest, bool sync, ReplicationGenesis* inventory) {
    const auto envelope = GenesisManifest(manifest);
    crypto::Sha256 hash;
    hash.Update("chunkdb replication genesis v1");
    HashNumber(hash, envelope.size());
    hash.Update(envelope);
    if (inventory) inventory->manifest_digest_ = crypto::Sha256Of(envelope);
    const auto names = CutNames(root);
    HashNumber(hash, names.size());
    for (const auto& [name, directory] : names) {
        HashNumber(hash, name.size());
        hash.Update(name);
        hash.Update(directory ? "D" : "F");
        Artifact artifact{.directory = directory};
        if (!directory) {
            const auto path = root / name;
            if (sync) SyncFilePath(path);
            SharedFileHandle input(path, true);
            artifact.size = input.Size();
            HashNumber(hash, artifact.size);
            artifact.digest = HashFile(input, path, artifact.size, &hash);
        }
        if (inventory) inventory->artifacts_.emplace(name, artifact);
    }
    if (sync) {
        for (auto it = names.rbegin(); it != names.rend(); ++it)
            if (it->second) SyncDirectoryPath(root / it->first);
        SyncDirectoryPath(root);
    }
    return hash.Finish();
}

crypto::Sha256Digest ReplicationGenesis::Publish(const std::filesystem::path& root) const {
    const auto path = root / kReplicationInventoryName;
    std::vector<std::uint8_t> bytes(kMagic.begin(), kMagic.end());
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), manifest_digest_.begin(), manifest_digest_.end());
    for (const auto& [name, artifact] : artifacts_) {
        if (kEntryBytes > kMaxInventoryBytes - bytes.size() ||
            name.size() > kMaxInventoryBytes - bytes.size() - kEntryBytes)
            BadCut("record exceeds file size limit", path);
        WriteLe32(bytes, static_cast<std::uint32_t>(name.size()));
        bytes.insert(bytes.end(), name.begin(), name.end());
        bytes.push_back(artifact.directory ? 'D' : 'F');
        WriteLe64(bytes, artifact.size);
        bytes.insert(bytes.end(), artifact.digest.begin(), artifact.digest.end());
    }
    const auto digest = crypto::Sha256Of(bytes);
    AtomicWrite(path, bytes, true, true, nullptr, nullptr, false, {},
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INVENTORY_AFTER_RENAME_ONCE");
    return digest;
}

std::shared_ptr<const ReplicationGenesis> ReplicationGenesis::Read(const std::filesystem::path& root,
    const DataDirManifest& manifest, const crypto::Sha256Digest& digest, bool verify_all) {
    const auto path = root / kReplicationInventoryName;
    const auto stored = ReadOptionalRegularFile(path, kMaxInventoryBytes, "replication genesis inventory");
    if (!stored) BadCut("required file is missing", path);
    const auto& bytes = *stored;
    if (bytes.size() < kHeaderBytes || !std::ranges::equal(kMagic, std::span(bytes).first(4U)) ||
        ReadLe16(bytes, 4U) != 1U || ReadLe16(bytes, 6U) != 0U || crypto::Sha256Of(bytes) != digest)
        BadCut("invalid or mismatched record", path);
    const auto manifest_digest = crypto::Sha256Of(GenesisManifest(manifest));
    if (!std::ranges::equal(manifest_digest, std::span(bytes).subspan(8U, 32U)))
        BadCut("data-directory manifest differs from the sealed genesis", root);

    auto inventory = std::make_shared<ReplicationGenesis>();
    inventory->root_ = root;
    inventory->manifest_digest_ = manifest_digest;
    std::size_t offset = kHeaderBytes;
    for (const auto& [name, directory] : CutNames(root)) {
        const auto file = root / name;
        if (bytes.size() - offset < kEntryBytes) BadCut("unexpected artifact", file);
        const auto length = ReadLe32(bytes, offset);
        offset += 4U;
        if (length != name.size() || length > bytes.size() - offset - (kEntryBytes - 4U) ||
            name != std::string_view(reinterpret_cast<const char*>(bytes.data() + offset), length))
            BadCut("artifact names differ from the sealed genesis", file);
        offset += length;
        if (bytes[offset++] != (directory ? 'D' : 'F')) BadCut("artifact type differs from the sealed genesis", file);
        Artifact artifact{.directory = directory, .size = ReadLe64(bytes, offset)};
        offset += 8U;
        std::ranges::copy(std::span(bytes).subspan(offset, artifact.digest.size()), artifact.digest.begin());
        offset += artifact.digest.size();
        if (directory) {
            if (artifact.size != 0U || artifact.digest != crypto::Sha256Digest{}) BadCut("invalid directory record", file);
            continue;
        }
        if (std::filesystem::file_size(file) != artifact.size) BadCut("artifact size differs from the sealed genesis", file);
        const bool deferred = DeferredPayload(name);
        if (verify_all || !deferred) {
            SharedFileHandle input(file, true);
            if (HashFile(input, file, artifact.size) != artifact.digest)
                BadCut("artifact bytes differ from the sealed genesis", file);
        }
        const auto dir = file.parent_path();
        const bool intent = dir == ConditionalIntentDirectory(dir.parent_path()) &&
            dir.parent_path().parent_path() == root / "tables";
        if (deferred || intent) inventory->artifacts_.emplace(name, artifact);
        if (intent && IsTxnIntentFileName(file.filename().string())) ++inventory->txn_intent_counts_[dir];
    }
    if (offset != bytes.size()) BadCut("sealed artifacts are missing", root);
    return inventory;
}

void ReplicationGenesis::CheckTxnIntentCount(const std::filesystem::path& directory, std::size_t count) const {
    const auto expected = txn_intent_counts_.find(directory);
    if (count != (expected == txn_intent_counts_.end() ? 0U : expected->second))
        BadCut("transaction intents differ from the sealed genesis", directory);
}

void ReplicationGenesis::CheckArtifact(const std::filesystem::path& path, bool present,
    std::span<const std::uint8_t> bytes) const {
    const auto expected = artifacts_.find(path.lexically_relative(root_).generic_string());
    if (present != (expected != artifacts_.end()) ||
        (present && (bytes.size() != expected->second.size || crypto::Sha256Of(bytes) != expected->second.digest)))
        BadCut("chunk artifact differs from the sealed genesis", path);
}

}  // namespace chunkdb
