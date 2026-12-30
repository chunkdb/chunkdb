#pragma once

#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "crypto.hpp"
#include "replication_tree.hpp"

namespace chunkdb {

struct DataDirManifest;
class ProcessLock;

inline constexpr std::string_view kReplicationInventoryName = "chunkdb.replication.inventory";

// The table records of an inventory and the version floor of its cut. Every
// version token of a table that gave up its name is below the floor.
struct ReplicationInventoryTables {
    ReplicationTreeRecords records{};
    std::uint64_t version_floor = 0U;
};

// Payloads that a managed start checks on load or offline, not at open.
[[nodiscard]] bool DeferredReplicationPayload(const std::filesystem::path& relative);

struct ReplicationMetadataCut {
    std::string_view name{};
    std::optional<crypto::Sha256Digest> genesis{};
    std::optional<crypto::Sha256Digest> live{};
    std::optional<crypto::Sha256Digest> pending{};
    std::uint64_t max_bytes = 0U;
};

class ReplicationGenesis {
  public:
    static void ConvertSharedLogs(const std::filesystem::path& root, const ProcessLock& writer);
    // Throws for an entry that no genesis can hold, or that this process cannot
    // open. A table may still have its shared log.
    static void CheckFiles(const std::filesystem::path& root);
    [[nodiscard]] static crypto::Sha256Digest Digest(const std::filesystem::path& root,
        const DataDirManifest& manifest, bool sync);
    // Stream the per-file checks from the same pass as the bootstrap digest.
    // Publish the bootstrap decision, if needed, before the inventory rename.
    [[nodiscard]] static crypto::Sha256Digest Seal(const std::filesystem::path& root,
        const DataDirManifest& manifest, bool sync, const crypto::Sha256Digest& expected,
        const std::function<void()>& before_publish);
    [[nodiscard]] static std::shared_ptr<const ReplicationGenesis> Read(const std::filesystem::path& root,
        const DataDirManifest& manifest, const crypto::Sha256Digest& digest, bool verify_all = false,
        std::span<const ReplicationMetadataCut> metadata = {});
    // Preserve the original metadata and all non-table inventory records.
    [[nodiscard]] static crypto::Sha256Digest StageTableInventory(const std::filesystem::path& root,
        const std::filesystem::path& stage, const crypto::Sha256Digest& expected,
        const ReplicationInventoryTables& tables);
    // Stream an inventory with the expected digest, without reading the tables.
    [[nodiscard]] static ReplicationInventoryTables ReadTables(const std::filesystem::path& path,
        const crypto::Sha256Digest& expected);
    [[nodiscard]] const ReplicationInventoryTables& tables() const noexcept { return tables_; }

    // Check the very bytes the chunk reader will use, including absence.
    void CheckArtifact(const std::filesystem::path& path, bool present, std::span<const std::uint8_t> bytes) const;
    [[nodiscard]] std::optional<std::vector<std::uint8_t>> ReadWal(const std::filesystem::path& path) const;
    void CheckTxnIntentCount(const std::filesystem::path& directory, std::size_t count) const;

  private:
    struct Artifact {
        std::size_t name_end = 0;
        std::uint64_t size = 0;
        crypto::Sha256Digest digest{};
    };
    [[nodiscard]] const Artifact* FindArtifact(const std::filesystem::path& path) const;
    std::filesystem::path root_;
    ReplicationInventoryTables tables_{};
    // Sorted by pathname. Each pathname starts at the previous entry's end.
    std::vector<Artifact> artifacts_;
    std::string artifact_names_;
    std::map<std::filesystem::path, std::size_t> txn_intent_counts_;
};

}  // namespace chunkdb
