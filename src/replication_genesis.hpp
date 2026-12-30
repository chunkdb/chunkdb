#pragma once

#include <filesystem>
#include <functional>
#include <string_view>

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

// Payloads whose contents an installation leaves to the first load.
[[nodiscard]] bool DeferredReplicationPayload(const std::filesystem::path& relative);

// The cut of the directory that became the first member, and the inventory of a
// member: the files of that cut, with the tables of the last installed directory.
class ReplicationGenesis {
  public:
    static void ConvertSharedLogs(const std::filesystem::path& root, const ProcessLock& writer);
    // Throws for an entry that no genesis can hold, or that this process cannot
    // open. A table may still have its shared log.
    static void CheckFiles(const std::filesystem::path& root);
    [[nodiscard]] static crypto::Sha256Digest Digest(const std::filesystem::path& root,
        const DataDirManifest& manifest, bool sync);
    // Writes the inventory from the same pass that computes the digest, and refuses
    // another digest than `expected`. `before_publish` runs before its rename.
    [[nodiscard]] static crypto::Sha256Digest Seal(const std::filesystem::path& root,
        const DataDirManifest& manifest, bool sync, const crypto::Sha256Digest& expected,
        const std::function<void()>& before_publish);
    // Preserve the original metadata and all non-table inventory records.
    [[nodiscard]] static crypto::Sha256Digest StageTableInventory(const std::filesystem::path& root,
        const std::filesystem::path& stage, const crypto::Sha256Digest& expected,
        const ReplicationInventoryTables& tables);
    // Stream an inventory with the expected digest, without reading the tables.
    [[nodiscard]] static ReplicationInventoryTables ReadTables(const std::filesystem::path& path,
        const crypto::Sha256Digest& expected);
};

}  // namespace chunkdb
