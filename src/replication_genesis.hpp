#pragma once

#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "crypto.hpp"

namespace chunkdb {

struct DataDirManifest;

inline constexpr std::string_view kReplicationInventoryName = "chunkdb.replication.inventory";

class ReplicationGenesis {
  public:
    [[nodiscard]] static crypto::Sha256Digest Digest(const std::filesystem::path& root,
        const DataDirManifest& manifest, bool sync);
    // Stream the per-file checks from the same pass as the bootstrap digest.
    // Publish the bootstrap decision, if needed, before the inventory rename.
    [[nodiscard]] static crypto::Sha256Digest Seal(const std::filesystem::path& root,
        const DataDirManifest& manifest, bool sync, const crypto::Sha256Digest& expected,
        const std::function<void()>& before_publish);
    [[nodiscard]] static std::shared_ptr<const ReplicationGenesis> Read(const std::filesystem::path& root,
        const DataDirManifest& manifest, const crypto::Sha256Digest& digest, bool verify_all = false);

    // Check the very bytes the chunk reader will use, including absence.
    void CheckArtifact(const std::filesystem::path& path, bool present, std::span<const std::uint8_t> bytes) const;
    void CheckTxnIntentCount(const std::filesystem::path& directory, std::size_t count) const;

  private:
    struct Artifact {
        std::size_t name_end = 0;
        std::uint64_t size = 0;
        crypto::Sha256Digest digest{};
    };
    std::filesystem::path root_;
    // Sorted by pathname. Each pathname starts at the previous entry's end.
    std::vector<Artifact> artifacts_;
    std::string artifact_names_;
    std::map<std::filesystem::path, std::size_t> txn_intent_counts_;
};

}  // namespace chunkdb
