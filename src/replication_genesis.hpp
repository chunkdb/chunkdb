#pragma once

#include <filesystem>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "crypto.hpp"

namespace chunkdb {

struct DataDirManifest;

inline constexpr std::string_view kReplicationInventoryName = "chunkdb.replication.inventory";

class ReplicationGenesis {
  public:
    // Capture the exact files used by the original bootstrap digest. When
    // sealing, also collect their individual checks for the restart record.
    [[nodiscard]] static crypto::Sha256Digest Digest(const std::filesystem::path& root,
        const DataDirManifest& manifest, bool sync, ReplicationGenesis* inventory = nullptr);
    [[nodiscard]] crypto::Sha256Digest Publish(const std::filesystem::path& root) const;
    [[nodiscard]] static std::shared_ptr<const ReplicationGenesis> Read(const std::filesystem::path& root,
        const DataDirManifest& manifest, const crypto::Sha256Digest& digest, bool verify_all = false);

    // Check the very bytes the chunk reader will use, including absence.
    void CheckArtifact(const std::filesystem::path& path, bool present, std::span<const std::uint8_t> bytes) const;
    void CheckTxnIntentCount(const std::filesystem::path& directory, std::size_t count) const;

  private:
    struct Artifact {
        bool directory = false;
        std::uint64_t size = 0;
        crypto::Sha256Digest digest{};
    };
    std::filesystem::path root_;
    crypto::Sha256Digest manifest_digest_{};
    std::map<std::string, Artifact, std::less<>> artifacts_;
    std::map<std::filesystem::path, std::size_t> txn_intent_counts_;
};

}  // namespace chunkdb
