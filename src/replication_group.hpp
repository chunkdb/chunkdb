#pragma once

#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"

namespace chunkdb {

class ProcessLock;
class ReplicationGenesis;
struct DataDirManifest;

inline constexpr std::string_view kReplicationGenesisFileName = "chunkdb.replication.pending";

struct ReplicationVoter {
    std::string member;
    std::string endpoint;
    std::string user;
    friend bool operator==(const ReplicationVoter&, const ReplicationVoter&) = default;
};

struct ReplicationMembership {
    StoreId group{};
    crypto::Sha256Digest genesis{};
    std::string local_member;
    std::vector<ReplicationVoter> voters;
    friend bool operator==(const ReplicationMembership&, const ReplicationMembership&) = default;
};

[[nodiscard]] std::vector<std::uint8_t> EncodeReplicationMembership(const ReplicationMembership& membership,
    bool requires_log = false);
[[nodiscard]] ReplicationMembership DecodeReplicationMembership(std::span<const std::uint8_t> bytes,
    bool* requires_log = nullptr);
[[nodiscard]] ReplicationMembership ReadReplicationBootstrap(const std::filesystem::path& path, std::string member);
[[nodiscard]] bool HasDistinctReplicationEndpoints(const ReplicationMembership& membership);
[[nodiscard]] std::string ReplicationDigestHex(const crypto::Sha256Digest& digest);
[[nodiscard]] std::string PrintReplicationGenesis(const std::filesystem::path& root);
void ValidateReplicationSeed(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationMembership& requested);

[[nodiscard]] std::optional<ReplicationMembership> ReadReplicationDecision(
    const std::filesystem::path& root, const DataDirManifest& directory);
void RequireStandaloneMutation(const std::filesystem::path& root);

// Startup alone calls this, under the exclusive catalog lock, before serving
// sessions or opening writable table stores.
void ActivateReplicationGroup(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ProcessLock& lock);
[[nodiscard]] std::shared_ptr<const ReplicationGenesis> AdmitReplicationMembership(
    const std::filesystem::path& root, DataDirManifest& manifest,
    const std::optional<ReplicationMembership>& requested, const std::optional<ReplicationMembership>& pending);

class ReplicationGroup {
  public:
    explicit ReplicationGroup(std::optional<ReplicationMembership> membership);
    const std::optional<ReplicationMembership> membership;
    const std::string roster_digest;

    // A session holds the ticket for the lifetime of the peer connection.
    enum class Admission { kAccepted, kMismatch, kDuplicate };
    [[nodiscard]] Admission AdmitPeer(std::string_view user, bool bound, std::string_view group,
        std::string_view member, std::string_view genesis, std::string_view roster,
        std::shared_ptr<const ReplicationVoter>& ticket) const;

  private:
    mutable std::mutex mutex_;
    mutable std::vector<std::weak_ptr<const ReplicationVoter>> live_;
};

void AppendReplicationGroup(std::string& reply, const ReplicationGroup* group, bool include_voters);

}  // namespace chunkdb
