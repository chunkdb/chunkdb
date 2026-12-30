#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/backup_gate.hpp"
#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"
#include "replication_log_entry.hpp"
#include "replication_members.hpp"

namespace chunkdb {

namespace cql { struct ReplicationRpc; }
class ProcessLock;
class ReplicationGenesis;
struct DataDirManifest;
class ReplicationElection;
class ReplicationWrites;
struct ElectionRequest;
struct ReplicationSnapshotStream;

inline constexpr std::string_view kReplicationGenesisFileName = "chunkdb.replication.pending";
inline constexpr std::size_t kReplicationFetchBytes = 32U * 1024U;


// Who this member is, for good. The members of the group are in its log.
struct ReplicationMembership {
    StoreId group{};
    crypto::Sha256Digest genesis{};
    MemberIdentity identity{};
    std::string local_member{};
    std::string endpoint{};
    // The directory was copied from a group that existed already.
    bool joined = false;
    // The roster of a bootstrap file in member-ID order: the members before the
    // first election record. Empty without such a file.
    std::vector<MemberRecord> founders{};
    // Optional sections of a later version, which every rewrite keeps.
    std::vector<std::uint8_t> unknown{};
    friend bool operator==(const ReplicationMembership&, const ReplicationMembership&) = default;
};

struct ReplicationTermVote {
    std::uint64_t term = 0U;
    // Zero without a vote in this term.
    MemberIdentity voted_for{};
    bool participating = false;
    // Synchronous writes changed the tables, so the genesis inventory no
    // longer describes them. Set once, for good.
    bool synchronous = false;
    friend bool operator==(const ReplicationTermVote&, const ReplicationTermVote&) = default;
};

// The value of manifest option 3, version 6. Encoding throws
// std::invalid_argument for a value that a reader would refuse.
[[nodiscard]] std::vector<std::uint8_t> EncodeReplicationMembership(const ReplicationMembership& membership,
    const ReplicationTermVote& state = {});
[[nodiscard]] ReplicationMembership DecodeReplicationMembership(std::span<const std::uint8_t> bytes,
    ReplicationTermVote* state);
[[nodiscard]] ReplicationMembership ReadReplicationBootstrap(const std::filesystem::path& path, std::string member);
// A bootstrap file names no identities. Every member derives the same ones
// from the group and the names.
[[nodiscard]] MemberIdentity BootstrapIdentity(const StoreId& group, std::string_view name);
// The members at log index 0. None in the directory of a joined member.
[[nodiscard]] GroupMembers FoundingMembers(const ReplicationMembership& membership);
// Binds the log files of a directory to the group and to this member.
[[nodiscard]] crypto::Sha256Digest ReplicationMemberDigest(const ReplicationMembership& membership);
[[nodiscard]] std::string ReplicationDigestHex(const crypto::Sha256Digest& digest);
[[nodiscard]] std::string PrintReplicationGenesis(const std::filesystem::path& root, bool convert_shared_logs = false);
void ValidateReplicationSeed(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationMembership& requested);

[[nodiscard]] std::optional<ReplicationMembership> ReadReplicationDecision(
    const std::filesystem::path& root, const DataDirManifest& directory);
void RequireStandaloneMutation(const std::filesystem::path& root);

// Startup alone calls this, under the exclusive catalog lock, before serving
// sessions or opening writable table stores.
void ActivateReplicationGroup(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ProcessLock& lock);

// Requires both exclusive directory locks and serialization with all manifest
// publishers. The expected term and vote come from checked startup or a
// successful publication. An uncertain publication requires restart.
void PersistReplicationTermVote(const std::filesystem::path& root, DataDirManifest& expected,
    ReplicationTermVote next);

struct AdmittedReplicationMembership {
    std::shared_ptr<const ReplicationGenesis> inventory{};
    // The end of the applied cut.
    std::optional<DirectoryLogPosition> committed{};
};

[[nodiscard]] AdmittedReplicationMembership AdmitReplicationMembership(
    const std::filesystem::path& root, DataDirManifest& manifest,
    const std::optional<ReplicationMembership>& requested, const std::optional<ReplicationMembership>& pending);

class ReplicationGroup {
  public:
    ReplicationGroup(std::optional<ReplicationMembership> membership, std::optional<DirectoryLogPosition> committed,
        std::optional<std::uint64_t> term);
    const std::optional<ReplicationMembership> membership;
    // A shared ticket covers a whole statement, including authentication
    // and read planning. Only a verified, durably applied cut is published.
    // The gate holds new readers behind a waiting publisher, so a steady
    // stream of reads cannot postpone an install.
    mutable BackupMaintenanceGate publication;
    // Set under exclusive publication before the first change to the cut.
    bool recovery_required = false;
    [[nodiscard]] bool RecoveryRequired() const;
    // Held across one directory install, including its transfer and staging.
    std::mutex receiving;
    // The cut and the term of a member without an election. They stay as they
    // were at startup. Otherwise the election owns its log and term.
    const std::optional<DirectoryLogPosition> committed;
    const std::optional<std::uint64_t> term;
    std::shared_ptr<ReplicationElection> election{};
    // Describes the live tables for transfer. Replaced with them.
    std::shared_ptr<const ReplicationGenesis> inventory{};
    // Set for a directory with synchronous writes.
    std::shared_ptr<ReplicationWrites> writes{};
    // Copies of a leader's directory that this member installed since its
    // start, and tries that failed.
    std::atomic<std::uint64_t> snapshots_installed{0U};
    mutable std::atomic<std::uint64_t> snapshots_failed{0U};

    // For a session that proved the peer secret on a bound connection. It holds
    // the ticket for the lifetime of the connection. `member` is the encoded
    // record that the peer has of itself. An election also takes a member that
    // its log does not name yet (ReplicationElection::Introduce).
    enum class Admission { kAccepted, kMismatch, kRemoved, kDuplicate, kFull };
    [[nodiscard]] Admission AdmitPeer(std::string_view group, std::string_view identity, std::string_view genesis,
        std::span<const std::uint8_t> member, std::shared_ptr<const MemberRecord>& ticket) const;

    // The leader serves its directory to a connection with a peer ticket.
    [[nodiscard]] std::string FetchSnapshot(const std::filesystem::path& root, std::uint64_t log_term,
        std::uint64_t index, std::uint64_t offset, std::shared_ptr<const ReplicationSnapshotStream>& stream) const;
    // One piece of the live table tree, by its digest in hex: its records, or
    // the contents from the file that the record at `record` names.
    [[nodiscard]] std::string FetchTree(const std::filesystem::path& root, std::string_view digest,
        std::optional<std::uint64_t> record, std::uint64_t offset, std::uint64_t limit) const;

  private:
    mutable std::mutex mutex_;
    mutable std::map<MemberIdentity, std::weak_ptr<const MemberRecord>> live_{};
    mutable std::weak_ptr<const ReplicationSnapshotStream> snapshot_;
};

enum class ReplicationGroupReply { kShow, kHello, kPeerHello };
// Returns the session term from the very same snapshot as the greeting.
std::uint64_t AppendReplicationGroup(std::string& reply, const ReplicationGroup* group, ReplicationGroupReply kind);
// A statement of a peer session and the value of its parameter $1.
struct ReplicationStatement {
    std::string line{};
    std::optional<std::vector<std::uint8_t>> parameter{};
};
// `self` is the record that the sender has of itself.
[[nodiscard]] ReplicationStatement PeerHelloStatement(const ReplicationMembership& membership, const MemberRecord& self);
// The control statement for one election request, and its execution by the peer.
[[nodiscard]] ReplicationStatement ReplicationRpcStatement(const std::string& instance, const ElectionRequest& request);
// The reply to an admitted member that the group has removed since its greeting.
[[nodiscard]] std::optional<std::string> RefuseRemovedPeer(ReplicationElection& election, const MemberRecord& sender);
[[nodiscard]] std::string HandleReplicationRpc(ReplicationElection& election, const MemberRecord& sender,
    const cql::ReplicationRpc& rpc, std::span<const std::optional<std::string>> parameters = {});

}  // namespace chunkdb
