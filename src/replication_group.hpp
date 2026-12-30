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

namespace cql {
struct ReplicationJoin;
struct ReplicationPrepare;
struct ReplicationRpc;
}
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
    // Index of the log entry that admitted a joined member, 0 for a founder. Its
    // own log lacks that entry until the first copy is here.
    std::uint64_t admitted = 0U;
    // The endpoint of the leader that admitted a joined member, and empty for a
    // founder. Until the first copy it is the only member that this one knows.
    std::string admitted_by{};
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

// What an empty directory decided on its way into a group that exists. It has no
// manifest of its own, so this comes before everything else.
struct ReplicationJoinDecision {
    // Who the server will be, for good. The admitted index is 0.
    MemberRecord self{};
    // The only group that will do, if the request named one.
    std::optional<StoreId> group{};
    // The group that was found and asked. The server tells the others of it, so
    // that nobody makes a second one.
    StoreId asked{};
    // Set once the group admitted it, with all that is needed to finish without
    // another word from the group.
    std::optional<ReplicationMembership> membership{};
    // The directory manifest that the group shares, not yet with the membership,
    // and the bytes of its chunkdb.catalog.
    std::vector<std::uint8_t> manifest{};
    std::vector<std::uint8_t> catalog{};
};
// Nothing if the directory has decided to join no group.
[[nodiscard]] std::optional<ReplicationJoinDecision> ReadReplicationJoin(const std::filesystem::path& root);
// Durable on return. Throws std::invalid_argument, and changes nothing, unless the
// directory is empty but for an earlier decision of the same server. The caller
// holds the writer lock.
void DecideReplicationJoin(const std::filesystem::path& root, const ReplicationJoinDecision& decision);
// Removes what a crash left of a decision that was not published. The caller holds
// the writer lock.
void RemoveUnpublishedDecision(const std::filesystem::path& root);
// The first entry that belongs to chunkdb, besides locks and a decision to join.
// Other files, such as lost+found on a volume, do not count.
[[nodiscard]] std::optional<std::string> FindJoinObstacle(const std::filesystem::path& root);
// Makes the directory of an admitted server a member at log index 0. It has no
// users and no tables before it installs a copy of the leader's directory. Takes
// both exclusive locks. The next call goes on after a crash.
void FinishReplicationJoin(const std::filesystem::path& root);

// Throws std::invalid_argument for a directory with a follower table or a feed
// slot, which no group takes, and with `complete` for a table that lacks a
// feature that every group needs.
void RequireGroupTables(const std::filesystem::path& root, bool complete);

// Reads a stopped directory without a change and throws std::invalid_argument if
// it cannot become a group: for its tables as above, for a name or a file that no
// genesis can hold, and for damage in a table, whose chunks it reads. The last two
// throw std::runtime_error. Takes the writer lock.
void CheckGroupDirectory(const std::filesystem::path& root);

// Makes a stopped standalone directory the only member of a new group with a
// random ID, or finishes an earlier call that a crash ended. A member stays as
// it is. Takes both exclusive locks. A crash before the activation of
// quorum_failover leaves a standalone directory. After it no standalone server
// opens the directory, and the next call goes on. From the decision on the group
// keeps its ID, and `member` and `endpoint` are ignored.
// `converting` runs under the writer lock once nothing refuses the directory any more
// and before the long reads. A member needs no conversion.
void SealReplicationGroup(const std::filesystem::path& root, const std::string& member, const std::string& endpoint,
    const std::function<void()>& converting = {});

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
    // A joined member without its first copy. It has no tables and no users, so it
    // takes no statement but those about the group. Cleared under exclusive
    // publication.
    std::atomic<bool> joining{false};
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
// The answer of a member to REPLICATION PROBE. `features` are the incompatible
// feature bits of its directory.
void AppendReplicationProbe(std::string& reply, const ReplicationGroup& group, std::uint32_t features);
// The answer to REPLICATION JOIN, from a session with the peer secret.
[[nodiscard]] std::string HandleReplicationJoin(const ReplicationGroup& group, const std::filesystem::path& root,
    const cql::ReplicationJoin& join, std::span<const std::optional<std::string>> parameters);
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
// The answer of a member with synchronous writes to an index that its leader
// offers. It does not wait for the build.
[[nodiscard]] std::string HandleReplicationPrepare(const ReplicationGroup& group, const MemberRecord& sender,
    const cql::ReplicationPrepare& prepare, std::span<const std::optional<std::string>> parameters);

}  // namespace chunkdb
