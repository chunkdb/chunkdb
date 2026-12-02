#include "replication_group.hpp"

#include <algorithm>
#include <array>
#include <set>
#include <sstream>
#include <stdexcept>
#include <utility>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#endif

#include "backup.hpp"
#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/uri.hpp"
#include "chunk_store_internal.hpp"
#include "commit_owner_bootstrap.hpp"
#include "feature_activation_records.hpp"
#include "migrations_records.hpp"
#include "process_lock.hpp"
#include "replication_directory_log.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_swap_guard.hpp"
#include "user_registry.hpp"

namespace chunkdb {
namespace {

constexpr std::size_t kMaxMembershipBytes = 32768U;
constexpr std::size_t kMaxVoters = 64U;
constexpr std::array<std::uint8_t, 4> kDecisionMagic{'C', 'K', 'R', 'G'};

[[noreturn]] void Bad(std::string_view reason) {
    throw std::invalid_argument("replication group: " + std::string(reason));
}

template <std::size_t Size>
std::array<std::uint8_t, Size> ParseHex(std::string_view text) {
    std::array<std::uint8_t, Size> result{};
    constexpr std::string_view digits = "0123456789abcdef";
    if (text.size() != Size * 2U) Bad("invalid group ID or genesis digest length");
    for (std::size_t i = 0; i < Size; ++i) {
        const auto high = digits.find(text[2U * i]), low = digits.find(text[2U * i + 1U]);
        if (high == digits.npos || low == digits.npos) Bad("expected lowercase hexadecimal");
        result[i] = static_cast<std::uint8_t>(high * 16U + low);
    }
    return result;
}

void CheckMembership(const ReplicationMembership& membership) {
    if (membership.group == StoreId{} || membership.genesis == crypto::Sha256Digest{})
        Bad("zero group ID or genesis digest");
    if (membership.voters.empty() || membership.voters.size() > kMaxVoters)
        Bad("expected 1 to 64 voters");
    std::set<std::pair<std::string, std::uint16_t>> endpoints;
    std::set<std::string_view> users;
    std::string_view previous;
    bool local = false;
    for (const auto& voter : membership.voters) {
        if (!IsValidTableName(voter.member) || (!previous.empty() && previous >= voter.member))
            Bad("invalid, unordered or duplicate member ID");
        if (!IsValidUserName(voter.user) || !users.insert(voter.user).second)
            Bad("invalid or duplicate peer user");
        if (voter.endpoint.size() > 255U ||
            !std::ranges::all_of(voter.endpoint, [](char c) { return c > ' ' && c <= '~'; }))
            Bad("invalid peer endpoint");
        // Check before parsing so a rejected URI cannot expose credentials.
        if (voter.endpoint.find('@') != std::string::npos) Bad("peer endpoints must omit credentials");
        const auto uri = ParseConnectionUri(voter.endpoint);
        if (!uri.secure || uri.path != "/") Bad("peer endpoints must be chunks:// server URIs");
        auto host = uri.host;
        in_addr ipv4{};
        in6_addr ipv6{};
        if (inet_pton(AF_INET, host.c_str(), &ipv4) == 1) {
            host.assign(reinterpret_cast<const char*>(&ipv4), sizeof(ipv4));
            host.insert(host.begin(), '4');
        } else if (inet_pton(AF_INET6, host.c_str(), &ipv6) == 1) {
            const auto* bytes = reinterpret_cast<const char*>(&ipv6);
            if (IN6_IS_ADDR_V4MAPPED(&ipv6)) {
                host.assign(bytes + 12U, sizeof(ipv4));
                host.insert(host.begin(), '4');
            } else {
                host.assign(bytes, sizeof(ipv6));
                host.insert(host.begin(), '6');
            }
        } else {
            if (host.find(':') != std::string::npos) Bad("invalid numeric IPv6 peer endpoint");
            for (auto& c : host) if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
            if (host.ends_with('.')) host.pop_back();
            if (host.empty()) Bad("invalid peer endpoint");
            host.insert(host.begin(), 'd');
        }
        if (!endpoints.emplace(std::move(host), uri.port).second)
            Bad("invalid or duplicate peer endpoint");
        previous = voter.member;
        local = local || voter.member == membership.local_member;
    }
    if (!local) Bad("local member is missing from the voter roster");
}

void PutText(std::vector<std::uint8_t>& bytes, std::string_view text) {
    bytes.push_back(static_cast<std::uint8_t>(text.size()));
    bytes.insert(bytes.end(), text.begin(), text.end());
}

void PutVoters(std::vector<std::uint8_t>& bytes, const std::vector<ReplicationVoter>& voters) {
    bytes.push_back(static_cast<std::uint8_t>(voters.size()));
    for (const auto& voter : voters) {
        PutText(bytes, voter.member);
        PutText(bytes, voter.endpoint);
        PutText(bytes, voter.user);
    }
}

class MembershipReader {
  public:
    explicit MembershipReader(std::span<const std::uint8_t> bytes) : remaining_(bytes) {}
    std::span<const std::uint8_t> Take(std::size_t count) {
        if (count > remaining_.size()) Bad("truncated membership");
        const auto taken = remaining_.first(count);
        remaining_ = remaining_.subspan(count);
        return taken;
    }
    std::string Text() {
        const auto length = Take(1U).front();
        const auto bytes = Take(length);
        return {bytes.begin(), bytes.end()};
    }
    template <typename Array>
    void Copy(Array& value) {
        std::ranges::copy(Take(value.size()), value.begin());
    }
    [[nodiscard]] bool End() const noexcept { return remaining_.empty(); }
  private:
    std::span<const std::uint8_t> remaining_;
};

void RequireSettledCut(const std::filesystem::path& root) {
    RequireNoPendingTableSwap(root);
    if (ReadFeatureActivationJournal(root) || CommitOwnerBootstrap::ReadPending(root) ||
        std::filesystem::exists(std::filesystem::symlink_status(root / kMigrationPendingFileName)))
        Bad("resolve pending directory recovery before sealing genesis");
}

bool ExcludeFromCut(const std::filesystem::path& relative, bool root_entry) {
    const auto leaf = relative.filename().string();
    if (leaf == ".chunkdb.lock") return true;
    if (!root_entry) {
        return leaf == "chunkdb.snapshot.live" || leaf == "chunkdb.snapshot.changes";
    }
    return leaf == kDataDirManifestFileName || leaf == kReplicationGenesisFileName ||
        leaf == kReplicationDirectoryLogName || leaf.starts_with("chunkdb.replication.log.tmp.") ||
        leaf.starts_with("chunkdb.manifest.tmp.") || leaf.starts_with("chunkdb.feature.pending.tmp.") ||
        leaf.starts_with("chunkdb.replication.pending.tmp.");
}

void HashNumber(crypto::Sha256& hash, std::uint64_t value) {
    std::array<std::uint8_t, 8> bytes{};
    for (auto& byte : bytes) {
        byte = static_cast<std::uint8_t>(value);
        value >>= 8U;
    }
    hash.Update(bytes);
}

crypto::Sha256Digest GenesisDigest(const std::filesystem::path& root, const DataDirManifest& manifest, bool sync) {
    auto baseline = manifest;
    baseline.features.incompat &= ~kFeatureQuorumFailover;
    baseline.replication_membership.reset();
    baseline.replication_log_required = false;
    const auto envelope = SerializeDataDirManifest(baseline);
    crypto::Sha256 hash;
    hash.Update("chunkdb replication genesis v1");
    HashNumber(hash, envelope.size());
    hash.Update(envelope);
    std::vector<std::filesystem::path> directories{root};
    std::vector<std::pair<std::string, std::filesystem::file_type>> entries;
    for (auto it = std::filesystem::recursive_directory_iterator(root);
         it != std::filesystem::recursive_directory_iterator(); ++it) {
        const auto relative = it->path().lexically_relative(root);
        const auto name = relative.generic_string();
        const auto type = it->symlink_status().type();
        if (ExcludeFromCut(relative, relative.parent_path().empty())) {
            if (type == std::filesystem::file_type::directory) it.disable_recursion_pending();
            continue;
        }
        if (type != std::filesystem::file_type::directory && type != std::filesystem::file_type::regular)
            Bad("genesis may contain only regular files and directories");
        entries.emplace_back(name, type);
        if (type == std::filesystem::file_type::directory) directories.push_back(it->path());
    }
    std::ranges::sort(entries);
    HashNumber(hash, entries.size());
    std::array<std::uint8_t, 65536> buffer{};
    for (const auto& [name, type] : entries) {
        HashNumber(hash, name.size());
        hash.Update(name);
        const bool file = type == std::filesystem::file_type::regular;
        hash.Update(file ? "F" : "D");
        if (!file) continue;
        const auto path = root / name;
        RequireNoPathLinks(root, name);
        if (sync) SyncFilePath(path);
        SharedFileHandle input(path, true);
        const auto size = input.Size();
        HashNumber(hash, size);
        std::uint64_t left = size;
        while (left != 0U) {
            const auto got = input.Read(std::span(buffer).first(static_cast<std::size_t>(
                std::min<std::uint64_t>(left, buffer.size()))));
            if (got == 0U) Bad("file shortened during genesis verification");
            hash.Update(std::span(buffer).first(got));
            left -= got;
        }
        if (input.Read(std::span(buffer).first(1U)) != 0U) Bad("file grew during genesis verification");
    }
    if (sync) for (auto it = directories.rbegin(); it != directories.rend(); ++it) SyncDirectoryPath(*it);
    return hash.Finish();
}

std::vector<std::uint8_t> EncodeDecision(const StoreId& directory, const ReplicationMembership& membership) {
    std::vector<std::uint8_t> bytes(kDecisionMagic.begin(), kDecisionMagic.end());
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory.begin(), directory.end());
    const auto payload = EncodeReplicationMembership(membership);
    bytes.insert(bytes.end(), payload.begin(), payload.end());
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

}  // namespace

std::vector<std::uint8_t> EncodeReplicationMembership(const ReplicationMembership& membership, bool requires_log) {
    CheckMembership(membership);
    std::vector<std::uint8_t> bytes{static_cast<std::uint8_t>(requires_log ? 2U : 1U)};
    bytes.insert(bytes.end(), membership.group.begin(), membership.group.end());
    bytes.insert(bytes.end(), membership.genesis.begin(), membership.genesis.end());
    PutText(bytes, membership.local_member);
    PutVoters(bytes, membership.voters);
    return bytes;
}

ReplicationMembership DecodeReplicationMembership(std::span<const std::uint8_t> bytes, bool* requires_log) {
    if (bytes.size() > kMaxMembershipBytes) Bad("membership is too large");
    MembershipReader reader(bytes);
    const auto version = reader.Take(1U).front();
    if (version != 1U && (version != 2U || requires_log == nullptr)) Bad("unknown membership version");
    ReplicationMembership membership;
    reader.Copy(membership.group);
    reader.Copy(membership.genesis);
    membership.local_member = reader.Text();
    const auto count = reader.Take(1U).front();
    if (count > kMaxVoters) Bad("too many voters");
    membership.voters.reserve(count);
    for (std::size_t i = 0; i < count; ++i)
        membership.voters.push_back({reader.Text(), reader.Text(), reader.Text()});
    if (!reader.End()) Bad("trailing membership bytes");
    CheckMembership(membership);
    if (requires_log) *requires_log = version == 2U;
    return membership;
}

ReplicationMembership ReadReplicationBootstrap(const std::filesystem::path& path, std::string member) {
    const auto bytes = ReadOptionalRegularFile(path, kMaxMembershipBytes, "replication bootstrap");
    if (!bytes) Bad("bootstrap file is missing");
    std::istringstream input(std::string(bytes->begin(), bytes->end()));
    ReplicationMembership membership;
    membership.local_member = std::move(member);
    std::string line;
    std::string key, value, extra;
    const auto next_record = [&] {
        constexpr std::string_view whitespace = " \t\r\n\f\v";
        while (std::getline(input, line)) {
            const auto comment = line.find('#');
            if (comment == 0U || (comment != line.npos && whitespace.find(line[comment - 1U]) != whitespace.npos))
                line.resize(comment);
            if (line.find_first_not_of(whitespace) != line.npos) return true;
        }
        return false;
    };
    if (!next_record()) Bad("bootstrap group line is missing");
    std::istringstream group(line);
    if (!(group >> key >> value) || key != "group" || group >> extra) Bad("expected group ID line");
    membership.group = ParseHex<StoreId{}.size()>(value);
    if (!next_record()) Bad("bootstrap genesis line is missing");
    std::istringstream genesis(line);
    if (!(genesis >> key >> value) || key != "genesis" || genesis >> extra) Bad("expected genesis digest line");
    membership.genesis = ParseHex<crypto::Sha256Digest{}.size()>(value);
    while (next_record()) {
        std::istringstream voter_line(line);
        ReplicationVoter voter;
        if (!(voter_line >> key >> voter.member >> voter.endpoint >> voter.user) || key != "voter" || voter_line >> extra)
            Bad("expected voter MEMBER ENDPOINT USER line");
        membership.voters.push_back(std::move(voter));
        if (membership.voters.size() > kMaxVoters) Bad("too many voters");
    }
    std::ranges::sort(membership.voters, {}, &ReplicationVoter::member);
    CheckMembership(membership);
    return membership;
}

std::string ReplicationDigestHex(const crypto::Sha256Digest& digest) {
    constexpr std::string_view digits = "0123456789abcdef";
    std::string hex;
    hex.reserve(2U * digest.size());
    for (auto byte : digest) {
        hex.push_back(digits[byte >> 4U]);
        hex.push_back(digits[byte & 15U]);
    }
    return hex;
}

std::string PrintReplicationGenesis(const std::filesystem::path& root) {
    RequireNotBackupDirectory(root, AccessMode::kReadWrite);
    if (!ReadDataDirManifest(root)) Bad("genesis needs an initialized directory");
    const ProcessLock lock(root);
    RequireNotBackupDirectory(root, AccessMode::kReadWrite);
    RequireStandaloneMutation(root);
    RequireSettledCut(root);
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest) Bad("directory manifest disappeared");
    (void)ReplicationDirectoryLog::Read(root, *manifest, std::nullopt);
    RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite);
    return ReplicationDigestHex(GenesisDigest(root, *manifest, false));
}

void ValidateReplicationSeed(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationMembership& requested) {
    RequireSettledCut(root);
    (void)ReplicationDirectoryLog::Read(root, manifest, std::nullopt);
    auto prospective = manifest;
    prospective.features.incompat |= kFeatureQuorumFailover;
    prospective.replication_membership = requested;
    (void)SerializeDataDirManifest(prospective);
    const auto users = ReadUsersFile(root);
    if (!users || std::ranges::any_of(requested.voters, [&](const auto& voter) {
            return !users->users.contains(voter.user);
        }))
        Bad("the genesis users file must contain every peer user");
    if (GenesisDigest(root, manifest, false) != requested.genesis)
        Bad("directory differs from the requested genesis cut");
}

std::optional<ReplicationMembership> ReadReplicationDecision(
    const std::filesystem::path& root, const DataDirManifest& directory) {
    const auto bytes = ReadOptionalRegularFile(root / kReplicationGenesisFileName, kMaxMembershipBytes + 28U,
        "replication bootstrap decision");
    if (!bytes) return std::nullopt;
    if (bytes->size() < 28U || !std::ranges::equal(kDecisionMagic, std::span(*bytes).first(4U)) ||
        ReadLe16(*bytes, 4U) != 1U || ReadLe16(*bytes, 6U) != 0U)
        Bad("invalid bootstrap decision header");
    const auto end = bytes->size() - 4U;
    if (ReadLe32(*bytes, end) != Crc32(bytes->data(), end)) Bad("bootstrap decision checksum");
    if ((directory.features.incompat & kFeatureQuorumFailover) == 0U)
        Bad("bootstrap decision requires quorum_failover");
    if (!std::ranges::equal(directory.data_dir_id, std::span(*bytes).subspan(8U, 16U)))
        Bad("bootstrap decision belongs to another directory");
    auto membership = DecodeReplicationMembership(std::span(*bytes).subspan(24U, end - 24U));
    if (directory.replication_membership && *directory.replication_membership != membership)
        Bad("bootstrap decision differs from published membership");
    return membership;
}

void RequireStandaloneMutation(const std::filesystem::path& root) {
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest) return;
    const auto decision = ReadFeatureActivationJournal(root);
    if ((manifest->features.incompat & kFeatureQuorumFailover) != 0U ||
        (decision && decision->feature == kFeatureQuorumFailover) ||
        ReadReplicationDecision(root, *manifest))
        Bad("managed replication fences offline mutations");
}

void ActivateReplicationGroup(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ProcessLock& lock) {
    RequireFeature(manifest.features, *FindFeature("feature_activation"));
    FeatureActivationJournal journal{manifest.data_dir_id, kFeatureQuorumFailover, {}};
    for (const auto& entry : std::filesystem::directory_iterator(root / "tables")) {
        const auto name = entry.path().filename().string();
        if (!IsValidTableName(name) || entry.symlink_status().type() != std::filesystem::file_type::directory) continue;
        const auto table = ReadStoreManifest(entry.path());
        if (!table) Bad("table manifest is missing");
        journal.tables.push_back({name, table->store_id});
    }
    std::ranges::sort(journal.tables, {}, &FeatureActivationTarget::name);
    WriteFeatureActivationJournal(root, journal);
    CompleteFeatureActivationJournal(root, journal, &lock);
}

void AdmitReplicationMembership(const std::filesystem::path& root, DataDirManifest& manifest,
    const std::optional<ReplicationMembership>& requested, const std::optional<ReplicationMembership>& pending) {
    RequireSettledCut(root);
    const bool active = (manifest.features.incompat & kFeatureQuorumFailover) != 0U;
    if (!active) Bad("bootstrap requires completed feature activation");
    const auto& published = manifest.replication_membership;
    if (requested && ((published && published != requested) || (pending && pending != requested)))
        Bad("startup membership differs from the recorded bootstrap");
    auto log = ReplicationDirectoryLog::Read(root, manifest, pending);
    if (log && log->committed() != 0U)
        Bad("committed directory log requires managed apply before startup");
    const auto selected = published ? published : pending ? pending : requested;
    if (!selected) return;

    const bool publish = !published;
    const bool upgrade = !manifest.replication_log_required;
    if (publish) {
        // Confirm the feature manifest and journal retirement before sealing,
        // including a restart that observed the journal removal after a crash.
        SyncFilePath(DataDirManifestPath(root));
        SyncDirectoryPath(root);
        if (!pending) CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_GENESIS_ONCE");
    }
    if ((upgrade || pending) && GenesisDigest(root, manifest, publish) != selected->genesis)
        Bad("directory differs from the sealed genesis cut");
    if (log) log->Confirm();
    if (upgrade) {
        auto replacement = manifest;
        replacement.replication_membership = selected;
        replacement.replication_log_required = true;
        const auto manifest_bytes = SerializeDataDirManifest(replacement);
        if (publish && !pending) {
            AtomicWrite(root / kReplicationGenesisFileName, EncodeDecision(manifest.data_dir_id, *selected),
                true, true, nullptr, nullptr, false, {}, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_GENESIS_AFTER_RENAME_ONCE");
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_GENESIS_ONCE");
        }
        if (!log) ReplicationDirectoryLog::Initialize(root, manifest.data_dir_id, *selected);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_MEMBERSHIP_ONCE");
        AtomicWrite(DataDirManifestPath(root), manifest_bytes, true, true, nullptr, nullptr, false, {},
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MEMBERSHIP_AFTER_RENAME_ONCE");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_MEMBERSHIP_ONCE");
        manifest = std::move(replacement);
    }
    if (pending || publish) {
        // A process may have died after replacement but before its directory
        // sync. A surviving matching decision is retired only after both syncs.
        SyncFilePath(DataDirManifestPath(root));
        SyncDirectoryPath(root);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_DECISION_REMOVE_ONCE");
        if (!std::filesystem::remove(root / kReplicationGenesisFileName)) Bad("bootstrap decision disappeared");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_DECISION_AFTER_UNLINK_ONCE");
        SyncDirectoryPath(root);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_DECISION_REMOVE_ONCE");
    }
    CleanupAtomicTmpArtifacts(root / kReplicationGenesisFileName);
    CleanupAtomicTmpArtifacts(root / kReplicationDirectoryLogName);
}

ReplicationGroup::ReplicationGroup(std::optional<ReplicationMembership> value)
    : membership(std::move(value)), roster_digest([&] {
        if (!membership) return std::string{};
        std::vector<std::uint8_t> bytes;
        PutVoters(bytes, membership->voters);
        return ReplicationDigestHex(crypto::Sha256Of(bytes));
    }()), live_(membership ? membership->voters.size() : 0U) {}

ReplicationGroup::Admission ReplicationGroup::AdmitPeer(std::string_view user, bool bound, std::string_view group,
    std::string_view member, std::string_view genesis, std::string_view roster,
    std::shared_ptr<const ReplicationVoter>& ticket) const {
    if (!bound || !membership || membership->local_member == member || roster != roster_digest ||
        group != StoreIdHex(membership->group) || genesis != ReplicationDigestHex(membership->genesis))
        return Admission::kMismatch;
    const auto found = std::ranges::find(membership->voters, member, &ReplicationVoter::member);
    if (found == membership->voters.end() || found->user != user) return Admission::kMismatch;
    auto prepared = std::make_shared<const ReplicationVoter>(*found);
    std::lock_guard lock(mutex_);
    auto& current = live_[static_cast<std::size_t>(found - membership->voters.begin())];
    if (ticket || !current.expired()) return Admission::kDuplicate;
    // No fallible work follows the decision before the session owns the ticket.
    EnterStatementDecision();
    ticket = std::move(prepared);
    current = ticket;
    return Admission::kAccepted;
}

void AppendReplicationGroup(std::string& reply, const ReplicationGroup* group, bool include_voters) {
    const auto text = [&](std::string_view key, std::string_view value) {
        Protocol::AppendBulk(reply, key);
        Protocol::AppendBulk(reply, value);
    };
    if (!group) {
        Protocol::AppendMapHeader(reply, 1U);
        text("state", "standalone");
        return;
    }
    const auto& membership = group->membership;
    Protocol::AppendMapHeader(reply, (membership ? 7U : 3U) + (include_voters ? 1U : 0U));
    text("state", membership ? "bootstrapped" : "bootstrap_required");
    Protocol::AppendBulk(reply, "writes_fenced");
    Protocol::AppendBoolean(reply, true);
    Protocol::AppendBulk(reply, "elections_fenced");
    Protocol::AppendBoolean(reply, true);
    if (membership) {
        text("group_id", StoreIdHex(membership->group));
        text("member_id", membership->local_member);
        text("genesis", ReplicationDigestHex(membership->genesis));
        text("roster_digest", group->roster_digest);
    }
    if (!include_voters) return;
    Protocol::AppendBulk(reply, "voters");
    Protocol::AppendArrayHeader(reply, membership ? membership->voters.size() : 0U);
    if (!membership) return;
    for (const auto& voter : membership->voters) {
        Protocol::AppendMapHeader(reply, 3U);
        text("member_id", voter.member);
        text("endpoint", voter.endpoint);
        text("peer_user", voter.user);
    }
}

}  // namespace chunkdb
