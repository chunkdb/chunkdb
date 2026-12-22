#include "replication_group.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdlib>
#include <limits>
#include <set>
#include <shared_mutex>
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
#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/uri.hpp"
#include "chunk_store_internal.hpp"
#include "commit_owner_bootstrap.hpp"
#include "cql.hpp"
#include "feature_activation_records.hpp"
#include "migrations_records.hpp"
#include "process_lock.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"
#include "replication_election.hpp"
#include "replication_genesis.hpp"
#include "replication_log_segments.hpp"
#include "replication_transfer.hpp"
#include "replication_tree.hpp"
#include "replication_writes.hpp"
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

#ifdef CHUNKDB_FAILPOINTS
bool FetchFailpointEnabled(const char* name) {
    const auto* value = std::getenv(name);
    return value != nullptr && value[0] != '\0';
}
#endif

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

bool CheckMembership(const ReplicationMembership& membership) {
    if (membership.group == StoreId{} || membership.genesis == crypto::Sha256Digest{})
        Bad("zero group ID or genesis digest");
    if (membership.voters.empty() || membership.voters.size() > kMaxVoters)
        Bad("expected 1 to 64 voters");
    const auto all = ~std::uint64_t{0} >> (kMaxVoters - membership.voters.size());
    if ((membership.initial_learners & ~all) || membership.initial_learners == all)
        Bad("invalid initial learners or no voters");
    std::set<std::pair<std::string, std::uint16_t>> endpoints;
    std::set<std::pair<std::string, std::uint16_t>> normalized;
    std::set<std::string_view> users;
    std::string_view previous;
    bool local = false;
    bool distinct = true;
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
        std::optional<std::string> mapped;
        in_addr ipv4{};
        in6_addr ipv6{};
        if (inet_pton(AF_INET, host.c_str(), &ipv4) == 1) {
            host.assign(reinterpret_cast<const char*>(&ipv4), sizeof(ipv4));
            host.insert(host.begin(), '4');
        } else if (inet_pton(AF_INET6, host.c_str(), &ipv6) == 1) {
            const auto* bytes = reinterpret_cast<const char*>(&ipv6);
            host.assign(bytes, sizeof(ipv6));
            host.insert(host.begin(), '6');
            if (IN6_IS_ADDR_V4MAPPED(&ipv6)) {
                mapped.emplace(bytes + 12U, sizeof(ipv4));
                mapped->insert(mapped->begin(), '4');
            }
        } else {
            if (host.find(':') != std::string::npos) Bad("invalid numeric IPv6 peer endpoint");
            for (auto& c : host) if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
            if (host.ends_with('.')) host.pop_back();
            if (host.empty()) Bad("invalid peer endpoint");
            host.insert(host.begin(), 'd');
        }
        if (!endpoints.emplace(host, uri.port).second)
            Bad("invalid or duplicate peer endpoint");
        if (!normalized.emplace(mapped ? *mapped : host, uri.port).second) distinct = false;
        previous = voter.member;
        local = local || voter.member == membership.local_member;
    }
    if (!local) Bad("local member is missing from the voter roster");
    return distinct;
}

void PutText(std::vector<std::uint8_t>& bytes, std::string_view text) {
    bytes.push_back(static_cast<std::uint8_t>(text.size()));
    bytes.insert(bytes.end(), text.begin(), text.end());
}

void PutVoters(std::vector<std::uint8_t>& bytes, const ReplicationMembership& membership) {
    const auto& voters = membership.voters;
    bytes.push_back(static_cast<std::uint8_t>(voters.size()));
    for (const auto& voter : voters) {
        PutText(bytes, voter.member);
        PutText(bytes, voter.endpoint);
        PutText(bytes, voter.user);
    }
    if (membership.initial_learners) WriteLe64(bytes, membership.initial_learners);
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
    std::uint64_t Term() {
        std::uint64_t term = 0U;
        const auto bytes = Take(8U);
        for (std::size_t i = 0; i < bytes.size(); ++i)
            term |= static_cast<std::uint64_t>(bytes[i]) << (8U * i);
        return term;
    }
    template <typename Array>
    void Copy(Array& value) {
        std::ranges::copy(Take(value.size()), value.begin());
    }
    [[nodiscard]] bool End() const noexcept { return remaining_.empty(); }
  private:
    std::span<const std::uint8_t> remaining_;
};

void CheckTermVote(const ReplicationMembership& membership, bool distinct, const ReplicationTermVote& state) {
    if (state.voted_for.empty()) return;
    if (state.term == 0U || !distinct ||
            std::ranges::find(membership.voters, state.voted_for, &ReplicationVoter::member) == membership.voters.end())
        Bad("invalid persisted replication vote");
}

void RequireSettledCut(const std::filesystem::path& root) {
    RequireNoPendingTableSwap(root);
    if (ReadFeatureActivationJournal(root) || CommitOwnerBootstrap::ReadPending(root) ||
        std::filesystem::exists(std::filesystem::symlink_status(root / kMigrationPendingFileName)))
        Bad("resolve pending directory recovery before sealing genesis");
}

void RequireNoOrphanedReplicationArtifacts(const std::filesystem::path& root) {
    for (const auto name : {kReplicationDirectoryLogName, kReplicationSegmentsName, kReplicationInventoryName, kReplicationApplyName,
            kReplicationAppliedName, kReplicationInstallName}) {
        if (std::filesystem::symlink_status(root / name).type() != std::filesystem::file_type::not_found)
            Bad("replication artifact has no bootstrap or membership owner");
    }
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

bool HasDistinctReplicationEndpoints(const ReplicationMembership& membership) {
    return CheckMembership(membership);
}

std::vector<std::uint8_t> EncodeReplicationMembership(const ReplicationMembership& membership, bool requires_log,
    const std::optional<ReplicationTermVote>& term_vote) {
    const bool distinct = CheckMembership(membership);
    auto version = requires_log ? std::uint8_t{2U} : std::uint8_t{1U};
    if (term_vote) {
        if (!requires_log) Bad("term and vote require a directory log");
        CheckTermVote(membership, distinct, *term_vote);
        if (term_vote->synchronous && !term_vote->participating) Bad("synchronous writes require elections");
        version = term_vote->synchronous ? 5U : term_vote->participating ? 4U : 3U;
    }
    if (membership.initial_learners) version |= 0x10U;
    std::vector<std::uint8_t> bytes{version};
    bytes.insert(bytes.end(), membership.group.begin(), membership.group.end());
    bytes.insert(bytes.end(), membership.genesis.begin(), membership.genesis.end());
    PutText(bytes, membership.local_member);
    PutVoters(bytes, membership);
    if (term_vote) {
        WriteLe64(bytes, term_vote->term);
        PutText(bytes, term_vote->voted_for);
    }
    return bytes;
}

ReplicationMembership DecodeReplicationMembership(std::span<const std::uint8_t> bytes, bool* requires_log,
    std::optional<ReplicationTermVote>* term_vote) {
    if (bytes.size() > kMaxMembershipBytes) Bad("membership is too large");
    MembershipReader reader(bytes);
    const auto tag = reader.Take(1U).front();
    const auto version = tag & 0xefU;
    const bool supported = version == 1U || (version == 2U && requires_log) ||
        (version >= 3U && version <= 5U && requires_log && term_vote);
    if (!supported) Bad("unknown membership version");
    ReplicationMembership membership;
    reader.Copy(membership.group);
    reader.Copy(membership.genesis);
    membership.local_member = reader.Text();
    const auto count = reader.Take(1U).front();
    if (count > kMaxVoters) Bad("too many voters");
    membership.voters.reserve(count);
    for (std::size_t i = 0; i < count; ++i)
        membership.voters.push_back({reader.Text(), reader.Text(), reader.Text()});
    if (tag & 0x10U) {
        membership.initial_learners = reader.Term();
        if (!membership.initial_learners) Bad("empty learner mask");
    }
    const bool distinct = CheckMembership(membership);
    std::optional<ReplicationTermVote> state;
    if (version >= 3U) {
        state = ReplicationTermVote{reader.Term(), reader.Text(), version >= 4U, version == 5U};
        CheckTermVote(membership, distinct, *state);
    }
    if (!reader.End()) Bad("trailing membership bytes");
    if (requires_log) *requires_log = version != 1U;
    if (term_vote) *term_vote = std::move(state);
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
    std::set<std::string> learners;
    while (next_record()) {
        std::istringstream voter_line(line);
        ReplicationVoter voter;
        if (!(voter_line >> key >> voter.member >> voter.endpoint >> voter.user) ||
                (key != "voter" && key != "learner") || voter_line >> extra)
            Bad("expected voter MEMBER ENDPOINT USER line");
        if (key == "learner") learners.insert(voter.member);
        membership.voters.push_back(std::move(voter));
        if (membership.voters.size() > kMaxVoters) Bad("too many voters");
    }
    std::ranges::sort(membership.voters, {}, &ReplicationVoter::member);
    for (std::size_t i = 0; i < membership.voters.size(); ++i)
        if (learners.contains(membership.voters[i].member)) membership.initial_learners |= std::uint64_t{1} << i;
    if (!CheckMembership(membership)) Bad("invalid or duplicate peer endpoint");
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

std::string PrintReplicationGenesis(const std::filesystem::path& root, bool convert_shared_logs) {
    RequireNotBackupDirectory(root, AccessMode::kReadWrite);
    if (!ReadDataDirManifest(root)) Bad("genesis needs an initialized directory");
    const ProcessLock lock(root);
    RequireNotBackupDirectory(root, AccessMode::kReadWrite);
    RequireStandaloneMutation(root);
    RequireSettledCut(root);
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest) Bad("directory manifest disappeared");
    RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite);
    if ((manifest->features.incompat & kFeatureCatalogRevision) == 0U)
        Bad("new replication seeds require catalog_revision");
    const auto before = ReadCatalogRevision(root);
    std::optional<ProcessLock> serving;
    if (convert_shared_logs || !before || before->in_progress || before->revision == std::numeric_limits<std::uint64_t>::max())
        serving.emplace(root, ProcessLock::Mode::kServingManaged);
    if (convert_shared_logs) ReplicationGenesis::ConvertSharedLogs(root, lock);
    if (!before || before->in_progress || before->revision == std::numeric_limits<std::uint64_t>::max()) {
        const auto baseline = before && before->revision < std::numeric_limits<std::uint64_t>::max()
            ? CatalogRevisionRecord{.epoch = before->epoch, .revision = before->revision + 1U, .digest = before->digest}
            : CatalogRevisionRecord{.epoch = NewStoreId()};
        AtomicWrite(root / kCatalogRevisionFileName, EncodeCatalogRevision(baseline), true, true);
    }
    return ReplicationDigestHex(ReplicationGenesis::Digest(root, *manifest, false));
}

void ValidateReplicationSeed(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationMembership& requested) {
    RequireSettledCut(root);
    (void)ReplicationDirectoryLog::Read(root, manifest, std::nullopt);
    auto prospective = manifest;
    prospective.features.incompat |= kFeatureQuorumFailover;
    prospective.replication_membership = requested;
    (void)SerializeDataDirManifest(prospective);
    const auto catalog = ReadCatalogRevision(root);
    if ((manifest.features.incompat & kFeatureCatalogRevision) == 0U || !catalog || catalog->in_progress ||
            catalog->revision == std::numeric_limits<std::uint64_t>::max())
        Bad("settle the catalog baseline with --print-replication-genesis before bootstrapping");
    const auto users = ReadUsersFile(root);
    if (!users || std::ranges::any_of(requested.voters, [&](const auto& voter) {
            return !users->users.contains(voter.user);
        }))
        Bad("the genesis users file must contain every peer user");
    if (ReplicationGenesis::Digest(root, manifest, false) != requested.genesis)
        Bad("directory differs from the requested genesis cut");
}

std::optional<ReplicationMembership> ReadReplicationDecision(
    const std::filesystem::path& root, const DataDirManifest& directory) {
    if (std::filesystem::symlink_status(root / kReplicationInstallName).type() !=
            std::filesystem::file_type::not_found) {
        if (!directory.replication_log_required || !directory.replication_membership)
            Bad("install decision requires completed membership");
        RequireSettledCut(root);
    }
    const auto bytes = ReadOptionalRegularFile(root / kReplicationGenesisFileName, kMaxMembershipBytes + 28U,
        "replication bootstrap decision");
    if (!bytes) {
        if (!directory.replication_membership) RequireNoOrphanedReplicationArtifacts(root);
        return std::nullopt;
    }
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
    if (directory.replication_term_vote) Bad("term and vote require a retired bootstrap decision");
    return membership;
}

void RequireStandaloneMutation(const std::filesystem::path& root) {
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest) {
        RequireNoOrphanedReplicationArtifacts(root);
        return;
    }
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

void PersistReplicationTermVote(const std::filesystem::path& root, DataDirManifest& expected,
    ReplicationTermVote next) {
    RequireSettledCut(root);
    auto live = ReadDataDirManifest(root);
    if (!live || live->data_dir_id != expected.data_dir_id || !live->replication_log_required ||
            live->replication_membership != expected.replication_membership ||
            ReadReplicationDecision(root, *live))
        Bad("term and vote require the admitted membership and retired bootstrap decision");
    const auto& current = live->replication_term_vote;
    if (current != expected.replication_term_vote)
        Bad("replication term and vote changed since admission; restart required");
    if (current) {
        if (current->participating && !next.participating) Bad("cannot disable election participation");
        next.synchronous = next.synchronous || current->synchronous;
        if (next.term < current->term) Bad("replication term cannot regress");
        if (next.term == current->term && !current->voted_for.empty() && next.voted_for != current->voted_for)
            Bad("replication vote already recorded for this term");
        if (next == *current) {
            // Another field can have changed since admission.
            expected = std::move(*live);
            return;
        }
    }
    live->replication_term_vote = std::move(next);
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(*live), true, true, nullptr, nullptr, false, [] {
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_BEFORE_RENAME_ONCE");
        }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_AFTER_RENAME_ONCE", true, {},
        "CHUNKDB_FAILPOINT_REPLICATION_TERM_SYNC_FAIL_ONCE");
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_AFTER_SYNC_ONCE");
    expected = std::move(*live);
}

void RequirePinnedCatchUp(const DataDirManifest& manifest, const ReplicationDirectoryLog& log) {
    // The committed-end term describes the suffix. Election authority belongs to the sender.
    const auto& state = manifest.replication_term_vote;
    if (state && (state->participating || !state->voted_for.empty() || state->term > log.last().term))
        Bad("catch-up now requires an authenticated current leader");
}

AdmittedReplicationMembership AdmitReplicationMembership(
    const std::filesystem::path& root, DataDirManifest& manifest,
    const std::optional<ReplicationMembership>& requested, const std::optional<ReplicationMembership>& pending,
    const std::function<ReplicationTransfer(
        const ReplicationMembership&, const ReplicationDirectoryLog&)>& startup_fetch) {
    RequireSettledCut(root);
    const bool active = (manifest.features.incompat & kFeatureQuorumFailover) != 0U;
    if (!active) Bad("bootstrap requires completed feature activation");
    const auto& published = manifest.replication_membership;
    if (requested && ((published && published != requested) || (pending && pending != requested)))
        Bad("startup membership differs from the recorded bootstrap");
    auto log = ReplicationDirectoryLog::Read(root, manifest, pending);
    if (startup_fetch && log) RequirePinnedCatchUp(manifest, *log);
    if (!log && std::filesystem::symlink_status(root / kReplicationApplyName).type() != std::filesystem::file_type::not_found)
        Bad("apply decision requires a committed directory log");
    const auto selected = published ? published : pending ? pending : requested;
    if (!selected) {
        if (startup_fetch) Bad("catch-up requires bootstrapped membership");
        return {};
    }

    // Both exclusive locks are held. Reclaim interrupted log and manifest
    // replacements before publication needs space for a new temporary, even
    // when their process ID belongs to another live process now.
    CleanupAtomicTmpArtifacts(root / kReplicationDirectoryLogName, /*exclusively_owned=*/true);
    CleanupAtomicTmpArtifacts(DataDirManifestPath(root), /*exclusively_owned=*/true);
    const bool publish = !published;
    const bool upgrade = !manifest.replication_log_required;
    if (publish) {
        // Confirm the feature manifest and journal retirement before sealing,
        // including a restart that observed the journal removal after a crash.
        SyncFilePath(DataDirManifestPath(root));
        SyncDirectoryPath(root);
        if (!pending) CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_GENESIS_ONCE");
    }
    if (log && pending && ReplicationGenesis::Digest(root, manifest, publish) != selected->genesis)
        Bad("directory differs from the sealed genesis cut");
    const auto digest = log ? log->inventory_digest()
        : ReplicationGenesis::Seal(root, manifest, publish, selected->genesis, [&] {
            if (!publish || pending) return;
            AtomicWrite(root / kReplicationGenesisFileName, EncodeDecision(manifest.data_dir_id, *selected),
                true, true, nullptr, nullptr, false, {}, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_GENESIS_AFTER_RENAME_ONCE");
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_GENESIS_ONCE");
        });
    std::shared_ptr<const ReplicationGenesis> inventory;
    if (log) {
        log->Confirm();
        inventory = ReplayManagedCatalog(root, manifest, *log);
    } else {
        log = ReplicationDirectoryLog::Initialize(root, manifest.data_dir_id, *selected, digest);
        inventory = ReplicationGenesis::Read(root, manifest, digest);
    }
    if (upgrade) {
        auto replacement = manifest;
        replacement.replication_membership = selected;
        replacement.replication_log_required = true;
        const auto manifest_bytes = SerializeDataDirManifest(replacement);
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
    CleanupAtomicTmpArtifacts(root / kReplicationInventoryName);
    // Only a member that can still receive tables keeps staged files.
    const bool receives = startup_fetch ||
        (manifest.replication_term_vote && manifest.replication_term_vote->participating);
    PruneManagedTables(root, *log, std::nullopt, receives);
    if (!receives) DiscardUnfinishedReplicationTree(root);
    const bool distinct = HasDistinctReplicationEndpoints(*selected);
    if (startup_fetch) {
        if (!distinct) Bad("catch-up requires distinct peer endpoints");
        // The bootstrap path constructs a log with append disabled. Admitting
        // its persisted state here also checks that the bootstrap guard is gone.
        if (pending || upgrade) {
            log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt);
            if (!log) Bad("catch-up requires the published local log");
            log->Confirm();
        }
        auto batch = startup_fetch(*selected, *log);
        if (batch.snapshot || !batch.entries.empty())
            inventory = ApplyReplicationTransfer(root, manifest, *log, batch);
    }
    // Legacy logs and pinned imports can carry terms written before a local
    // term record existed. Adopt that floor and preserve a vote in the same
    // or a higher term across restart.
    const auto log_term = log->last().term;
    if (manifest.replication_term_vote && manifest.replication_term_vote->participating &&
            manifest.replication_term_vote->term < log_term)
        Bad("election term is behind the durable log");
    if (!manifest.replication_term_vote || manifest.replication_term_vote->term < log_term) {
        try {
            PersistReplicationTermVote(root, manifest, {.term = log_term});
        } catch (const DataDirManifestOptionsTooLarge&) {
            if (manifest.replication_term_vote) throw;
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery,
                "replication term and vote upgrade deferred because the manifest is full",
                {{"path", DataDirManifestPath(root).string()}});
            SyncFilePath(DataDirManifestPath(root));
            SyncDirectoryPath(root);
        }
    } else {
        SyncFilePath(DataDirManifestPath(root));
        SyncDirectoryPath(root);
    }
    return {.inventory = std::move(inventory), .fetch_view = distinct
        ? std::make_shared<const ReplicationLogFetchView>(std::move(*log).TakeFetchView()) : nullptr};
}

std::string ReplicationRosterDigest(const ReplicationMembership& membership) {
    std::vector<std::uint8_t> bytes;
    PutVoters(bytes, membership);
    return ReplicationDigestHex(crypto::Sha256Of(bytes));
}

ReplicationGroup::ReplicationGroup(std::optional<ReplicationMembership> value,
    std::shared_ptr<const ReplicationLogFetchView> view, std::optional<std::uint64_t> current_term)
    : membership(std::move(value)), roster_digest(membership ? ReplicationRosterDigest(*membership) : std::string{}),
      fetch_view(std::move(view)), term(current_term), live_(membership ? membership->voters.size() : 0U) {
#ifdef CHUNKDB_FAILPOINTS
    if (fetch_view) {
        // Capture the switches before the group can serve concurrent fetches.
        fail_fetch_entry_bound_.store(FetchFailpointEnabled("CHUNKDB_FAILPOINT_REPLICATION_FETCH_ENTRY_BOUND_ONCE"),
            std::memory_order_relaxed);
        fail_fetch_first_entry_byte_bound_.store(
            FetchFailpointEnabled("CHUNKDB_FAILPOINT_REPLICATION_FETCH_FIRST_ENTRY_BYTE_BOUND_ONCE"),
            std::memory_order_relaxed);
        fail_fetch_byte_bound_.store(FetchFailpointEnabled("CHUNKDB_FAILPOINT_REPLICATION_FETCH_BYTE_BOUND_ONCE"),
            std::memory_order_relaxed);
        fail_fetch_final_prefix_.store(FetchFailpointEnabled("CHUNKDB_FAILPOINT_REPLICATION_BAD_FINAL_PREFIX_ONCE"),
            std::memory_order_relaxed);
    }
#endif
}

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
    // A partition can leave a dead session holding its ticket until the idle
    // deadline. Election messages carry an instance checked at the registered
    // endpoint, so a member can reconnect without waiting for that deadline.
    if (ticket || (!election && !current.expired())) return Admission::kDuplicate;
    // No fallible work follows the decision before the session owns the ticket.
    EnterStatementDecision();
    ticket = std::move(prepared);
    current = ticket;
    return Admission::kAccepted;
}

std::string ReplicationGroup::FetchLog(std::uint64_t log_term, std::uint64_t index, std::uint64_t offset) const {
    if (!fetch_view)
        return Protocol::Error("INVALID_ARGUMENT", "replication log fetch is fenced", {{"reason", "replication_fenced"}});
    const auto& view = *fetch_view;
    const auto base = view.base;
    const auto committed = view.committed();
    const DirectoryLogEntry* next = nullptr;
    std::string_view state;
    if (index < base.index) state = "snapshot_required";
    else if (index > committed.index || log_term != (index == base.index ? base.term
            : view.entries[static_cast<std::size_t>(index - base.index - 1U)].position.term)) state = "no_match";
    else if (index == committed.index) state = "caught_up";
    else {
        next = &view.entries[static_cast<std::size_t>(index - base.index)];
        state = "entry";
        if (offset >= next->payload.size())
            return Protocol::Error("INVALID_ARGUMENT", "offset is outside the entry payload",
                {{"reason", "replication_offset"}});
    }
    auto fragment = std::span<const std::uint8_t>{};
    if (next) {
        const auto start = static_cast<std::size_t>(offset);
        fragment = std::span(next->payload).subspan(start, std::min(next->payload.size() - start, kReplicationFetchBytes));
    }
    // The server already admits a 64 KiB reply before dispatch. Keep both the
    // encoded reply and its capacity within that reservation.
    std::string reply;
    reply.reserve(512U + fragment.size());
    const auto number = [&](std::string_view key, std::uint64_t value) {
        Protocol::AppendBulk(reply, key);
        Protocol::AppendInteger(reply, value);
    };
    const bool matched = next != nullptr || state == "caught_up";
    Protocol::AppendMapHeader(reply, 5U + (matched ? 1U : 0U) + (next ? 5U : 0U));
    Protocol::AppendBulk(reply, "state");
    Protocol::AppendBulk(reply, state);
    number("base_term", base.term);
    number("base_index", base.index);
    auto commit_index = committed.index;
#ifdef CHUNKDB_FAILPOINTS
    if (next && index == 0U && offset == 0U && fail_fetch_entry_bound_.exchange(false, std::memory_order_relaxed))
        commit_index = kReplicationLogMaxEntries + 1U;
#endif
    number("commit_index", commit_index);
    number("commit_term", committed.term);
    if (matched) {
        auto prefix = view.prefixes[static_cast<std::size_t>(index - base.index)];
#ifdef CHUNKDB_FAILPOINTS
        if (state == "caught_up" && fail_fetch_final_prefix_.exchange(false, std::memory_order_relaxed))
            prefix.front() ^= 1U;
#endif
        Protocol::AppendBulk(reply, "preceding_prefix");
        Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(prefix.data()), prefix.size()});
    }
    if (next) {
        number("entry_term", next->position.term);
        number("entry_index", next->position.index);
        auto entry_size = next->payload.size();
#ifdef CHUNKDB_FAILPOINTS
        if (offset == 0U) {
            if (index == 0U && fail_fetch_first_entry_byte_bound_.exchange(false, std::memory_order_relaxed))
                entry_size = kReplicationLogMaxBytes + 1U;
            // This entry fits by itself but exceeds the remaining byte budget.
            if (index == 1U && fail_fetch_byte_bound_.exchange(false, std::memory_order_relaxed))
                entry_size = kReplicationLogMaxBytes;
        }
#endif
        number("entry_size", entry_size);
        number("offset", offset);
        Protocol::AppendBulk(reply, "data");
        Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(fragment.data()), fragment.size()});
    }
    return reply;
}

bool ReplicationGroup::RecoveryRequired() const {
    const std::shared_lock lock(publication);
    return recovery_required;
}

struct ReplicationSnapshotStream {
    DirectoryLogPosition position{};
    std::vector<std::uint8_t> bytes{};
    crypto::Sha256Digest digest{};
    // Holds the bytes instead, for a directory with synchronous writes.
    std::shared_ptr<const DirectoryCopy> copy{};
    [[nodiscard]] std::span<const std::uint8_t> view() const { return copy ? copy->snapshot : bytes; }
};

std::string ReplicationGroup::FetchSnapshot(const std::filesystem::path& root, std::uint64_t log_term,
    std::uint64_t index, std::uint64_t offset, std::shared_ptr<const ReplicationSnapshotStream>& stream) const {
    // A log view serves pinned receivers of a compacted log. During an
    // election only the serving leader supplies its last committed record.
    const auto elected = election && !writes ? election->CommittedCut() : std::nullopt;
    DirectoryLogPosition committed;
    if (writes) {
        // The live tables change with every write, so the leader serves a
        // private copy. It takes a while to make the first one.
        if (offset == 0U) {
            stream.reset();
            auto copy = writes->RequestCopy(log_term, index);
            if (!copy && writes->ServingTerm() == log_term && log_term != 0U) {
                const auto end = election->Status().committed;
                std::string reply;
                Protocol::AppendMapHeader(reply, 3U);
                Protocol::AppendBulk(reply, "state");
                Protocol::AppendBulk(reply, "preparing");
                Protocol::AppendBulk(reply, "commit_term");
                Protocol::AppendInteger(reply, end.term);
                Protocol::AppendBulk(reply, "commit_index");
                Protocol::AppendInteger(reply, end.index);
                return reply;
            }
            if (copy) {
                auto cut = std::make_shared<ReplicationSnapshotStream>();
                cut->position = copy->position;
                cut->digest = copy->digest;
                cut->copy = std::move(copy);
                stream = std::move(cut);
            }
        }
        if (stream) committed = stream->position;
    } else if (elected) committed = elected->entry.position;
    else if (!election && fetch_view && fetch_view->base.index != 0U) committed = fetch_view->committed();
    if (!membership || (!inventory && !writes) || !committed.index || log_term != committed.term || index > committed.index)
        return Protocol::Error("INVALID_ARGUMENT", "snapshot unavailable at that term and index",
            {{"reason", "replication_fenced"}});
    if (offset == 0U && !writes) {
        stream.reset();
        std::lock_guard lock(mutex_);
        // Peers that ask for one cut share its bytes.
        stream = snapshot_.lock();
        if (!stream || stream->position != committed) {
            auto cut = std::make_shared<ReplicationSnapshotStream>();
            cut->position = committed;
            const auto encode = [&](const DirectoryLogSnapshot& boundary) {
                cut->bytes = EncodeReplicationSnapshot(root, *membership, boundary, inventory->tables());
            };
            if (elected) encode(*elected);
            else if (fetch_view->entries.empty()) encode(fetch_view->snapshot);
            else encode({.entry = fetch_view->entries.back(),
                .preceding_prefix = fetch_view->prefixes[fetch_view->entries.size() - 1U]});
            cut->digest = crypto::Sha256Of(cut->bytes);
            stream = std::move(cut);
            snapshot_ = stream;
        }
    }
    if (!stream || stream->position.term != log_term || index > stream->position.index || offset >= stream->view().size())
        return Protocol::Error("INVALID_ARGUMENT", "invalid snapshot offset", {{"reason", "replication_offset"}});
    const auto start = static_cast<std::size_t>(offset);
    const auto bytes = stream->view();
    const auto size = std::min(bytes.size() - start, kReplicationFetchBytes);
    std::string reply;
    reply.reserve(512U + size);
    const auto number = [&](std::string_view key, std::uint64_t value) {
        Protocol::AppendBulk(reply, key);
        Protocol::AppendInteger(reply, value);
    };
    Protocol::AppendMapHeader(reply, 9U);
    Protocol::AppendBulk(reply, "state");
    Protocol::AppendBulk(reply, "snapshot");
    number("commit_term", committed.term);
    number("commit_index", committed.index);
    number("snapshot_term", stream->position.term);
    number("snapshot_index", stream->position.index);
    number("snapshot_size", bytes.size());
    number("offset", offset);
    Protocol::AppendBulk(reply, "sha256");
    Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(stream->digest.data()), stream->digest.size()});
    Protocol::AppendBulk(reply, "data");
    Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(bytes.data() + start), size});
    if (start + size == bytes.size()) stream.reset();
    return reply;
}

std::string ReplicationGroup::FetchTree(const std::filesystem::path& root, std::string_view digest,
    std::optional<std::uint64_t> record, std::uint64_t offset, std::uint64_t limit) const {
    if ((!inventory && !writes) || (!fetch_view && !election))
        return Protocol::Error("INVALID_ARGUMENT", "table fetch is fenced", {{"reason", "replication_fenced"}});
    const auto committed = election ? election->Status().committed : fetch_view->committed();
    // The copy stays complete while this reads it, even if it is replaced.
    const auto copy = writes ? writes->CurrentCopy() : nullptr;
    const auto records = copy ? copy->records : inventory ? inventory->tables().records : ReplicationTreeRecords{};
    const auto tables = copy ? copy->directory / "tables" : root / "tables";
    const bool served = (copy || inventory) && digest == ReplicationDigestHex(records.tree.digest);
    std::vector<std::uint8_t> data;
    if (served) {
        const auto size = static_cast<std::size_t>(std::min<std::uint64_t>(limit, kReplicationPieceBytes));
        data = record ? ReadTreeContent(records, tables, *record, offset, size)
            : ReadTreeRecords(records, offset, size);
    }
    std::string reply;
    reply.reserve(512U + data.size());
    const auto number = [&](std::string_view key, std::uint64_t value) {
        Protocol::AppendBulk(reply, key);
        Protocol::AppendInteger(reply, value);
    };
    Protocol::AppendMapHeader(reply, served ? 6U : 3U);
    Protocol::AppendBulk(reply, "state");
    Protocol::AppendBulk(reply, served ? "tree" : "no_tree");
    number("commit_term", committed.term);
    number("commit_index", committed.index);
    if (!served) return reply;
    number("offset", offset);
    const auto checksum = crypto::Sha256Of(data);
    Protocol::AppendBulk(reply, "sha256");
    Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(checksum.data()), checksum.size()});
    Protocol::AppendBulk(reply, "data");
    Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(data.data()), data.size()});
    return reply;
}

std::string ReplicationRpcStatement(const std::string& instance, const ElectionRequest& request,
    std::optional<std::vector<std::uint8_t>>* parameter) {
    std::string line = request.vote ? "REPLICATION VOTE '" : "REPLICATION APPEND '";
    line += instance + "' " + std::to_string(request.term) + " " + std::to_string(request.previous.term) +
        " " + std::to_string(request.previous.index) + " '" + ReplicationDigestHex(request.prefix) + "'";
    if (!request.vote) line += " " + std::to_string(request.commit);
    const auto payload = [&](const std::vector<std::uint8_t>& bytes) {
        constexpr std::string_view digits = "0123456789abcdef";
        line += " '";
        for (const auto byte : bytes) {
            line += digits[byte >> 4U];
            line += digits[byte & 15U];
        }
        line += "'";
    };
    if (request.snapshot) {
        line += " SNAPSHOT '" + ReplicationDigestHex(request.snapshot->preceding) + "'";
        payload(request.snapshot->payload);
    } else if (!request.entries.empty() && parameter) {
        line += " ENTRIES $1";
        *parameter = ReplicationLogSegments::EncodeBatch(request.previous.index, request.commit, request.entries);
    } else if (!request.entries.empty()) {
        line += " ENTRY " + std::to_string(request.entries.front().position.term);
        payload(request.entries.front().payload);
    }
    return line;
}

std::string HandleReplicationRpc(ReplicationElection& election, std::string_view member, const cql::ReplicationRpc& rpc,
    std::span<const std::optional<std::string>> parameters) {
    ElectionRequest request{rpc.vote, rpc.term, {rpc.previous_term, rpc.previous_index},
        ParseHex<32U>(rpc.prefix), rpc.commit};
    if (rpc.entry_term) {
        const auto payload = ParseHex<96U>(rpc.payload);
        request.entries.push_back({{rpc.entry_term, rpc.previous_index + 1U}, {payload.begin(), payload.end()}});
    } else if (rpc.entries.index != 0U) {
        const auto& bytes = parameters[rpc.entries.index - 1U];
        if (!bytes) Bad("ENTRIES must not be NULL");
        const auto raw = crypto::Bytes(*bytes);
        request.entries = ReplicationLogSegments::DecodeBatch({raw.begin(), raw.end()}, rpc.previous_index);
    } else if (!rpc.snapshot.empty()) {
        const auto payload = ParseHex<96U>(rpc.payload);
        request.snapshot = ElectionSnapshot{ParseHex<32U>(rpc.snapshot), {payload.begin(), payload.end()}};
    }
    const auto result = election.Receive(member, rpc.instance, request);
    std::string reply;
    Protocol::AppendMapHeader(reply, 4U);
    Protocol::AppendBulk(reply, "term");
    Protocol::AppendInteger(reply, result.term);
    Protocol::AppendBulk(reply, rpc.vote ? "granted" : "matched");
    Protocol::AppendBoolean(reply, result.accepted);
    Protocol::AppendBulk(reply, "index");
    Protocol::AppendInteger(reply, result.index);
    Protocol::AppendBulk(reply, "prefix");
    Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(result.prefix.data()), result.prefix.size()});
    return reply;
}

std::uint64_t AppendReplicationGroup(std::string& reply, const ReplicationGroup* group, ReplicationGroupReply kind) {
    const auto text = [&](std::string_view key, std::string_view value) {
        Protocol::AppendBulk(reply, key);
        Protocol::AppendBulk(reply, value);
    };
    if (!group) {
        Protocol::AppendMapHeader(reply, 1U);
        text("state", "standalone");
        return 0U;
    }
    const auto& membership = group->membership;
    const bool include_voters = kind == ReplicationGroupReply::kShow;
    const bool offer_fetch = kind == ReplicationGroupReply::kPeerHello && group->fetch_view;
    const auto status = group->election ? std::optional{group->election->Status()} : std::nullopt;
    const bool show_cut = include_voters && (group->fetch_view || status);
    const bool show_term = status || (include_voters && group->term.has_value());
    const bool peer = kind == ReplicationGroupReply::kPeerHello;
    const bool sets = include_voters && membership && (status || membership->initial_learners);
    const auto term = status ? status->state.term : group->term.value_or(0U);
    Protocol::AppendMapHeader(reply, (membership ? 7U : 3U) + (include_voters ? 1U : 0U) +
        (offer_fetch ? 1U : 0U) + (show_cut ? 2U : 0U) + (show_term ? 1U : 0U) +
        (status ? 4U + (peer ? 3U : 0U) + (include_voters ? 4U : 0U) : 0U) + (sets ? 2U : 0U) +
        (include_voters && status && status->synchronous ? 3U : 0U));
    text("state", membership ? "bootstrapped" : "bootstrap_required");
    Protocol::AppendBulk(reply, "writes_fenced");
    Protocol::AppendBoolean(reply, !status || !status->serving);
    Protocol::AppendBulk(reply, "elections_fenced");
    Protocol::AppendBoolean(reply, !status || !status->enabled);
    if (membership) {
        text("group_id", StoreIdHex(membership->group));
        text("member_id", membership->local_member);
        text("genesis", ReplicationDigestHex(membership->genesis));
        text("roster_digest", group->roster_digest);
    }
    if (offer_fetch) {
        Protocol::AppendBulk(reply, "log_fetch");
        Protocol::AppendBoolean(reply, true);
    }
    if (show_term) {
        Protocol::AppendBulk(reply, "term");
        Protocol::AppendInteger(reply, term);
    }
    if (status) {
        text("role", status->role);
        text("leader_id", status->leader);
        const auto leader = std::ranges::find(membership->voters, status->leader, &ReplicationVoter::member);
        text("leader_endpoint", leader == membership->voters.end() ? std::string_view{} : leader->endpoint);
        text("mode", status->synchronous ? "synchronous" : "membership");
        if (peer) {
            Protocol::AppendBulk(reply, "sync_writes");
            Protocol::AppendBoolean(reply, status->synchronous);
            text("instance_id", group->election->instance);
            text("catalog_cut", group->election->CatalogCut());
        }
        if (include_voters) {
            text("voted_for", status->state.voted_for);
            Protocol::AppendBulk(reply, "last_term");
            Protocol::AppendInteger(reply, status->last.term);
            Protocol::AppendBulk(reply, "last_index");
            Protocol::AppendInteger(reply, status->last.index);
            Protocol::AppendBulk(reply, "applied_index");
            Protocol::AppendInteger(reply, group->writes ? group->writes->Applied() : status->committed.index);
        }
        if (include_voters && status->synchronous) {
            Protocol::AppendBulk(reply, "durable_index");
            Protocol::AppendInteger(reply, status->durable);
            Protocol::AppendBulk(reply, "applied_durable_index");
            Protocol::AppendInteger(reply, status->applied_durable);
            Protocol::AppendBulk(reply, "progress");
            Protocol::AppendArrayHeader(reply, status->peers.size());
            for (const auto& progress : status->peers) {
                Protocol::AppendMapHeader(reply, 3U);
                text("member_id", progress.member);
                Protocol::AppendBulk(reply, "matched_index");
                Protocol::AppendInteger(reply, progress.matched);
                Protocol::AppendBulk(reply, "needs_snapshot");
                Protocol::AppendBoolean(reply, progress.needs_snapshot);
            }
        }
    }
    if (show_cut) {
        const auto committed = status ? status->committed : group->fetch_view->committed();
        Protocol::AppendBulk(reply, "commit_term");
        Protocol::AppendInteger(reply, committed.term);
        Protocol::AppendBulk(reply, "commit_index");
        Protocol::AppendInteger(reply, committed.index);
    }
    if (!include_voters) return term;
    const auto configuration = status ? status->configuration :
        membership ? BootstrapConfiguration(*membership) : VoterConfiguration{};
    const auto members = [&](std::string_view key, std::uint64_t mask) {
        Protocol::AppendBulk(reply, key);
        Protocol::AppendArrayHeader(reply, static_cast<std::size_t>(std::popcount(mask)));
        if (!membership) return;
        for (std::size_t i = 0; i < membership->voters.size(); ++i) {
            if (!(mask & (std::uint64_t{1} << i))) continue;
            const auto& voter = membership->voters[i];
            Protocol::AppendMapHeader(reply, 3U);
            text("member_id", voter.member);
            text("endpoint", voter.endpoint);
            text("peer_user", voter.user);
        }
    };
    members("voters", configuration.voters);
    if (sets) {
        members("incoming_voters", configuration.incoming);
        members("learners", membership->initial_learners &
            ~(configuration.voters | configuration.incoming | configuration.retired));
    }
    return term;
}

}  // namespace chunkdb
