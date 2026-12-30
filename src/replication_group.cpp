#include "replication_group.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <shared_mutex>
#include <sstream>
#include <stdexcept>
#include <tuple>
#include <utility>

#include "backup.hpp"
#include "catalog_revision.hpp"
#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunk_store_internal.hpp"
#include "commit_owner_bootstrap.hpp"
#include "cql.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "process_lock.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"
#include "replication_election.hpp"
#include "replication_genesis.hpp"
#include "replication_indexes.hpp"
#include "replication_log_segments.hpp"
#include "replication_tree.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_swap_guard.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace chunkdb {
namespace {

constexpr std::size_t kMaxBootstrapBytes = 32768U;
// A bootstrap file of that size and the fixed fields of its records.
constexpr std::size_t kMaxMembershipBytes = 40960U;
constexpr std::array<std::uint8_t, 4> kDecisionMagic{'C', 'K', 'R', 'G'};
constexpr std::uint16_t kDecisionVersion = 2U;
constexpr std::size_t kDecisionHeaderBytes = 24U;
// The directory founds its group. Its stage is zero.
constexpr std::uint8_t kCreateDecision = 1U;
// The directory joins one. The stages say whether the group has admitted it.
constexpr std::uint8_t kJoinDecision = 2U;
constexpr std::uint8_t kJoinRequested = 1U;
constexpr std::uint8_t kJoinAdmitted = 2U;
// An admission holds a membership, a directory manifest and a catalog record.
constexpr std::size_t kMaxDecisionBytes = kDecisionHeaderBytes + kMaxMembershipBytes + kDataDirManifestMaxSize +
    kCatalogRevisionFileSize + 12U;
constexpr std::uint8_t kMembershipVersion = 6U;
constexpr std::uint8_t kFounderOrigin = 1U;
constexpr std::uint8_t kJoinedOrigin = 2U;
constexpr std::uint16_t kRequiredSection = 1U;
// Roster and mode of a directory that a bootstrap file made. A membership
// without it has elections and synchronous writes.
constexpr std::uint16_t kBootstrapSection = 1U;
// The admitted index of a joined member, and the endpoint that admitted it.
constexpr std::uint16_t kAdmissionSection = 2U;
constexpr std::uint8_t kParticipating = 1U;
constexpr std::uint8_t kSynchronous = 2U;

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
    MemberRecord own;
    own.identity = membership.identity;
    own.name = membership.local_member;
    own.endpoint = membership.endpoint;
    (void)EncodeMemberRecord(own);  // checks them
    if (membership.joined ? membership.admitted < 2U || membership.admitted_by.empty()
                          : membership.admitted != 0U || !membership.admitted_by.empty())
        Bad("a joined member has the index of its admission and the endpoint that gave it, and a founder has none");
    if (membership.joined) (void)EndpointKey(membership.admitted_by);  // checks it
    if (membership.founders.empty()) return;
    if (membership.joined) Bad("a joined member has no bootstrap roster");
    std::string_view previous;
    bool local = false;
    for (const auto& record : membership.founders) {
        if (!previous.empty() && previous >= record.name) Bad("unordered or duplicate member ID");
        if (record.incoming || record.wants_vote) Bad("a bootstrap roster has no change in progress");
        previous = record.name;
        local = local || (record.identity == membership.identity && record.name == membership.local_member &&
            record.endpoint == membership.endpoint);
    }
    CheckGroupMembers(FoundingMembers(membership));
    if (!local) Bad("local member is missing from the voter roster");
}

void PutText(std::vector<std::uint8_t>& bytes, std::string_view text) {
    bytes.push_back(static_cast<std::uint8_t>(text.size()));
    bytes.insert(bytes.end(), text.begin(), text.end());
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
    std::uint8_t Byte() { return Take(1U).front(); }
    std::string Text() {
        const auto bytes = Take(Byte());
        return {bytes.begin(), bytes.end()};
    }
    std::uint64_t Number(std::size_t width) {
        std::uint64_t value = 0U;
        const auto bytes = Take(width);
        for (std::size_t i = 0; i < width; ++i) value |= static_cast<std::uint64_t>(bytes[i]) << (8U * i);
        return value;
    }
    // One record with its own length in front.
    MemberRecord Record() {
        auto ahead = *this;
        return DecodeMemberRecord(Take(2U + static_cast<std::size_t>(ahead.Number(2U))));
    }
    template <typename Array>
    void Copy(Array& value) {
        std::ranges::copy(Take(value.size()), value.begin());
    }
    [[nodiscard]] bool End() const noexcept { return remaining_.empty(); }
  private:
    std::span<const std::uint8_t> remaining_;
};

void CheckTermVote(const ReplicationTermVote& state) {
    if (state.voted_for != MemberIdentity{} && state.term == 0U) Bad("invalid persisted replication vote");
    if (state.synchronous && !state.participating) Bad("synchronous writes require elections");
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

// What a member starts with. A bootstrap file leaves elections and synchronous
// writes to later starts.
ReplicationTermVote InitialTermVote(const ReplicationMembership& membership) {
    const bool created = membership.founders.empty();
    return {.term = 0U, .voted_for = {}, .participating = created, .synchronous = created};
}

// The file chunkdb.replication.pending.
struct DecisionFile {
    std::uint8_t kind = 0U;
    std::uint8_t stage = 0U;
    // Zero before a joining directory knows the one of its group.
    StoreId directory{};
    std::vector<std::uint8_t> payload{};
};

std::vector<std::uint8_t> EncodeDecisionFile(const DecisionFile& decision) {
    std::vector<std::uint8_t> bytes(kDecisionMagic.begin(), kDecisionMagic.end());
    WriteLe16(bytes, kDecisionVersion);
    bytes.push_back(decision.kind);
    bytes.push_back(decision.stage);
    bytes.insert(bytes.end(), decision.directory.begin(), decision.directory.end());
    bytes.insert(bytes.end(), decision.payload.begin(), decision.payload.end());
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

std::optional<DecisionFile> ReadDecisionFile(const std::filesystem::path& root) {
    const auto bytes = ReadOptionalRegularFile(root / kReplicationGenesisFileName, kMaxDecisionBytes,
        "replication bootstrap decision");
    if (!bytes) return std::nullopt;
    if (bytes->size() < kDecisionHeaderBytes + 4U || !std::ranges::equal(kDecisionMagic, std::span(*bytes).first(4U)) ||
        ReadLe16(*bytes, 4U) != kDecisionVersion)
        Bad("invalid bootstrap decision header");
    DecisionFile decision;
    decision.kind = (*bytes)[6U];
    decision.stage = (*bytes)[7U];
    const bool known = decision.kind == kCreateDecision ? decision.stage == 0U : decision.kind == kJoinDecision &&
        (decision.stage == kJoinRequested || decision.stage == kJoinAdmitted);
    if (!known) Bad("invalid bootstrap decision header");
    const auto end = bytes->size() - 4U;
    if (ReadLe32(*bytes, end) != Crc32(bytes->data(), end)) Bad("bootstrap decision checksum");
    std::ranges::copy(std::span(*bytes).subspan(8U, decision.directory.size()), decision.directory.begin());
    const auto payload = std::span(*bytes).subspan(kDecisionHeaderBytes, end - kDecisionHeaderBytes);
    decision.payload.assign(payload.begin(), payload.end());
    return decision;
}

std::vector<std::uint8_t> EncodeDecision(const StoreId& directory, const ReplicationMembership& membership) {
    DecisionFile decision;
    decision.kind = kCreateDecision;
    decision.directory = directory;
    decision.payload = EncodeReplicationMembership(membership, InitialTermVote(membership));
    return EncodeDecisionFile(decision);
}

DecisionFile MakeJoinDecision(const ReplicationJoinDecision& join) {
    DecisionFile decision;
    decision.kind = kJoinDecision;
    auto& payload = decision.payload;
    if (!join.membership) {
        decision.stage = kJoinRequested;
        const auto group = join.group.value_or(StoreId{});
        payload.insert(payload.end(), group.begin(), group.end());
        payload.insert(payload.end(), join.asked.begin(), join.asked.end());
        const auto self = EncodeMemberRecord(join.self);
        payload.insert(payload.end(), self.begin(), self.end());
        return decision;
    }
    decision.stage = kJoinAdmitted;
    decision.directory = ParseDataDirManifest(join.manifest).data_dir_id;
    const auto add = [&](const std::vector<std::uint8_t>& part) {
        WriteLe32(payload, static_cast<std::uint32_t>(part.size()));
        payload.insert(payload.end(), part.begin(), part.end());
    };
    const auto membership = EncodeReplicationMembership(*join.membership, InitialTermVote(*join.membership));
    add(membership);
    add(join.manifest);
    add(join.catalog);
    return decision;
}

ReplicationJoinDecision ReadJoinDecision(const DecisionFile& decision) {
    ReplicationJoinDecision join;
    MembershipReader reader(decision.payload);
    if (decision.stage == kJoinRequested) {
        StoreId group{};
        reader.Copy(group);
        if (group != StoreId{}) join.group = group;
        reader.Copy(join.asked);
        join.self = reader.Record();
        if (decision.directory != StoreId{} || join.asked == StoreId{} || join.self.admitted != 0U || !reader.End())
            Bad("invalid request to join a group");
        return join;
    }
    const auto part = [&] {
        const auto bytes = reader.Take(static_cast<std::size_t>(reader.Number(4U)));
        return std::vector<std::uint8_t>(bytes.begin(), bytes.end());
    };
    ReplicationTermVote state;
    const auto encoded = part();
    join.membership = DecodeReplicationMembership(encoded, &state);
    join.manifest = part();
    join.catalog = part();
    const auto& membership = *join.membership;
    const auto manifest = ParseDataDirManifest(join.manifest);
    if (!reader.End() || !membership.joined || state != InitialTermVote(membership) ||
        manifest.data_dir_id != decision.directory || manifest.replication_membership ||
        (manifest.features.incompat & kFeatureQuorumFailover) == 0U || DecodeCatalogRevision(join.catalog).in_progress)
        Bad("invalid admission to a group");
    join.group = membership.group;
    join.asked = membership.group;
    join.self.identity = membership.identity;
    join.self.name = membership.local_member;
    join.self.endpoint = membership.endpoint;
    return join;
}

bool HasSettledCatalog(const std::optional<CatalogRevisionRecord>& catalog) {
    return catalog && !catalog->in_progress && catalog->revision != std::numeric_limits<std::uint64_t>::max();
}

// A genesis needs a finished catalog revision that can still grow.
void SettleCatalogBaseline(const std::filesystem::path& root) {
    const auto before = ReadCatalogRevision(root);
    if (HasSettledCatalog(before)) return;
    const auto baseline = before && before->revision < std::numeric_limits<std::uint64_t>::max()
        ? CatalogRevisionRecord{.epoch = before->epoch, .revision = before->revision + 1U, .digest = before->digest}
        : CatalogRevisionRecord{.epoch = NewStoreId()};
    AtomicWrite(root / kCatalogRevisionFileName, EncodeCatalogRevision(baseline), true, true);
}

// Everything that a genesis needs besides the digest of its files.
void CheckReplicationSeed(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationMembership& requested) {
    RequireSettledCut(root);
    (void)ReplicationDirectoryLog::Read(root, manifest, std::nullopt);
    auto prospective = manifest;
    prospective.features.incompat |= kFeatureQuorumFailover;
    prospective.replication_membership = requested;
    prospective.replication_term_vote = InitialTermVote(requested);
    (void)SerializeDataDirManifest(prospective);
    if ((manifest.features.incompat & kFeatureCatalogRevision) == 0U || !HasSettledCatalog(ReadCatalogRevision(root)))
        Bad("settle the catalog baseline with --print-replication-genesis before bootstrapping");
    if (!ReadUsersFile(root)) Bad("the genesis needs a users file");
}

}  // namespace

std::vector<std::uint8_t> EncodeReplicationMembership(const ReplicationMembership& membership,
    const ReplicationTermVote& state) {
    CheckMembership(membership);
    CheckTermVote(state);
    std::vector<std::uint8_t> sections;
    if (!membership.founders.empty()) {
        std::vector<std::uint8_t> roster;
        roster.push_back(static_cast<std::uint8_t>((state.participating ? kParticipating : 0U) |
            (state.synchronous ? kSynchronous : 0U)));
        roster.push_back(static_cast<std::uint8_t>(membership.founders.size()));
        for (const auto& founder : membership.founders) {
            const auto record = EncodeMemberRecord(founder);
            roster.insert(roster.end(), record.begin(), record.end());
        }
        WriteLe16(sections, kBootstrapSection);
        WriteLe16(sections, kRequiredSection);
        WriteLe32(sections, static_cast<std::uint32_t>(roster.size()));
        sections.insert(sections.end(), roster.begin(), roster.end());
    } else if (!state.synchronous) {
        Bad("a membership without a bootstrap roster has synchronous writes");
    }
    if (membership.joined) {
        WriteLe16(sections, kAdmissionSection);
        WriteLe16(sections, kRequiredSection);
        WriteLe32(sections, static_cast<std::uint32_t>(9U + membership.admitted_by.size()));
        WriteLe64(sections, membership.admitted);
        PutText(sections, membership.admitted_by);
    }
    sections.insert(sections.end(), membership.unknown.begin(), membership.unknown.end());
    std::vector<std::uint8_t> bytes{kMembershipVersion};
    bytes.insert(bytes.end(), membership.group.begin(), membership.group.end());
    bytes.insert(bytes.end(), membership.genesis.begin(), membership.genesis.end());
    bytes.insert(bytes.end(), membership.identity.begin(), membership.identity.end());
    PutText(bytes, membership.local_member);
    PutText(bytes, membership.endpoint);
    bytes.push_back(membership.joined ? kJoinedOrigin : kFounderOrigin);
    WriteLe64(bytes, state.term);
    bytes.insert(bytes.end(), state.voted_for.begin(), state.voted_for.end());
    if (sections.size() > kMaxMembershipBytes) Bad("membership is too large");
    WriteLe16(bytes, static_cast<std::uint16_t>(sections.size()));
    bytes.insert(bytes.end(), sections.begin(), sections.end());
    if (bytes.size() > kMaxMembershipBytes) Bad("membership is too large");
    return bytes;
}

ReplicationMembership DecodeReplicationMembership(std::span<const std::uint8_t> bytes, ReplicationTermVote* state) {
    if (bytes.size() > kMaxMembershipBytes) Bad("membership is too large");
    MembershipReader reader(bytes);
    if (reader.Byte() != kMembershipVersion)
        Bad("unknown membership version; create the group again if a development build wrote this directory");
    ReplicationMembership membership;
    reader.Copy(membership.group);
    reader.Copy(membership.genesis);
    reader.Copy(membership.identity);
    membership.local_member = reader.Text();
    membership.endpoint = reader.Text();
    const auto origin = reader.Byte();
    if (origin != kFounderOrigin && origin != kJoinedOrigin) Bad("unknown membership origin");
    membership.joined = origin == kJoinedOrigin;
    ReplicationTermVote decoded{.term = reader.Number(8U), .participating = true, .synchronous = true};
    reader.Copy(decoded.voted_for);
    MembershipReader sections(reader.Take(static_cast<std::size_t>(reader.Number(2U))));
    if (!reader.End()) Bad("trailing membership bytes");
    std::uint64_t previous = 0U;
    while (!sections.End()) {
        const auto type = sections.Number(2U);
        const auto flags = sections.Number(2U);
        const auto content = sections.Take(static_cast<std::size_t>(sections.Number(4U)));
        if (type <= previous || flags > kRequiredSection) Bad("invalid membership section");
        previous = type;
        if (type == kAdmissionSection) {
            MembershipReader admission(content);
            membership.admitted = admission.Number(8U);
            membership.admitted_by = admission.Text();
            if (!admission.End()) Bad("trailing membership bytes");
            continue;
        }
        if (type != kBootstrapSection) {
            if (flags == kRequiredSection) Bad("unknown required membership section");
            WriteLe16(membership.unknown, static_cast<std::uint16_t>(type));
            WriteLe16(membership.unknown, static_cast<std::uint16_t>(flags));
            WriteLe32(membership.unknown, static_cast<std::uint32_t>(content.size()));
            membership.unknown.insert(membership.unknown.end(), content.begin(), content.end());
            continue;
        }
        MembershipReader roster(content);
        const auto mode = roster.Byte();
        if ((mode & ~(kParticipating | kSynchronous)) != 0) Bad("unknown membership mode");
        decoded.participating = (mode & kParticipating) != 0U;
        decoded.synchronous = (mode & kSynchronous) != 0U;
        const auto count = roster.Byte();
        if (count == 0U || count > kMaxGroupMembers) Bad("expected 1 to 64 voters");
        membership.founders.reserve(count);
        for (std::size_t i = 0; i < count; ++i) membership.founders.push_back(roster.Record());
        if (!roster.End()) Bad("trailing membership bytes");
    }
    CheckMembership(membership);
    CheckTermVote(decoded);
    if (state) *state = decoded;
    return membership;
}

ReplicationMembership ReadReplicationBootstrap(const std::filesystem::path& path, std::string member) {
    const auto bytes = ReadOptionalRegularFile(path, kMaxBootstrapBytes, "replication bootstrap");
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
        MemberRecord founder;
        if (!(voter_line >> key >> founder.name >> founder.endpoint) || (key != "voter" && key != "learner") ||
                voter_line >> extra)
            Bad("expected voter MEMBER ENDPOINT line");
        founder.identity = BootstrapIdentity(membership.group, founder.name);
        founder.voter = key == "voter";
        founder.admitted = 1U;
        membership.founders.push_back(std::move(founder));
        if (membership.founders.size() > kMaxGroupMembers) Bad("too many voters");
    }
    std::ranges::sort(membership.founders, {}, &MemberRecord::name);
    const auto local = std::ranges::find(membership.founders, membership.local_member, &MemberRecord::name);
    if (local == membership.founders.end()) Bad("local member is missing from the voter roster");
    membership.identity = local->identity;
    membership.endpoint = local->endpoint;
    CheckMembership(membership);
    return membership;
}

MemberIdentity BootstrapIdentity(const StoreId& group, std::string_view name) {
    crypto::Sha256 hash;
    hash.Update("chunkdb bootstrap member v1");
    hash.Update(group);
    hash.Update(name);
    const auto digest = hash.Finish();
    MemberIdentity identity{};
    std::ranges::copy(std::span(digest).first(identity.size()), identity.begin());
    return identity;
}

GroupMembers FoundingMembers(const ReplicationMembership& membership) {
    GroupMembers result;
    if (membership.joined) return result;
    result.index = 1U;
    if (membership.founders.empty()) {
        MemberRecord founder;
        founder.identity = membership.identity;
        founder.voter = true;
        founder.admitted = 1U;
        founder.name = membership.local_member;
        founder.endpoint = membership.endpoint;
        result.members.push_back(std::move(founder));
        return result;
    }
    result.members = membership.founders;
    std::ranges::sort(result.members, {}, &MemberRecord::identity);
    return result;
}

crypto::Sha256Digest ReplicationMemberDigest(const ReplicationMembership& membership) {
    crypto::Sha256 hash;
    hash.Update("chunkdb replication member v1");
    hash.Update(membership.group);
    hash.Update(membership.genesis);
    hash.Update(membership.identity);
    return hash.Finish();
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
    std::optional<ProcessLock> serving;
    if (convert_shared_logs || !HasSettledCatalog(ReadCatalogRevision(root)))
        serving.emplace(root, ProcessLock::Mode::kServingManaged);
    if (convert_shared_logs) ReplicationGenesis::ConvertSharedLogs(root, lock);
    SettleCatalogBaseline(root);
    return ReplicationDigestHex(ReplicationGenesis::Digest(root, *manifest, false));
}

void ValidateReplicationSeed(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationMembership& requested) {
    CheckReplicationSeed(root, manifest, requested);
    if (ReplicationGenesis::Digest(root, manifest, false) != requested.genesis)
        Bad("directory differs from the requested genesis cut");
}

std::optional<ReplicationMembership> ReadReplicationDecision(
    const std::filesystem::path& root, const DataDirManifest& directory) {
    if (std::filesystem::symlink_status(root / kReplicationInstallName).type() !=
            std::filesystem::file_type::not_found) {
        if (!directory.replication_membership) Bad("install decision requires completed membership");
        RequireSettledCut(root);
    }
    const auto decision = ReadDecisionFile(root);
    if (!decision) {
        if (!directory.replication_membership) RequireNoOrphanedReplicationArtifacts(root);
        return std::nullopt;
    }
    if (decision->kind == kJoinDecision && decision->stage != kJoinAdmitted)
        Bad("a directory with a manifest asks to join a group");
    if ((directory.features.incompat & kFeatureQuorumFailover) == 0U)
        Bad("bootstrap decision requires quorum_failover");
    if (directory.data_dir_id != decision->directory)
        Bad("bootstrap decision belongs to another directory");
    ReplicationTermVote state{.term = 0U, .voted_for = {}, .participating = true, .synchronous = true};
    auto membership = decision->kind == kJoinDecision ? ReadJoinDecision(*decision).membership.value()
        : DecodeReplicationMembership(decision->payload, &state);
    if (membership.joined != (decision->kind == kJoinDecision)) Bad("bootstrap decision has the wrong kind");
    if (directory.replication_membership && *directory.replication_membership != membership)
        Bad("bootstrap decision differs from published membership");
    const auto initial = InitialTermVote(membership);
    if (state != initial || directory.replication_term_vote.value_or(initial) != initial)
        Bad("term and vote require a retired bootstrap decision");
    return membership;
}

void RequireStandaloneMutation(const std::filesystem::path& root) {
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest) {
        RequireNoOrphanedReplicationArtifacts(root);
        if (ReadDecisionFile(root)) Bad("managed replication fences offline mutations");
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

void RequireGroupTables(const std::filesystem::path& root, bool complete) {
    const auto tables = root / "tables";
    if (std::filesystem::symlink_status(tables).type() == std::filesystem::file_type::not_found) return;
    for (const auto& entry : std::filesystem::directory_iterator(tables)) {
        const auto name = entry.path().filename().string();
        if (!IsValidTableName(name) || entry.symlink_status().type() != std::filesystem::file_type::directory) continue;
        const auto table = ReadStoreManifest(entry.path());
        if (!table) Bad("table '" + name + "' has no manifest");
        if (table->follower)
            Bad("table '" + name + "' is a follower, and a group has none; promote or drop it first");
        // The position and the archive of a slot are local, so a new leader
        // would not have them.
        const auto slots = ReadFeedSlotRecords(entry.path(), table->store_id, table->geometry.dims);
        if (slots && !slots->slots.empty()) Bad("drop the feed slots of table '" + name + "' first");
        constexpr auto needed = kFeatureCommitGroups | kFeatureTableLineage;
        if (complete && (table->features.incompat & needed) != needed)
            Bad("table '" + name + "' lacks commit_groups or table_lineage");
    }
}

void CheckGroupDirectory(const std::filesystem::path& root) {
    const ProcessLock writer(root);
    RequireGroupTables(root, false);
    ReplicationGenesis::CheckFiles(root);
    const auto tables = root / "tables";
    if (std::filesystem::symlink_status(tables).type() == std::filesystem::file_type::not_found) return;
    for (const auto& entry : std::filesystem::directory_iterator(tables)) {
        const auto name = entry.path().filename().string();
        if (!IsValidTableName(name) || entry.symlink_status().type() != std::filesystem::file_type::directory) continue;
        std::ostringstream report;
        if (VerifyTableDirectory(entry.path(), report).errors == 0U) continue;
        // The first error is enough here. The tool lists all of them.
        std::istringstream findings(report.str());
        std::string finding;
        while (std::getline(findings, finding) && !finding.starts_with("VERIFY error")) {}
        throw std::runtime_error("table '" + name + "' is damaged, so its directory cannot become a group; check it with "
            "chunkdb_verify: " + finding);
    }
}

void SealReplicationGroup(const std::filesystem::path& root, const std::string& member, const std::string& endpoint) {
    RequireNotBackupDirectory(root, AccessMode::kReadWrite);
    const ProcessLock writer(root);
    const ProcessLock serving(root, ProcessLock::Mode::kServingManaged);
    const auto read_directory = [&] {
        auto manifest = ReadDataDirManifest(root);
        if (!manifest) Bad("a group needs an initialized directory");
        RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite);
        return std::move(*manifest);
    };
    auto manifest = read_directory();
    const auto pending = ReadReplicationDecision(root, manifest);
    if (!pending && manifest.replication_membership) return;
    std::optional<ReplicationMembership> created;
    if (!pending) {
        if (const auto activation = ReadFeatureActivationJournal(root)) {
            // A standalone start finishes every other one.
            if (activation->feature != kFeatureQuorumFailover) Bad("finish the feature activation of this directory first");
            CompleteFeatureActivationJournal(root, *activation, &writer);
            manifest = read_directory();
        }
        // What can refuse the directory comes before the activation, which has no
        // way back. The tables were read before, by CheckGroupDirectory.
        RequireSettledCut(root);
        if (!manifest.commit_owner) Bad("a group requires commit_groups");
        RequireGroupTables(root, true);
        ReplicationGenesis::CheckFiles(root);
        SettleCatalogBaseline(root);
        // Until the decision nothing keeps these random values, so a start after
        // a crash draws new ones. No other directory has them.
        created.emplace();
        created->group = NewStoreId();
        created->genesis = crypto::Sha256Of(created->group);  // Takes the room of the real one.
        created->identity = NewStoreId();
        created->local_member = member;
        created->endpoint = endpoint;
        CheckReplicationSeed(root, manifest, *created);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_CREATE_BEFORE_ACTIVATION_ONCE");
        if ((manifest.features.incompat & kFeatureQuorumFailover) == 0U) {
            ActivateReplicationGroup(root, manifest, writer);
            manifest = read_directory();
        }
        // A standalone server does not open a table in the middle of this. So it
        // comes after the activation, from where only the next call goes on.
        ReplicationGenesis::ConvertSharedLogs(root, writer);
        created->genesis = ReplicationGenesis::Digest(root, manifest, false);
    }
    (void)AdmitReplicationMembership(root, manifest, created, pending);
    const auto& membership = manifest.replication_membership.value();
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "replication group created",
        {{"group_id", StoreIdHex(membership.group)}, {"member", membership.local_member},
            {"endpoint", membership.endpoint}, {"genesis", ReplicationDigestHex(membership.genesis)}});
}

std::optional<ReplicationJoinDecision> ReadReplicationJoin(const std::filesystem::path& root) {
    const auto decision = ReadDecisionFile(root);
    if (!decision || decision->kind != kJoinDecision) return std::nullopt;
    return ReadJoinDecision(*decision);
}

std::optional<std::string> FindJoinObstacle(const std::filesystem::path& root) {
    if (!std::filesystem::exists(root)) return std::nullopt;
    const std::string decision(kReplicationGenesisFileName);
    for (const auto& entry : std::filesystem::directory_iterator(root)) {
        const auto name = entry.path().filename().string();
        if (name == decision) continue;
        // The last two are of a single table, whose creation did not finish. The
        // owner of the new directory would refuse them later.
        if (IsDataDirEntryName(name) || name.starts_with("table.manifest.tmp.") ||
            name.starts_with("chunkdb.index.tmp.")) return name;
    }
    return std::nullopt;
}

void RemoveUnpublishedDecision(const std::filesystem::path& root) {
    (void)CleanupAtomicTmpArtifacts(root / kReplicationGenesisFileName, /*exclusively_owned=*/true);
}

void DecideReplicationJoin(const std::filesystem::path& root, const ReplicationJoinDecision& decision) {
    if (const auto entry = FindJoinObstacle(root))
        Bad("a server joins with an empty directory, and this one has " + *entry);
    const auto earlier = ReadDecisionFile(root);
    if (earlier) {
        if (earlier->kind != kJoinDecision) Bad("this directory has another decision");
        // From the admission on the directory belongs to its group.
        const auto held = ReadJoinDecision(*earlier);
        if (held.membership || held.self != decision.self) Bad("this directory joins as another member");
    } else if (decision.membership) {
        Bad("an admission needs a request");
    }
    const auto file = MakeJoinDecision(decision);
    (void)ReadJoinDecision(file);  // checks what the next start has to read
    const auto path = root / kReplicationGenesisFileName;
    const bool admitted = decision.membership.has_value();
    AtomicWrite(path, EncodeDecisionFile(file), true, true, nullptr, nullptr, false, [&] {
            CrashAtFailpoint(admitted ? "CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_BEFORE_ADMISSION_ONCE"
                : "CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_BEFORE_REQUEST_ONCE");
        }, admitted ? "CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_ADMISSION_AFTER_RENAME_ONCE"
            : "CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_REQUEST_AFTER_RENAME_ONCE");
}

void FinishReplicationJoin(const std::filesystem::path& root) {
    RequireNotBackupDirectory(root, AccessMode::kReadWrite);
    const ProcessLock writer(root);
    const ProcessLock serving(root, ProcessLock::Mode::kServingManaged);
    auto manifest = ReadDataDirManifest(root);
    const auto join = ReadReplicationJoin(root);
    if (!join && manifest && manifest->replication_membership) return;
    if (!join || !join->membership) Bad("no group has admitted this directory");
    // A crash can have come before the directory of the first write was synced.
    SyncFilePath(root / kReplicationGenesisFileName);
    SyncDirectoryPath(root);
    (void)CleanupAtomicTmpArtifacts(root / kReplicationGenesisFileName, /*exclusively_owned=*/true);
    const auto owner = CommitOwnerBootstrap::ReadPending(root);
    if (!manifest || owner) {
        // Without a decision about the owner nothing vouches for these.
        if (!owner) (void)CleanupAtomicTmpArtifacts(DataDirManifestPath(root), /*exclusively_owned=*/true);
        manifest = CommitOwnerBootstrap::InitializeDirectory(root, writer, &join->manifest);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_AFTER_DIRECTORY_ONCE");
    }
    RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite);
    const auto catalog = root / kCatalogRevisionFileName;
    (void)CleanupAtomicTmpArtifacts(catalog, /*exclusively_owned=*/true);
    const auto placed = ReadOptionalRegularFile(catalog, kCatalogRevisionFileSize, "catalog revision record");
    if (placed && *placed != join->catalog) Bad("the catalog of this directory is not the one of its group");
    if (!placed) {
        AtomicWrite(catalog, join->catalog, true, true, nullptr, nullptr, false, {},
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_CATALOG_AFTER_RENAME_ONCE");
    }
    (void)EnsureDirectoryPathExists(root / "tables", /*durable_sync=*/true);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_BEFORE_SEAL_ONCE");
    // The same steps as for a founder.
    (void)AdmitReplicationMembership(root, *manifest, std::nullopt, ReadReplicationDecision(root, *manifest));
    const auto& membership = manifest->replication_membership.value();
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "joined the replication group",
        {{"group_id", StoreIdHex(membership.group)}, {"member", membership.local_member},
            {"endpoint", membership.endpoint}, {"admitted_index", std::to_string(membership.admitted)}});
}

void PersistReplicationTermVote(const std::filesystem::path& root, DataDirManifest& expected,
    ReplicationTermVote next) {
    RequireSettledCut(root);
    auto live = ReadDataDirManifest(root);
    if (!live || live->data_dir_id != expected.data_dir_id || !live->replication_membership ||
            live->replication_membership != expected.replication_membership ||
            ReadReplicationDecision(root, *live))
        Bad("term and vote require the admitted membership and retired bootstrap decision");
    if (live->replication_term_vote != expected.replication_term_vote)
        Bad("replication term and vote changed since admission; restart required");
    const auto& current = live->replication_term_vote.value();
    if (current.participating && !next.participating) Bad("cannot disable election participation");
    next.synchronous = next.synchronous || current.synchronous;
    if (next.term < current.term) Bad("replication term cannot regress");
    if (next.term == current.term && current.voted_for != MemberIdentity{} && next.voted_for != current.voted_for)
        Bad("replication vote already recorded for this term");
    if (next == current) {
        // Another field can have changed since admission.
        expected = std::move(*live);
        return;
    }
    live->replication_term_vote = next;
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(*live), true, true, nullptr, nullptr, false, [] {
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_BEFORE_RENAME_ONCE");
        }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_AFTER_RENAME_ONCE", true, {},
        "CHUNKDB_FAILPOINT_REPLICATION_TERM_SYNC_FAIL_ONCE");
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_AFTER_SYNC_ONCE");
    expected = std::move(*live);
}

AdmittedReplicationMembership AdmitReplicationMembership(
    const std::filesystem::path& root, DataDirManifest& manifest,
    const std::optional<ReplicationMembership>& requested, const std::optional<ReplicationMembership>& pending) {
    RequireSettledCut(root);
    const bool active = (manifest.features.incompat & kFeatureQuorumFailover) != 0U;
    if (!active) Bad("bootstrap requires completed feature activation");
    const auto& published = manifest.replication_membership;
    if (requested && ((published && published != requested) || (pending && pending != requested)))
        Bad("startup membership differs from the recorded bootstrap");
    auto log = ReplicationDirectoryLog::Read(root, manifest, pending);
    if (!log && std::filesystem::symlink_status(root / kReplicationApplyName).type() != std::filesystem::file_type::not_found)
        Bad("apply decision requires a committed directory log");
    const auto selected = published ? published : pending ? pending : requested;
    if (!selected) return {};

    // Both exclusive locks are held. Reclaim interrupted log and manifest
    // replacements before publication needs space for a new temporary, even
    // when their process ID belongs to another live process now.
    CleanupAtomicTmpArtifacts(root / kReplicationDirectoryLogName, /*exclusively_owned=*/true);
    CleanupAtomicTmpArtifacts(DataDirManifestPath(root), /*exclusively_owned=*/true);
    const bool publish = !published;
    if (publish) {
        // Confirm the feature manifest and journal retirement before sealing,
        // including a restart that observed the journal removal after a crash.
        SyncFilePath(DataDirManifestPath(root));
        SyncDirectoryPath(root);
        if (!pending) CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_GENESIS_ONCE");
    }
    // The genesis is the cut of the founders. A joined directory starts without
    // tables and users, and a copy of the leader's directory follows.
    const bool founder = !selected->joined;
    if (log && pending && founder && ReplicationGenesis::Digest(root, manifest, publish) != selected->genesis)
        Bad("directory differs from the sealed genesis cut");
    const auto digest = log ? log->inventory_digest()
        : ReplicationGenesis::Seal(root, manifest, publish,
            founder ? selected->genesis : ReplicationGenesis::Digest(root, manifest, false), [&] {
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
    if (publish) {
        auto replacement = manifest;
        replacement.replication_membership = selected;
        replacement.replication_term_vote = InitialTermVote(*selected);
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
    const auto& state = manifest.replication_term_vote.value();
    const bool receives = state.participating;
    PruneManagedTables(root, *log, std::nullopt, receives);
    if (!receives) DiscardUnfinishedReplicationTree(root);
    // Without elections nothing records the term of a received entry. Adopt it
    // as the floor, and preserve a vote in the same or a higher term across
    // restart.
    const auto log_term = log->last().term;
    if (state.participating && state.term < log_term) Bad("election term is behind the durable log");
    if (state.term < log_term) {
        PersistReplicationTermVote(root, manifest, {.term = log_term});
    } else {
        SyncFilePath(DataDirManifestPath(root));
        SyncDirectoryPath(root);
    }
    return {.inventory = std::move(inventory), .committed = log->applied_position()};
}

ReplicationGroup::ReplicationGroup(std::optional<ReplicationMembership> value,
    std::optional<DirectoryLogPosition> cut, std::optional<std::uint64_t> current_term)
    : membership(std::move(value)), committed(cut), term(current_term) {}

ReplicationGroup::Admission ReplicationGroup::AdmitPeer(std::string_view group, std::string_view identity,
    std::string_view genesis, std::span<const std::uint8_t> member, std::shared_ptr<const MemberRecord>& ticket) const {
    if (!membership || group != StoreIdHex(membership->group) || genesis != ReplicationDigestHex(membership->genesis))
        return Admission::kMismatch;
    MemberRecord sender;
    try {
        sender = DecodeMemberRecord(member);
    } catch (const std::runtime_error&) {
        return Admission::kMismatch;
    }
    // Only a request to join has no admitted index.
    if (sender.identity == membership->identity || identity != StoreIdHex(sender.identity) || sender.admitted == 0U)
        return Admission::kMismatch;
    if (election) {
        switch (election->Introduce(sender)) {
            case ReplicationElection::Introduction::kMember: break;
            case ReplicationElection::Introduction::kMismatch: return Admission::kMismatch;
            case ReplicationElection::Introduction::kRemoved: return Admission::kRemoved;
            case ReplicationElection::Introduction::kFull: return Admission::kFull;
        }
    } else {
        const auto founding = FoundingMembers(*membership);
        const auto* const known = founding.Find(sender.identity);
        if (known == nullptr || known->name != sender.name || known->endpoint != sender.endpoint)
            return Admission::kMismatch;
    }
    auto prepared = std::make_shared<const MemberRecord>(std::move(sender));
    std::lock_guard lock(mutex_);
    auto& current = live_[prepared->identity];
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
    // Only the serving leader supplies its last committed record.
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
            cut->bytes = EncodeReplicationSnapshot(root, *membership, elected.value(), inventory->tables());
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
    if ((!inventory && !writes) || !election)
        return Protocol::Error("INVALID_ARGUMENT", "table fetch is fenced", {{"reason", "replication_fenced"}});
    const auto committed = election->Status().committed;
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

ReplicationStatement PeerHelloStatement(const ReplicationMembership& membership, const MemberRecord& self) {
    ReplicationStatement hello;
    hello.line = "REPLICATION HELLO '" + StoreIdHex(membership.group) + "' '" + StoreIdHex(self.identity) + "' '" +
        ReplicationDigestHex(membership.genesis) + "' $1";
    hello.parameter = EncodeMemberRecord(self);
    return hello;
}

ReplicationStatement ReplicationRpcStatement(const std::string& instance, const ElectionRequest& request) {
    ReplicationStatement statement;
    auto& line = statement.line;
    line = request.vote ? "REPLICATION VOTE '" : "REPLICATION APPEND '";
    line += instance + "' " + std::to_string(request.term) + " " + std::to_string(request.previous.term) +
        " " + std::to_string(request.previous.index) + " '" + ReplicationDigestHex(request.prefix) + "'";
    if (!request.vote) line += " " + std::to_string(request.commit);
    if (request.snapshot) {
        line += " SNAPSHOT";
        // Only a member without synchronous writes installs the record itself
        // and has to know the digest before it.
        if (request.snapshot->preceding != request.prefix)
            line += " '" + ReplicationDigestHex(request.snapshot->preceding) + "'";
        line += " $1";
        statement.parameter = request.snapshot->payload;
    } else if (!request.entries.empty()) {
        line += " ENTRIES $1";
        statement.parameter = ReplicationLogSegments::EncodeBatch(request.previous.index, request.commit, request.entries);
    }
    return statement;
}

std::optional<std::string> RefuseRemovedPeer(ReplicationElection& election, const MemberRecord& sender) {
    if (election.Introduce(sender) != ReplicationElection::Introduction::kRemoved) return std::nullopt;
    return Protocol::Error("AUTH_FAILED", "this member was removed from the group", {{"reason", "member_removed"}});
}

std::string HandleReplicationRpc(ReplicationElection& election, const MemberRecord& sender, const cql::ReplicationRpc& rpc,
    std::span<const std::optional<std::string>> parameters) {
    // Before its term is read, or a member that is gone could still force an
    // election. Entries can also change the list since the greeting.
    if (auto refused = RefuseRemovedPeer(election, sender)) return std::move(*refused);
    ElectionRequest request{rpc.vote, rpc.term, {rpc.previous_term, rpc.previous_index},
        ParseHex<32U>(rpc.prefix), rpc.commit};
    if (rpc.payload.index != 0U) {
        const auto& bytes = parameters[rpc.payload.index - 1U];
        if (!bytes) Bad("ENTRIES and SNAPSHOT must not be NULL");
        const auto raw = crypto::Bytes(*bytes);
        if (rpc.snapshot)
            request.snapshot = ElectionSnapshot{rpc.preceding.empty() ? request.prefix : ParseHex<32U>(rpc.preceding),
                {raw.begin(), raw.end()}};
        else
            request.entries = ReplicationLogSegments::DecodeBatch({raw.begin(), raw.end()}, rpc.previous_index);
    }
    const auto result = election.Receive(sender.identity, rpc.instance, request);
    std::string reply;
    Protocol::AppendMapHeader(reply, rpc.vote ? 4U : 5U);
    Protocol::AppendBulk(reply, "term");
    Protocol::AppendInteger(reply, result.term);
    Protocol::AppendBulk(reply, rpc.vote ? "granted" : "matched");
    Protocol::AppendBoolean(reply, result.accepted);
    Protocol::AppendBulk(reply, "index");
    Protocol::AppendInteger(reply, result.index);
    Protocol::AppendBulk(reply, "prefix");
    Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(result.prefix.data()), result.prefix.size()});
    if (!rpc.vote) {
        Protocol::AppendBulk(reply, "applied");
        Protocol::AppendInteger(reply, result.applied);
    }
    return reply;
}

std::string HandleReplicationPrepare(const ReplicationGroup& group, const MemberRecord& sender,
    const cql::ReplicationPrepare& prepare, std::span<const std::optional<std::string>> parameters) {
    if (auto refused = RefuseRemovedPeer(*group.election, sender)) return std::move(*refused);
    if (group.writes->Failed())
        return Protocol::Error("INVALID_ARGUMENT", "this member failed and needs a restart",
            {{"reason", "replication_fenced"}});
    // The offer can overtake the first heartbeat of a term, or arrive after its end.
    if (!group.election->FollowsLeader(sender.identity, prepare.instance, prepare.term))
        return Protocol::Error("INVALID_ARGUMENT", "this member does not follow the sender in that term",
            {{"reason", "stale_term"}});
    const auto& bytes = parameters[prepare.change.index - 1U];
    if (!bytes) Bad("the change of REPLICATION PREPARE must not be NULL");
    const auto raw = crypto::Bytes(*bytes);
    IndexOffer offer;
    offer.term = prepare.term;
    offer.payload.assign(raw.begin(), raw.end());
    std::string reply;
    AppendIndexReport(reply, group.writes->AnswerIndexOffer(offer));
    return reply;
}

namespace {

// A reply map whose fields depend on the state.
class ReplyMap {
  public:
    void Text(std::string_view key, std::string_view value) {
        Key(key);
        Protocol::AppendBulk(body_, value);
    }
    void Flag(std::string_view key, bool value) {
        Key(key);
        Protocol::AppendBoolean(body_, value);
    }
    void Number(std::string_view key, std::uint64_t value) {
        Key(key);
        Protocol::AppendInteger(body_, value);
    }
    void Array(std::string_view key, const std::vector<ReplyMap>& items) {
        Key(key);
        Protocol::AppendArrayHeader(body_, items.size());
        for (const auto& item : items) item.AppendTo(body_);
    }
    void AppendTo(std::string& reply) const {
        Protocol::AppendMapHeader(reply, fields_);
        reply += body_;
    }

  private:
    void Key(std::string_view key) {
        ++fields_;
        Protocol::AppendBulk(body_, key);
    }
    std::size_t fields_ = 0U;
    std::string body_{};
};

// The members of one kind in member-ID order, which clients see.
template <class Selects>
std::vector<ReplyMap> MemberMaps(const GroupMembers& group, const Selects& selects) {
    std::vector<const MemberRecord*> selected;
    for (const auto& member : group.members)
        if (selects(member)) selected.push_back(&member);
    std::ranges::sort(selected, [](const auto* first, const auto* second) {
        return std::tie(first->name, first->identity) < std::tie(second->name, second->identity);
    });
    std::vector<ReplyMap> maps;
    for (const auto* member : selected) {
        auto& map = maps.emplace_back();
        map.Text("member_id", member->name);
        map.Text("identity", StoreIdHex(member->identity));
        map.Text("endpoint", member->endpoint);
        if (member->replaces != MemberIdentity{}) map.Text("replaces", StoreIdHex(member->replaces));
    }
    return maps;
}

}  // namespace

std::uint64_t AppendReplicationGroup(std::string& reply, const ReplicationGroup* group, ReplicationGroupReply kind) {
    ReplyMap map;
    if (!group) {
        map.Text("state", "standalone");
        map.AppendTo(reply);
        return 0U;
    }
    const auto& membership = group->membership;
    const bool show = kind == ReplicationGroupReply::kShow;
    const auto status = group->election ? std::optional{group->election->Status()} : std::nullopt;
    const auto term = status ? status->state.term : group->term.value_or(0U);
    const auto members = status ? *status->members : membership ? FoundingMembers(*membership) : GroupMembers{};
    map.Text("state", membership ? "bootstrapped" : "bootstrap_required");
    map.Flag("writes_fenced", !status || !status->serving);
    map.Flag("elections_fenced", !status || !status->enabled);
    if (membership) {
        map.Text("group_id", StoreIdHex(membership->group));
        map.Text("member_id", membership->local_member);
        map.Text("identity", StoreIdHex(membership->identity));
        map.Text("genesis", ReplicationDigestHex(membership->genesis));
        map.Number("configuration_index", members.index);
    }
    if (kind == ReplicationGroupReply::kPeerHello) {
        map.Number("entry_version", kReplicationEntryVersion);
        map.Number("known_features", kKnownFeatures.incompat);
    }
    if (status || (show && group->term)) map.Number("term", term);
    if (status) {
        map.Text("role", status->role);
        map.Text("leader_id", status->leader);
        map.Text("leader_endpoint", status->leader_endpoint);
        map.Text("mode", status->synchronous ? "synchronous" : "membership");
        if (kind == ReplicationGroupReply::kPeerHello) {
            map.Flag("sync_writes", status->synchronous);
            map.Text("instance_id", group->election->instance);
        }
        if (show) {
            map.Text("voted_for", status->voted_for);
            map.Number("last_term", status->last.term);
            map.Number("last_index", status->last.index);
            map.Number("applied_index", group->writes ? group->writes->Applied() : status->committed.index);
        }
        if (show && status->synchronous) {
            map.Number("durable_index", status->durable);
            map.Number("applied_durable_index", status->applied_durable);
            std::vector<ReplyMap> progress;
            for (const auto& peer : status->peers) {
                auto& entry = progress.emplace_back();
                entry.Text("member_id", peer.member);
                entry.Text("identity", StoreIdHex(peer.identity));
                entry.Flag("connected", peer.connected);
                entry.Number("matched_index", peer.matched);
                entry.Number("applied_index", peer.applied);
                entry.Flag("needs_snapshot", peer.needs_snapshot);
            }
            map.Array("progress", progress);
            if (status->failures_tolerated) map.Number("failures_tolerated", *status->failures_tolerated);
            if (status->role == "leader") {
                std::vector<ReplyMap> joining;
                for (const auto& member : status->joining) {
                    auto& entry = joining.emplace_back();
                    entry.Text("member_id", member.name);
                    entry.Text("identity", StoreIdHex(member.identity));
                    entry.Text("endpoint", member.endpoint);
                }
                map.Array("joining", joining);
            }
        }
    }
    if (show && (group->committed || status)) {
        const auto committed = status ? status->committed : group->committed.value();
        map.Number("commit_term", committed.term);
        map.Number("commit_index", committed.index);
    }
    if (show) {
        const auto learns = [](const MemberRecord& member) { return !member.voter && !member.incoming; };
        map.Array("voters", MemberMaps(members, [](const MemberRecord& member) { return member.voter; }));
        if (status || std::ranges::any_of(members.members, learns)) {
            map.Array("incoming_voters", MemberMaps(members, [](const MemberRecord& member) { return member.incoming; }));
            map.Array("learners", MemberMaps(members, learns));
        }
    }
    map.AppendTo(reply);
    return term;
}

void AppendReplicationProbe(std::string& reply, const ReplicationGroup& group, std::uint32_t features) {
    const auto& membership = group.membership.value();
    const auto status = group.election ? std::optional{group.election->Status()} : std::nullopt;
    ReplyMap map;
    map.Text("state", "member");
    map.Text("member_id", membership.local_member);
    map.Text("endpoint", membership.endpoint);
    map.Text("group_id", StoreIdHex(membership.group));
    map.Text("genesis", ReplicationDigestHex(membership.genesis));
    map.Text("leader_id", status ? status->leader : std::string{});
    map.Text("leader_endpoint", status ? status->leader_endpoint : std::string{});
    map.Number("features", features);
    map.AppendTo(reply);
}

std::string HandleReplicationJoin(const ReplicationGroup& group, const std::filesystem::path& root,
    const cql::ReplicationJoin& join, std::span<const std::optional<std::string>> parameters) {
    const auto refuse = [](std::string_view reason, std::string_view detail) {
        return Protocol::Error("INVALID_ARGUMENT", detail, {{"reason", reason}});
    };
    if (!group.membership || !group.election)
        return refuse("replication_fenced", "only a member with elections admits another one");
    const auto& membership = *group.membership;
    if (!join.group.empty() && join.group != StoreIdHex(membership.group))
        return refuse("group_mismatch", "this server belongs to another replication group");
    const auto& bytes = parameters[join.member.index - 1U];
    MemberRecord request;
    bool valid = bytes.has_value();
    if (valid) {
        try {
            request = DecodeMemberRecord(crypto::Bytes(*bytes));
        } catch (const std::runtime_error&) {
            valid = false;
        }
    }
    // It asks for a place. What else a record can state is up to the group.
    if (!valid || request.admitted != 0U || request.voter || request.incoming || request.wants_vote)
        return Protocol::Error("AUTH_FAILED", "the member record is no request to join", {{"reason", "peer_mismatch"}});
    const auto directory = ReadDataDirManifest(root);
    if (!directory) throw std::runtime_error("the directory manifest of a member disappeared");
    using State = ElectionJoin::State;
    const auto answer = group.election->Join(request, !join.learner, {join.entry_version, join.known_features},
        {kReplicationEntryVersion, directory->features.incompat});
    ReplyMap map;
    switch (answer.state) {
        case State::kRefused:
            return refuse(answer.refusal, "the group does not admit this member");
        case State::kNoLeader:
            map.Text("state", "no_leader");
            break;
        case State::kRedirect:
            map.Text("state", "redirect");
            map.Text("leader_id", answer.leader);
            map.Text("leader_endpoint", answer.leader_endpoint);
            break;
        case State::kPending:
            map.Text("state", "pending");
            break;
        case State::kWaiting:
            map.Text("state", "waiting");
            break;
        case State::kAdmitted: {
            // The first copy brings the users and the tables. The rest of a
            // directory is the same on every member.
            const auto catalog = ReadCatalogRevision(root);
            if (!catalog) throw std::runtime_error("the catalog record of a member disappeared");
            const auto manifest = SerializeDataDirManifest(StandaloneManifest(*directory));
            const auto record = EncodeCatalogRevision(*catalog);
            map.Text("state", "admitted");
            map.Text("group_id", StoreIdHex(membership.group));
            map.Text("genesis", ReplicationDigestHex(membership.genesis));
            map.Number("admitted_index", answer.admitted);
            map.Text("manifest", {reinterpret_cast<const char*>(manifest.data()), manifest.size()});
            map.Text("catalog", {reinterpret_cast<const char*>(record.data()), record.size()});
            break;
        }
    }
    std::string reply;
    map.AppendTo(reply);
    return reply;
}

}  // namespace chunkdb
