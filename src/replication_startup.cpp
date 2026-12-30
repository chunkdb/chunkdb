#include "replication_startup.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <tuple>

#include "backup.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "commit_owner_bootstrap.hpp"
#include "crypto.hpp"
#include "decimal.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "replication_members.hpp"
#include "replication_push.hpp"
#include "replication_write_entry.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "user_registry.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {

using State = ReplicationProbeAnswer::State;
using Choice = ReplicationStartupChoice;

[[noreturn]] void Refuse(const std::string& detail) { throw std::invalid_argument(detail); }

bool HasTables(const std::filesystem::path& root) {
    const auto tables = root / "tables";
    if (std::filesystem::status(tables).type() != std::filesystem::file_type::directory) return false;
    for (const auto& entry : std::filesystem::directory_iterator(tables))
        if (IsTableDirectoryName(entry.path().filename().string()) &&
            entry.symlink_status().type() == std::filesystem::file_type::directory) return true;
    return false;
}

// An earlier creation got as far as quorum_failover, so a standalone catalog
// does not open the directory any more and has nothing left to do in it.
bool Activated(const std::filesystem::path& root) {
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest) return false;
    if ((manifest->features.incompat & kFeatureQuorumFailover) != 0U) return true;
    const auto activation = ReadFeatureActivationJournal(root);
    return activation && activation->feature == kFeatureQuorumFailover;
}

const std::string& Text(const ChunkReplyMap& reply, std::string_view name, char type = '$') {
    const auto field = reply.find(name);
    if (field == reply.end() || field->second.type != type)
        throw std::runtime_error("invalid probe reply field " + std::string(name));
    return field->second.text;
}

bool Flag(const ChunkReplyMap& reply, std::string_view name) { return Text(reply, name, '#') == "t"; }

std::string Named(const ReplicationProbeAnswer& answer) { return "'" + answer.member + "' at " + answer.endpoint; }

void AppendText(std::string& reply, std::string_view key, std::string_view value) {
    Protocol::AppendBulk(reply, key);
    Protocol::AppendBulk(reply, value);
}

void AppendFlag(std::string& reply, std::string_view key, bool value) {
    Protocol::AppendBulk(reply, key);
    Protocol::AppendBoolean(reply, value);
}

}  // namespace

ReplicationDirectoryState InspectReplicationDirectory(const std::filesystem::path& root) {
    ReplicationDirectoryState state;
    state.join = ReadReplicationJoin(root);
    if (state.join && state.join->membership) {
        state.membership = state.join->membership;
        state.unfinished = true;
        return state;
    }
    state.used = FindJoinObstacle(root).has_value();
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest) {
        RequireNotBackupDirectory(root, AccessMode::kReadWrite);
        // A request to join comes before the manifest.
        if (!state.join && std::filesystem::is_directory(root) && !CommitOwnerBootstrap::ReadPending(root))
            RequireNoUnconvertedDataDir(root);
        return state;
    }
    const auto decision = ReadReplicationDecision(root, *manifest);
    state.membership = manifest->replication_membership ? manifest->replication_membership : decision;
    state.unfinished = decision.has_value();
    state.tables = HasTables(root);
    state.users = std::filesystem::exists(root / kUsersFileName);
    return state;
}

void CheckReplicationStartup(const ReplicationStartupRequest& request, const ReplicationDirectoryState& directory) {
    if (directory.join && !directory.membership && request.peers.empty())
        Refuse("this directory asked to join a replication group; start it with --replication-peers and the other flags "
            "of its first start");
    if (!request.given()) return;
    if (directory.membership) {
        const auto& own = *directory.membership;
        if (!request.member.empty() && request.member != own.local_member)
            Refuse("this directory belongs to the member '" + own.local_member + "' and not to '" + request.member + "'");
        if (!request.endpoint.empty() && EndpointKey(request.endpoint) != EndpointKey(own.endpoint))
            Refuse("the endpoint of a member cannot change, because the group knows '" + own.local_member + "' at " +
                own.endpoint + "; start it with --replication-endpoint " + own.endpoint);
        if (request.group && *request.group != own.group)
            Refuse("this directory belongs to the replication group " + StoreIdHex(own.group) + " and not to " +
                StoreIdHex(*request.group));
        return;
    }
    if (request.member.empty() || request.endpoint.empty())
        Refuse("a server that creates or looks for a replication group needs --replication-member and "
            "--replication-endpoint");
    MemberRecord own;
    own.identity.fill(1U);  // Any one will do for the check.
    own.name = request.member;
    own.endpoint = request.endpoint;
    (void)EncodeMemberRecord(own);
    if (request.peers.size() > kMaxGroupMembers) Refuse("--replication-peers takes at most 64 endpoints");
    const bool alone = OtherReplicationPeers(request).empty();
    if (alone && !request.create)
        Refuse("--replication-member needs --replication-create, or another server in --replication-peers");
    if (alone && request.group)
        Refuse("--replication-group names a group that exists, and only --replication-peers can find it");
    if (directory.tables && !request.create)
        Refuse("this directory has tables, and a server joins a replication group with an empty directory; "
            "--replication-create makes a new group of it");
    if (directory.used && !request.create)
        Refuse("this directory belongs to a server of its own, and a server joins a replication group with an empty "
            "directory; --replication-create makes a new group of it");
    if (directory.join && (directory.join->self.name != request.member ||
            EndpointKey(directory.join->self.endpoint) != EndpointKey(request.endpoint)))
        Refuse("this directory asked to join a replication group as '" + directory.join->self.name + "' at " +
            directory.join->self.endpoint + "; use the same flags, or an empty directory");
}

std::vector<std::string> OtherReplicationPeers(const ReplicationStartupRequest& request) {
    std::set<std::string> seen{EndpointKey(request.endpoint)};
    std::vector<std::string> others;
    for (const auto& peer : request.peers)
        if (seen.insert(EndpointKey(peer)).second) others.push_back(peer);
    return others;
}

std::string ReplicationPeerListDigest(const ReplicationStartupRequest& request) {
    std::set<std::string> keys{EndpointKey(request.endpoint)};
    for (const auto& peer : request.peers) keys.insert(EndpointKey(peer));
    crypto::Sha256 hash;
    hash.Update("chunkdb replication peer list v1");
    for (const auto& key : keys) hash.Update(std::to_string(key.size()) + ":" + key);
    return ReplicationDigestHex(hash.Finish());
}

ReplicationProbeAnswer ReadProbeReply(std::string endpoint, const ChunkReplyMap& reply) {
    ReplicationProbeAnswer answer;
    answer.endpoint = std::move(endpoint);
    const auto& state = Text(reply, "state");
    if (state != "waiting" && state != "creating" && state != "member")
        throw std::runtime_error("unknown probe state " + state);
    answer.state = state == "member" ? State::kMember : state == "creating" ? State::kCreating : State::kWaiting;
    answer.member = Text(reply, "member_id");
    answer.own_endpoint = Text(reply, "endpoint");
    if (!IsValidTableName(answer.member)) throw std::runtime_error("invalid member ID in a probe reply");
    (void)EndpointKey(answer.own_endpoint);
    if (answer.state != State::kMember) {
        answer.create = Flag(reply, "create");
        answer.tables = Flag(reply, "tables");
        answer.peers = Text(reply, "peers");
        answer.known_group = Text(reply, "known_group");
        if (!answer.known_group.empty() && !ParseEpochHex(answer.known_group))
            throw std::runtime_error("invalid probe reply field known_group");
        return answer;
    }
    answer.group = Text(reply, "group_id");
    if (!ParseEpochHex(answer.group)) throw std::runtime_error("invalid probe reply field group_id");
    answer.genesis = Text(reply, "genesis");
    answer.leader_endpoint = Text(reply, "leader_endpoint");
    const auto features = reply.find("features");
    if (features == reply.end() || (features->second.type != ':' && features->second.type != '('))
        throw std::runtime_error("invalid probe reply field features");
    const auto bits = ParseDecimal<std::uint64_t>(features->second.text);
    if (!bits) throw std::runtime_error("invalid probe reply field features");
    answer.features = *bits;
    return answer;
}

ReplicationStartupChoice ChooseReplicationStart(const ReplicationStartupRequest& request, bool tables,
    std::span<const ReplicationProbeAnswer> answers) {
    const auto wait = [](std::string_view reason, std::string about, std::string detail) {
        Choice choice;
        choice.reason = reason;
        choice.about = std::move(about);
        choice.detail = std::move(detail);
        return choice;
    };
    // A group that exists comes first, also when other peers do not answer. So a
    // server that lost its disk never makes a second one beside it.
    const ReplicationProbeAnswer* found = nullptr;
    const ReplicationProbeAnswer* other = nullptr;
    std::string silent;
    std::string absent;
    for (const auto& answer : answers) {
        if (!answer.failure.empty()) {
            silent += (silent.empty() ? "" : "; ") + answer.endpoint + ": " + answer.failure;
            absent += (absent.empty() ? "" : " ") + answer.endpoint;
            continue;
        }
        if (answer.state != State::kMember) continue;
        const bool suits = (!request.group || answer.group == StoreIdHex(*request.group)) &&
            (found == nullptr || found->group == answer.group);
        if (!suits) other = &answer;
        else if (found == nullptr) found = &answer;
    }
    if (const auto* const member = found ? found : other; tables && member != nullptr) {
        auto choice = wait("group_found", member->endpoint, Named(*member) + " is in the replication group " + member->group +
            " already, and this directory has tables; only an empty directory can join, and a backup keeps the tables");
        choice.kind = Choice::Kind::kRefuse;
        return choice;
    }
    if (found != nullptr && other != nullptr && !request.group)
        return wait("several_groups", found->endpoint + " " + other->endpoint, Named(*found) + " is in the replication group " + found->group + " and " +
            Named(*other) + " in " + other->group + "; name one with --replication-group");
    if (found != nullptr) {
        auto choice = wait("group_found", found->endpoint, Named(*found) + " is in the replication group " + found->group);
        choice.kind = Choice::Kind::kJoin;
        choice.peer = static_cast<std::size_t>(found - answers.data());
        return choice;
    }
    if (other != nullptr)
        return wait("group_mismatch", other->endpoint, Named(*other) + " is in the replication group " + other->group + " and not in " +
            StoreIdHex(*request.group));
    if (!request.create || request.group) {
        auto detail = std::string("no listed server that answers is in a group");
        if (request.create) detail += ", and --replication-create makes none while --replication-group names one";
        if (!silent.empty()) detail += "; " + silent;
        return wait("no_group", std::move(absent), std::move(detail));
    }
    // A member can come back without its volume. The others remember its group.
    for (const auto& answer : answers)
        if (answer.failure.empty() && !answer.known_group.empty())
            return wait("group_known", answer.endpoint, Named(answer) + " has seen the replication group " +
                answer.known_group + "; bring back the member that had it, or restart the waiting servers if that group "
                "is gone for good");
    // From here on every peer has to answer. One that does not could have a group.
    if (!silent.empty()) return wait("peer_unreachable", std::move(absent), std::move(silent));
    const auto list = ReplicationPeerListDigest(request);
    std::map<std::string, std::string> names{{request.member, request.endpoint}};
    std::string populated = tables ? "'" + request.member + "'" : std::string{};
    // A server with tables comes first, then the lower name.
    auto first = std::tuple(!tables, request.member);
    for (const auto& answer : answers) {
        if (EndpointKey(answer.own_endpoint) != EndpointKey(answer.endpoint))
            return wait("peer_endpoint", answer.endpoint, "the server at " + answer.endpoint + " has the endpoint " + answer.own_endpoint +
                "; list each server as its own --replication-endpoint names it");
        if (answer.state == State::kCreating)
            return wait("other_creator", answer.member, Named(answer) + " creates the group now");
        if (answer.peers != list)
            return wait("peer_list_differs", answer.endpoint, Named(answer) + " looks for other servers; give every server the same "
                "--replication-peers");
        if (const auto [name, added] = names.emplace(answer.member, answer.endpoint); !added)
            return wait("equal_names", answer.member, "the servers at " + name->second + " and " + answer.endpoint +
                " have the same --replication-member '" + answer.member + "'");
        if (answer.tables) {
            if (!populated.empty())
                return wait("several_with_tables", answer.endpoint, populated + " and " + Named(answer) + " have tables; only one "
                    "directory can become the group, so start the others on empty ones");
            populated = Named(answer);
        }
        if (answer.create) first = std::min(first, std::tuple(!answer.tables, answer.member));
    }
    if (std::get<1>(first) != request.member)
        return wait("other_creator", std::get<1>(first), "'" + std::get<1>(first) + "' is the one to create the group");
    auto choice = wait("creating", {}, "every listed server answered, and this one creates the group");
    choice.kind = Choice::Kind::kCreate;
    return choice;
}

ReplicationStatement ReplicationJoinStatement(const ReplicationJoinRequest& request) {
    ReplicationStatement statement;
    statement.line = "REPLICATION JOIN '" + request.group + "' " + std::to_string(kReplicationEntryVersion) + " " +
        std::to_string(kKnownFeatures.incompat) + " $1 " + (request.learner ? "LEARNER" : "VOTER");
    statement.parameter = EncodeMemberRecord(request.self);
    return statement;
}

ReplicationJoinAnswer ReadJoinReply(const ChunkReplyMap& reply) {
    using Join = ReplicationJoinAnswer::State;
    ReplicationJoinAnswer answer;
    const auto& state = Text(reply, "state");
    if (state == "no_leader") {
        answer.state = Join::kNoLeader;
    } else if (state == "pending") {
        answer.state = Join::kPending;
    } else if (state == "waiting") {
        answer.state = Join::kWaiting;
    } else if (state == "redirect") {
        answer.state = Join::kRedirect;
        answer.leader_endpoint = Text(reply, "leader_endpoint");
        (void)EndpointKey(answer.leader_endpoint);
    } else if (state == "admitted") {
        answer.state = Join::kAdmitted;
        answer.group = Text(reply, "group_id");
        answer.genesis = Text(reply, "genesis");
        const auto index = ParseDecimal<std::uint64_t>(Text(reply, "admitted_index", ':'));
        if (!index) throw std::runtime_error("invalid join reply field admitted_index");
        answer.admitted = *index;
        const auto bytes = [&](std::string_view name) {
            const auto raw = crypto::Bytes(Text(reply, name));
            return std::vector<std::uint8_t>(raw.begin(), raw.end());
        };
        answer.manifest = bytes("manifest");
        answer.catalog = bytes("catalog");
    } else {
        throw std::runtime_error("unknown join state " + state);
    }
    return answer;
}

ReplicationJoin::ReplicationJoin(std::filesystem::path root, const ReplicationStartupRequest& request,
    ReplicationPeerJoin ask)
    : root_(std::move(root)), request_(request), ask_(std::move(ask)), decision_(ReadReplicationJoin(root_)) {}

ReplicationJoin::Step ReplicationJoin::Ask(std::span<const ReplicationProbeAnswer> answers, std::size_t peer,
    std::stop_token stop) {
    using Join = ReplicationJoinAnswer::State;
    const auto& found = answers[peer];
    if ((found.features & ~std::uint64_t{kKnownFeatures.incompat}) != 0U)
        Refuse("the replication group " + found.group + " uses features that this program does not know; upgrade it "
            "before it joins");
    if (!decision_) {
        ReplicationJoinDecision decision;
        decision.self.identity = NewStoreId();
        decision.self.name = request_.member;
        decision.self.endpoint = request_.endpoint;
        decision.group = request_.group;
        const auto asked = ParseEpochHex(found.group);
        if (!asked) throw std::runtime_error("invalid replication group ID " + found.group);
        decision.asked = *asked;
        DecideReplicationJoin(root_, decision);
        decision_ = std::move(decision);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_AFTER_REQUEST_ONCE");
    }
    const ReplicationJoinRequest request{found.group, decision_->self, request_.learner};
    // Any member of the group can know the leader. The one that was found sends us
    // on if that is old news.
    auto endpoint = found.endpoint;
    for (const auto& answer : answers) {
        if (answer.failure.empty() && answer.group == found.group && !answer.leader_endpoint.empty()) {
            endpoint = answer.leader_endpoint;
            break;
        }
    }
    const auto step = [&](std::string_view reason, std::string detail) {
        Step result;
        result.reason = reason;
        result.about = endpoint;
        result.detail = std::move(detail);
        return result;
    };
    constexpr unsigned int kHops = 3U;
    for (unsigned int hop = 0U; hop < kHops; ++hop) {
        const auto answer = ask_(endpoint, request, stop);
        switch (answer.state) {
            case Join::kAdmitted: {
                Admit(request, answer, endpoint);
                Step result;
                result.admitted = true;
                return result;
            }
            case Join::kRedirect:
                endpoint = answer.leader_endpoint;
                continue;
            case Join::kFailed:
                if (endpoint == found.endpoint) return step("peer_unreachable", endpoint + ": " + answer.detail);
                endpoint = found.endpoint;
                continue;
            case Join::kRefused:
                return step("join_refused", endpoint + ": " + answer.detail);
            case Join::kPending:
                return step("admission_pending", "the leader at " + endpoint + " adds this server to the group");
            case Join::kWaiting:
                return step("name_in_use", "the group has another member '" + request_.member + "' that has a vote or is in "
                    "contact; if that member is lost, run ALTER REPLICATION GROUP REPLACE MEMBER '" + request_.member +
                    "' on the leader, else give this server another --replication-member");
            case Join::kNoLeader:
                break;
        }
        break;
    }
    return step("no_leader", "the replication group " + found.group + " has no leader that answers");
}

void ReplicationJoin::Admit(const ReplicationJoinRequest& request, const ReplicationJoinAnswer& answer,
    const std::string& endpoint) {
    const auto group = ParseEpochHex(answer.group);
    const auto genesis = std::string_view(answer.genesis);
    const auto first = ParseEpochHex(genesis.substr(0U, 32U));
    const auto second = ParseEpochHex(genesis.size() == 64U ? genesis.substr(32U) : std::string_view{});
    if (!group || !first || !second || answer.group != request.group)
        throw std::runtime_error("the leader admitted this server to another replication group");
    auto next = *decision_;
    auto& membership = next.membership.emplace();
    membership.group = *group;
    std::ranges::copy(*first, membership.genesis.begin());
    std::ranges::copy(*second, membership.genesis.begin() + 16);
    membership.identity = next.self.identity;
    membership.local_member = next.self.name;
    membership.endpoint = next.self.endpoint;
    membership.joined = true;
    membership.admitted = answer.admitted;
    membership.admitted_by = endpoint;
    auto manifest = ParseDataDirManifest(answer.manifest);
    RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
    constexpr auto kNeeded = kFeatureCommitGroups | kFeatureCatalogRevision;
    if (manifest.replication_membership || (manifest.features.incompat & kFeatureQuorumFailover) != 0U ||
        (manifest.features.incompat & kNeeded) != kNeeded)
        throw std::runtime_error("the leader sent a directory manifest that no member has");
    manifest.features.incompat |= kFeatureQuorumFailover;
    next.manifest = SerializeDataDirManifest(manifest);
    next.catalog = answer.catalog;
    // What the last step publishes has to fit, because there is no way back.
    manifest.replication_membership = membership;
    manifest.replication_term_vote = ReplicationTermVote{};
    SetDataDirVersionFloor(&manifest, std::numeric_limits<std::uint64_t>::max());
    (void)SerializeDataDirManifest(manifest);
    DecideReplicationJoin(root_, next);
    decision_ = std::move(next);
}

ReplicationWaiting::ReplicationWaiting(ReplicationStartupRequest request, bool tables)
    : request_(std::move(request)), tables_(tables), others_(OtherReplicationPeers(request_)),
      list_(ReplicationPeerListDigest(request_)), reason_("starting"), detail_("asking the listed servers") {}

void ReplicationWaiting::AppendProbe(std::string& reply) const {
    const std::lock_guard lock(mutex_);
    Protocol::AppendMapHeader(reply, 7U);
    AppendText(reply, "state", creating_ ? "creating" : "waiting");
    AppendText(reply, "member_id", request_.member);
    AppendText(reply, "endpoint", request_.endpoint);
    // With a named group it creates none, and nobody may wait for that.
    AppendFlag(reply, "create", request_.create && !request_.group);
    AppendFlag(reply, "tables", tables_);
    AppendText(reply, "peers", list_);
    AppendText(reply, "known_group", known_group_);
}

void ReplicationWaiting::AppendStatus(std::string& reply, bool detailed) const {
    const std::lock_guard lock(mutex_);
    Protocol::AppendMapHeader(reply, detailed ? 6U : 5U);
    AppendText(reply, "state", joining_ ? "joining" : "waiting");
    AppendFlag(reply, "writes_fenced", true);
    AppendText(reply, "member_id", request_.member);
    AppendText(reply, "endpoint", request_.endpoint);
    AppendText(reply, "reason", reason_);
    if (detailed) AppendText(reply, "detail", detail_);
}

bool ReplicationWaiting::joining() const {
    const std::lock_guard lock(mutex_);
    return joining_;
}

bool ReplicationWaiting::Show(bool creating, const ReplicationStartupChoice& choice) {
    {
        const std::lock_guard lock(mutex_);
        creating_ = creating;
        detail_ = choice.detail;
        // Not the detail, which can have a time in it.
        if (reason_ == choice.reason && about_ == choice.about) return false;
        reason_ = choice.reason;
        about_ = choice.about;
    }
    LogMessage(LogLevel::kInfo, LogComponent::kServer, "waiting for the replication group",
        {{"reason", std::string(choice.reason)}, {"detail", choice.detail}});
    return true;
}

bool ReplicationWaiting::AwaitCreate(const ReplicationPeerProbe& probe, std::stop_token stop,
    std::chrono::milliseconds pause, ReplicationJoin* join) {
    bool announced = false;
    if (join != nullptr && join->asked()) {
        // The others have to know that there is a group, also after a restart.
        const std::lock_guard lock(mutex_);
        joining_ = true;
        known_group_ = StoreIdHex(*join->asked());
    }
    // A round can be a login at every peer. So ask less often while nothing changes.
    const auto longest = 16 * pause;
    auto next = pause;
    while (!stop.stop_requested()) {
        std::vector<ReplicationProbeAnswer> answers(others_.size());
        {
            // At once, so that a peer that is away costs one time limit.
            std::vector<std::jthread> rounds;
            for (std::size_t i = 0U; i < others_.size(); ++i)
                rounds.emplace_back([&, i] { answers[i] = probe(others_[i], stop); });
        }
        if (stop.stop_requested()) break;
        auto choice = ChooseReplicationStart(request_, tables_, answers);
        {
            const std::lock_guard lock(mutex_);
            for (const auto& answer : answers)
                if (answer.failure.empty() && answer.state == State::kMember) known_group_ = answer.group;
            if (choice.kind == Choice::Kind::kCreate && !known_group_.empty()) {
                choice = {};
                choice.reason = "group_known";
                choice.detail = "this server has seen the replication group " + known_group_ + "; bring back the member "
                    "that had it, or restart the waiting servers if that group is gone for good";
            }
        }
        switch (choice.kind) {
            case Choice::Kind::kRefuse:
                throw std::invalid_argument(choice.detail);
            case Choice::Kind::kCreate:
                if (announced) return true;
                // An answer can be older than a restart of its server with other
                // flags. So first say it, and then ask everyone once more: of two
                // servers that both do so, one sees the other.
                announced = true;
                (void)Show(true, choice);
                continue;
            case Choice::Kind::kJoin:
                if (join != nullptr) {
                    {
                        const std::lock_guard lock(mutex_);
                        joining_ = true;
                    }
                    auto step = join->Ask(answers, choice.peer, stop);
                    if (step.admitted) return true;
                    choice.reason = step.reason;
                    choice.about = std::move(step.about);
                    choice.detail = std::move(step.detail);
                }
                [[fallthrough]];
            case Choice::Kind::kWait:
                announced = false;
                next = Show(false, choice) ? pause : std::min(2 * next, longest);
                break;
        }
        std::unique_lock lock(mutex_);
        if (joining_) next = pause;
        (void)timer_.wait_for(lock, stop, next, [] { return false; });
    }
    return false;
}

namespace {

std::filesystem::path PreparedRoot(const std::filesystem::path& root) {
    RequireNotBackupDirectory(root, AccessMode::kReadWrite);
    EnsureWriterDataDirectory(DataDirManifestPath(root));
    return std::filesystem::weakly_canonical(root);
}

}  // namespace

ReplicationWaitingRoom::ReplicationWaitingRoom(const std::filesystem::path& root)
    : root_(PreparedRoot(root)), lock_(root_), path_(root_ / kProcessLockDirName / "replication.waiting") {
    RequirePlainPath(path_.parent_path(), true);
    // Left by a crash. A removal does not follow a link.
    std::filesystem::remove_all(path_);
    RemoveUnpublishedDecision(root_);
    std::filesystem::create_directory(path_);
}

ReplicationWaitingRoom::~ReplicationWaitingRoom() {
    std::error_code error;
    std::filesystem::remove_all(path_, error);
    if (error)
        LogMessage(LogLevel::kWarn, LogComponent::kServer, "the directory of the waiting server stays until the next one",
            {{"path", path_.string()}, {"error", error.message()}});
}

void CreateReplicationGroup(CatalogConfig standalone, const std::optional<FirstAdministrator>& administrator,
    const ReplicationStartupRequest& request, const std::function<void()>& converting,
    const std::optional<std::array<std::uint8_t, 32>>& users_secret) {
    const auto root = standalone.data_dir;
    if (std::filesystem::is_directory(root)) {
        RequireNotBackupDirectory(root, AccessMode::kReadWrite);
        const ProcessLock writer(root);
        RemoveUnpublishedDecision(root);
    }
    if (!Activated(root)) {
        standalone.replication_transport_check = {};
        standalone.replication.reset();
        // A restored directory can have ranges, which only a group keeps.
        standalone.precedes_group = true;
        // The new group does not serve them, so their rows must not expire here.
        standalone.expiry_interval = std::chrono::milliseconds(0);
        // A start finishes what a crash left, and refuses a damaged chunk, because it
        // reads all of them. It changes nothing else before the check, so a refused
        // directory stays a standalone one.
        { const TableCatalog recovered(standalone); }
        CheckGroupDirectory(root);
        TableCatalog catalog(std::move(standalone));
        {
            std::array<std::uint8_t, 32> secret{};
            if (users_secret) secret = *users_secret;
            else std::ranges::copy(crypto::RandomBytes(secret.size()), secret.begin());
            const UserRegistry users(root, administrator, secret);
        }
        for (const auto* feature : {"feature_activation", "commit_groups", "catalog_revision", "table_lineage"})
            (void)catalog.EnableFeature(feature);
    }
    SealReplicationGroup(root, request.member, request.endpoint, converting);
}

}  // namespace chunkdb
