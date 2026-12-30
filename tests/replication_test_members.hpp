#pragma once

// Members of the groups that tests make without a server.

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "catalog_revision.hpp"
#include "checkpoint.hpp"
#include "crypto.hpp"
#include "process_lock.hpp"
#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"
#include "replication_tree.hpp"
#include "store_manifest.hpp"
#include "users.hpp"

namespace chunkdb::replication_test {

inline constexpr std::string_view kTestGroup = "a0123456789abcdef0123456789abcde";
inline constexpr StoreId kTestGroupId{0xa0U, 0x12U, 0x34U, 0x56U, 0x78U, 0x9aU, 0xbcU, 0xdeU,
    0xf0U, 0x12U, 0x34U, 0x56U, 0x78U, 0x9aU, 0xbcU, 0xdeU};

// A server draws its identity. Here the name gives it.
inline MemberIdentity Id(std::string_view name) {
    const auto digest = crypto::Sha256Of(crypto::Bytes(name));
    MemberIdentity identity{};
    std::ranges::copy(std::span(digest).first(identity.size()), identity.begin());
    return identity;
}

inline MemberRecord TestMember(std::string_view name, bool voter = true, std::string endpoint = {}) {
    MemberRecord member;
    member.identity = Id(name);
    member.voter = voter;
    member.admitted = 1U;
    member.name = name;
    member.endpoint = endpoint.empty() ? "chunks://" + member.name + ".example:4242/" : std::move(endpoint);
    return member;
}

inline GroupMembers TestMembers(std::vector<MemberRecord> members) {
    GroupMembers group;
    group.index = 1U;
    group.members = std::move(members);
    std::ranges::sort(group.members, {}, &MemberRecord::identity);
    return group;
}

// Prepares the closed standalone directory that every member is a copy of, and
// returns its genesis.
inline crypto::Sha256Digest SettleTestSeed(const std::filesystem::path& seed) {
    const ProcessLock writer(seed);
    auto catalog = ReadCatalogRevision(seed);
    if (!catalog || catalog->in_progress) {
        if (!catalog) catalog = CatalogRevisionRecord{.epoch = NewStoreId()};
        catalog->in_progress = false;
        ++catalog->revision;
        AtomicWrite(seed / kCatalogRevisionFileName, EncodeCatalogRevision(*catalog), true, true);
    }
    return ReplicationGenesis::Digest(seed, ReadDataDirManifest(seed).value(), false);
}

// Makes a closed copy of the seed the member `name`. It has the state of a server
// that joined and installed a copy when the group was at the first entry of its
// first term: the log starts there and names `members`. Nobody leads.
inline void MakeTestMember(const std::filesystem::path& root, const crypto::Sha256Digest& genesis,
    const GroupMembers& members, std::string_view name) {
    const auto self = std::ranges::find(members.members, name, &MemberRecord::name);
    assert(self != members.members.end());
    const ProcessLock writer(root);
    ActivateReplicationGroup(root, ReadDataDirManifest(root).value(), writer);
    auto manifest = ReadDataDirManifest(root).value();
    ReplicationMembership membership;
    membership.group = kTestGroupId;
    membership.genesis = genesis;
    membership.identity = self->identity;
    membership.local_member = self->name;
    membership.endpoint = self->endpoint;
    const auto inventory = ReplicationGenesis::Seal(root, manifest, false, genesis, {});

    MembersEntry record;
    record.users = crypto::Sha256Of(ReadUsersFileImage(root).value());
    record.catalog = crypto::Sha256Of(EncodeCatalogRevision(ReadCatalogRevision(root).value()));
    record.members = members;
    const DirectoryLogEntry first{{1U, 1U}, EncodeMembersEntry(record)};
    const auto prefix = ExtendDirectoryLogPrefix({}, first);
    auto log = ReplicationDirectoryLog::Initialize(root, manifest.data_dir_id, membership, inventory);
    log.Stage(first);
    const auto batch = log.EncodePending();
    log.Write(batch);
    log.FinishPending(batch, true);
    log.Commit(first.position.index);
    log.RecordApplied(first.position, prefix);
    log.MoveBase(first.position, prefix, first.payload);

    manifest.replication_membership = membership;
    manifest.replication_term_vote = ReplicationTermVote{.term = first.position.term, .voted_for = {}};
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(manifest), true, true);
}

// Copies a prepared `tables/` tree into the private storage of a member, as a
// transfer from its leader does.
inline ReplicationTree StageLocalTree(const std::filesystem::path& root, const std::filesystem::path& tables) {
    std::filesystem::path file = root;
    file += ".records";
    std::vector<std::uint8_t> bytes;
    ReplicationTreeRecords records;
    records.file = file;
    records.tree = DescribeReplicationTree(tables,
        [&](std::span<const std::uint8_t> part) { bytes.insert(bytes.end(), part.begin(), part.end()); });
    AtomicWrite(file, bytes, false, false);
    ReplicationTreeSource source;
    source.records = [&](std::uint64_t offset, std::size_t limit) { return ReadTreeRecords(records, offset, limit); };
    source.content = [&](std::uint64_t position, std::uint64_t offset, std::size_t limit) {
        return ReadTreeContent(records, tables, position, offset, limit);
    };
    StageReplicationTree(root, records.tree, source, {});
    std::filesystem::remove(file);
    return records.tree;
}

// Members as a mask: 1 for "a", 2 for "b", 4 for "c" and so on.
template <class Selects>
std::uint64_t MaskOf(const GroupMembers& group, const Selects& selects) {
    std::uint64_t mask = 0U;
    for (const auto& member : group.members) {
        assert(member.name.size() == 1U && member.name.front() >= 'a' && member.name.front() <= 'z');
        if (selects(member)) mask |= std::uint64_t{1U} << static_cast<unsigned>(member.name.front() - 'a');
    }
    return mask;
}
inline std::uint64_t Voters(const GroupMembers& group) {
    return MaskOf(group, [](const MemberRecord& member) { return member.voter; });
}
inline std::uint64_t Incoming(const GroupMembers& group) {
    return MaskOf(group, [](const MemberRecord& member) { return member.incoming; });
}
inline std::uint64_t Everyone(const GroupMembers& group) {
    return MaskOf(group, [](const MemberRecord&) { return true; });
}

}  // namespace chunkdb::replication_test
