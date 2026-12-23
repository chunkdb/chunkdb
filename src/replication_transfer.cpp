#include "replication_transfer.hpp"

#include <algorithm>
#include <cstddef>
#include <map>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include "decimal.hpp"
#include "replication_group.hpp"
#include "replication_tree.hpp"

namespace chunkdb {
namespace {

using Digest = crypto::Sha256Digest;

[[noreturn]] void Refuse(std::string_view detail) {
    throw std::runtime_error("replication transfer: " + std::string(detail));
}

const std::string& Field(const ChunkReplyMap& reply, std::string_view name) {
    const auto field = reply.find(name);
    if (field == reply.end() || field->second.type != '$')
        Refuse("invalid peer reply field " + std::string(name));
    return field->second.text;
}

std::uint64_t Number(const ChunkReplyMap& reply, std::string_view name) {
    const auto field = reply.find(name);
    if (field != reply.end() && (field->second.type == ':' || field->second.type == '(')) {
        if (const auto value = ParseDecimal<std::uint64_t>(field->second.text)) return *value;
    }
    Refuse("invalid peer reply number " + std::string(name));
}

std::uint64_t CheckEnd(const ChunkReplyMap& reply, std::uint64_t term, std::uint64_t observed) {
    if (Number(reply, "commit_term") != term) Refuse("the source has another committed term");
    const auto commit = Number(reply, "commit_index");
    if (commit < observed) Refuse("source committed end regressed during transfer");
    return commit;
}

void AppendFragment(std::vector<std::uint8_t>& payload, std::uint64_t size, const ChunkReplyMap& reply) {
    const auto offset = payload.size();
    const auto& data = Field(reply, "data");
    if (Number(reply, "offset") != offset || offset >= size ||
        data.size() != std::min(static_cast<std::size_t>(size) - offset, kReplicationFetchBytes))
        Refuse("invalid source fragment length");
    payload.insert(payload.end(), data.begin(), data.end());
}

}  // namespace

ReceivedSnapshot ReceiveReplicationSnapshot(const ReplicationMembership& membership, const ReplicationQuery& query,
    std::uint64_t term, std::uint64_t& observed) {
    const auto statement = "REPLICATION FETCH SNAPSHOT " + std::to_string(term) + " " +
        std::to_string(observed) + " OFFSET ";
    std::vector<std::uint8_t> bytes;
    std::uint64_t size = 0U;
    DirectoryLogPosition position{};
    Digest digest{};
    do {
        const auto reply = query(statement + std::to_string(bytes.size()));
        if (bytes.empty() && Field(reply, "state") == "preparing") throw ReplicationCopyPending();
        observed = CheckEnd(reply, term, observed);
        const DirectoryLogPosition cut{Number(reply, "snapshot_term"), Number(reply, "snapshot_index")};
        const auto length = Number(reply, "snapshot_size");
        const auto checksum = crypto::Bytes(Field(reply, "sha256"));
        if (Field(reply, "state") != "snapshot" || checksum.size() != digest.size() ||
            length == 0U || length > kReplicationSnapshotBytes || cut.term != term)
            Refuse("invalid snapshot header");
        if (bytes.empty()) {
            if (cut.index != observed) Refuse("snapshot is not at the advertised committed cut");
            position = cut;
            size = length;
            std::ranges::copy(checksum, digest.begin());
            bytes.reserve(static_cast<std::size_t>(size));
        } else if (cut != position || size != length || !std::ranges::equal(checksum, digest)) {
            Refuse("snapshot changed between fragments");
        }
        AppendFragment(bytes, size, reply);
    } while (bytes.size() != size);
    if (crypto::Sha256Of(bytes) != digest) Refuse("snapshot checksum mismatch");
    return DecodeReplicationSnapshot(bytes, membership, position);
}

void StageTreeFromPeer(const std::filesystem::path& root, const ReplicationQuery& query,
    const ReplicationTree& tree, const TableNamespace& names) {
    const auto base = "REPLICATION FETCH TREE '" + ReplicationDigestHex(tree.digest) + "'";
    const auto fetch = [&](const std::string& statement, std::uint64_t offset, std::size_t limit) {
        const auto reply = query(statement + " OFFSET " + std::to_string(offset) + " LIMIT " + std::to_string(limit));
        const auto& state = Field(reply, "state");
        // Its next snapshot names the tree that it holds now.
        if (state == "no_tree") Refuse("the source replaced its tables during the transfer");
        const auto data = crypto::Bytes(Field(reply, "data"));
        if (state != "tree" || Number(reply, "offset") != offset || data.size() != limit)
            Refuse("invalid table piece");
        if (!std::ranges::equal(crypto::Bytes(Field(reply, "sha256")), crypto::Sha256Of(data)))
            Refuse("table piece checksum mismatch");
        return std::vector<std::uint8_t>(data.begin(), data.end());
    };
    const ReplicationTreeSource source{
        .records = [&](std::uint64_t offset, std::size_t limit) { return fetch(base, offset, limit); },
        .content = [&](std::uint64_t position, std::uint64_t offset, std::size_t limit) {
            return fetch(base + " FILE " + std::to_string(position), offset, limit);
        }};
    std::map<StoreId, std::string> local;
    for (const auto& [name, epoch] : ReadTableNamespace(root / "tables")) local.emplace(epoch, name);
    StageReplicationTree(root, tree, source, [&](std::string_view name) -> std::filesystem::path {
        name.remove_prefix(kReplicationTreePrefix.size());
        const auto slash = name.find('/');
        const auto table = names.find(name.substr(0U, slash));
        if (slash == std::string_view::npos || table == names.end()) return {};
        const auto held = local.find(table->second);
        if (held == local.end()) return {};
        return root / "tables" / held->second / std::filesystem::path(name.substr(slash + 1U));
    });
}

}  // namespace chunkdb
