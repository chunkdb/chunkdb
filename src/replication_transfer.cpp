#include "replication_transfer.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/protocol.hpp"
#include "decimal.hpp"
#include "replication_election.hpp"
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
        const DirectoryLogPosition cut{term, observed};
        const auto length = Number(reply, "snapshot_size");
        const auto checksum = crypto::Bytes(Field(reply, "sha256"));
        if (Field(reply, "state") != "snapshot" || checksum.size() != digest.size() ||
            length == 0U || length > kReplicationSnapshotBytes)
            Refuse("invalid snapshot header");
        if (bytes.empty()) {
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
    const ReplicationTree& tree, const TableNamespace& names, const ReplicationTreeReport& report) {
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
        },
        .report = report};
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

std::size_t AppendCopyFields(std::string& reply, const ElectionCopy& copy) {
    std::size_t fields = 1U;
    const auto number = [&](std::string_view name, std::uint64_t value) {
        ++fields;
        Protocol::AppendBulk(reply, name);
        Protocol::AppendInteger(reply, value);
    };
    Protocol::AppendBulk(reply, "copy_state");
    Protocol::AppendBulk(reply, copy.state);
    number("copy_bytes", copy.bytes);
    if (copy.total_bytes) number("copy_total_bytes", *copy.total_bytes);
    number("copy_files", copy.files);
    if (copy.total_files) number("copy_total_files", *copy.total_files);
    number("copy_failed_tries", copy.failed_tries);
    number("copy_idle_ms", static_cast<std::uint64_t>(copy.idle.count()));
    return fields;
}

std::optional<ElectionCopy> ReadCopyFields(const ChunkReplyMap& reply) {
    if (!reply.contains("copy_state")) return std::nullopt;
    const auto known = [&](std::string_view name) {
        return reply.find(name) == reply.end() ? std::nullopt : std::optional(Number(reply, name));
    };
    ElectionCopy copy;
    copy.state = Field(reply, "copy_state");
    // A later program can have another state, and users see the word as it is.
    constexpr std::size_t kMaxState = 32U;
    if (copy.state.empty() || copy.state.size() > kMaxState ||
        copy.state.find_first_not_of("abcdefghijklmnopqrstuvwxyz_") != std::string::npos)
        Refuse("invalid state of a copy");
    copy.bytes = Number(reply, "copy_bytes");
    copy.total_bytes = known("copy_total_bytes");
    copy.files = Number(reply, "copy_files");
    copy.total_files = known("copy_total_files");
    copy.failed_tries = Number(reply, "copy_failed_tries");
    constexpr std::uint64_t kLongest = 1000000000000U;
    copy.idle = std::chrono::milliseconds(static_cast<std::int64_t>(std::min(Number(reply, "copy_idle_ms"), kLongest)));
    return copy;
}

}  // namespace chunkdb
