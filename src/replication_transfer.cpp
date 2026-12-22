#include "replication_transfer.hpp"

#include <algorithm>
#include <map>
#include <stdexcept>
#include <utility>

#include "decimal.hpp"
#include "replication_catalog_replay.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

using Digest = crypto::Sha256Digest;

[[noreturn]] void Refuse(std::string_view detail) {
    throw std::runtime_error("replication catch-up: " + std::string(detail));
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

std::string Fetch(DirectoryLogPosition position, std::size_t offset) {
    return "REPLICATION FETCH " + std::to_string(position.term) + " " + std::to_string(position.index) +
        " OFFSET " + std::to_string(offset);
}

std::uint64_t CheckEnd(const ChunkReplyMap& reply, std::uint64_t term, std::uint64_t observed) {
    if (Number(reply, "commit_term") != term) Refuse("source committed term differs from the pinned term");
    const auto commit = Number(reply, "commit_index");
    if (commit < observed) Refuse("source committed end regressed during transfer");
    return commit;
}

void CheckPrefix(const ChunkReplyMap& reply, DirectoryLogPosition preceding, const Digest& prefix) {
    const auto& state = Field(reply, "state");
    if (state != "entry" && state != "caught_up") Refuse("source does not match the local cut");
    if (!std::ranges::equal(crypto::Bytes(Field(reply, "preceding_prefix")), prefix))
        Refuse("source prefix digest differs from the local cut");
    const auto commit = Number(reply, "commit_index");
    if (commit < preceding.index || (state == "entry") != (commit > preceding.index) ||
        (state == "caught_up" && preceding.term != Number(reply, "commit_term")))
        Refuse("invalid caught-up position");
}

void AppendFragment(std::vector<std::uint8_t>& payload, std::uint64_t size, const ChunkReplyMap& reply) {
    const auto offset = payload.size();
    const auto& data = Field(reply, "data");
    if (Number(reply, "offset") != offset || offset >= size ||
        data.size() != std::min(static_cast<std::size_t>(size) - offset, kReplicationFetchBytes))
        Refuse("invalid source fragment length");
    payload.insert(payload.end(), data.begin(), data.end());
}

void CheckCompaction(const ChunkReplyMap& reply, DirectoryLogPosition preceding,
    std::uint64_t term, std::uint64_t observed) {
    const auto base = Number(reply, "base_index");
    const auto base_term = Number(reply, "base_term");
    if (base <= preceding.index || base > observed || !base_term || base_term < preceding.term || base_term > term)
        Refuse("invalid compacted base");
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
    const ReplicationTree& tree, const TableNamespace& names,
    const std::function<void(const ChunkReplyMap&)>& authority) {
    const auto base = "REPLICATION FETCH TREE '" + ReplicationDigestHex(tree.digest) + "'";
    const auto fetch = [&](const std::string& statement, std::uint64_t offset, std::size_t limit) {
        const auto reply = query(statement + " OFFSET " + std::to_string(offset) + " LIMIT " + std::to_string(limit));
        if (authority) authority(reply);
        const auto& state = Field(reply, "state");
        if (state == "no_tree") throw ReplacedReplicationTree();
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

namespace {

class CompactedDuringInstall final : public std::runtime_error {
  public:
    CompactedDuringInstall() : std::runtime_error("source compacted beyond the staged snapshot") {}
};

void InstallFromPeer(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, ReplicationTransfer& transfer, const std::function<void()>& admit) {
    if (!transfer.confirm ||
        transfer.snapshot->boundary.entry.position.term != transfer.term) Refuse("invalid snapshot authority");
    const auto authority = [&](const ChunkReplyMap& reply) {
        transfer.observed = CheckEnd(reply, transfer.term, transfer.observed);
    };
    const ReplicationTreeStager stage = [&](const ReplicationTree& tree, const TableNamespace& names) {
        PruneManagedTables(root, log, tree.digest, /*reuse=*/true);
        StageTreeFromPeer(root, transfer.confirm, tree, names, authority);
    };
    for (;;) {
        const auto& boundary = transfer.snapshot->boundary;
        const auto position = boundary.entry.position;
        const auto proof = ExtendDirectoryLogPrefix(boundary.preceding_prefix, boundary.entry);
        try {
            InstallManagedSnapshot(root, manifest, log, *transfer.snapshot, stage, [&] {
                const auto result = transfer.confirm(Fetch(position, 0U));
                transfer.observed = CheckEnd(result, position.term, transfer.observed);
                if (Field(result, "state") == "snapshot_required") {
                    CheckCompaction(result, position, position.term, transfer.observed);
                    throw CompactedDuringInstall();
                }
                CheckPrefix(result, position, proof);
                if (admit) admit();
            });
            return;
        } catch (const CompactedDuringInstall&) {
            // Only a strictly newer base permits replacing the unpublished
            // candidate, from the same authenticated source.
        } catch (const ReplacedReplicationTree&) {
            // A source changes its tables only by committing beyond the cut.
            if (transfer.observed <= position.index) throw;
        }
        transfer.snapshot.reset();
        transfer.snapshot = ReceiveReplicationSnapshot(manifest.replication_membership.value(), transfer.confirm,
            transfer.term, transfer.observed);
        if (transfer.snapshot->boundary.entry.position.index <= position.index)
            Refuse("source replaced its snapshot without a newer cut");
    }
}

// Extend a batch through the source's committed end as first observed here.
void ExtendTransfer(const ReplicationMembership& membership, ReplicationTransfer& batch) {
    auto preceding = batch.previous;
    auto prefix = batch.prefix;
    std::size_t payload_bytes = 0U;
    for (const auto& entry : batch.entries) {
        preceding = entry.position;
        prefix = ExtendDirectoryLogPrefix(prefix, entry);
        payload_bytes += entry.payload.size();
    }
    const auto term = batch.term;
    auto& observed = batch.observed;
    const auto& query = batch.confirm;
    std::optional<std::uint64_t> target;
    const auto snapshot = [&](const ChunkReplyMap& reply) {
        CheckCompaction(reply, preceding, term, observed);
        batch.entries.clear();
        batch.snapshot = ReceiveReplicationSnapshot(membership, query, term, observed);
    };
    for (;;) {
        auto reply = query(Fetch(preceding, 0U));
        observed = CheckEnd(reply, term, observed);
        if (Field(reply, "state") == "snapshot_required") return snapshot(reply);
        CheckPrefix(reply, preceding, prefix);
        if (!target) target = observed;
        if (preceding.index == *target) {
            if (preceding.term != term) Refuse("invalid caught-up position");
            return;
        }
        if (preceding.index > *target || *target - preceding.index > kReplicationLogMaxEntries ||
            batch.entries.size() == kReplicationLogMaxEntries)
            Refuse("source committed position is outside the fetch bound");
        DirectoryLogEntry entry{.position = {Number(reply, "entry_term"), Number(reply, "entry_index")}};
        const auto size = Number(reply, "entry_size");
        if (entry.position.index != preceding.index + 1U || entry.position.term == 0U ||
            entry.position.term < preceding.term || entry.position.term > term ||
            size == 0U || size > kReplicationLogMaxBytes - payload_bytes)
            Refuse("source entry is out of order or exceeds the log bound");
        entry.payload.reserve(static_cast<std::size_t>(size));
        for (;;) {
            if (Field(reply, "state") != "entry" || Number(reply, "entry_term") != entry.position.term ||
                Number(reply, "entry_index") != entry.position.index || Number(reply, "entry_size") != size)
                Refuse("source entry changed between fragments");
            AppendFragment(entry.payload, size, reply);
            if (entry.payload.size() == size) break;
            reply = query(Fetch(preceding, entry.payload.size()));
            observed = CheckEnd(reply, term, observed);
            if (Field(reply, "state") == "snapshot_required") return snapshot(reply);
            CheckPrefix(reply, preceding, prefix);
        }
        preceding = entry.position;
        prefix = ExtendDirectoryLogPrefix(prefix, entry);
        payload_bytes += entry.payload.size();
        batch.entries.push_back(std::move(entry));
    }
}

// Check the suffix and stage its last table tree. The source can commit
// another table change meanwhile. The batch then grows through that change.
void PrepareSuffix(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationDirectoryLog& log, ReplicationTransfer& transfer) {
    const auto authority = [&](const ChunkReplyMap& reply) {
        transfer.observed = CheckEnd(reply, transfer.term, transfer.observed);
    };
    ReplicationTreeStager stage;
    if (transfer.confirm)
        stage = [&](const ReplicationTree& tree, const TableNamespace& names) {
            PruneManagedTables(root, log, tree.digest, /*reuse=*/true);
            StageTreeFromPeer(root, transfer.confirm, tree, names, authority);
        };
    while (!transfer.snapshot) {
        if (transfer.entries.back().position.term != transfer.term)
            Refuse("source committed term differs from the pinned term");
        try {
            ValidateManagedCatalogAppend(root, manifest, log, transfer.entries, stage);
            return;
        } catch (const ReplacedReplicationTree&) {
            const auto count = transfer.entries.size();
            ExtendTransfer(manifest.replication_membership.value(), transfer);
            if (!transfer.snapshot && transfer.entries.size() == count) throw;
        }
    }
}

}  // namespace

ReplicationTransfer ReceiveReplicationTransfer(const ReplicationMembership& membership,
    const ReplicationDirectoryLog& log, std::uint64_t term, ReplicationQuery query) {
    if (!term || term < log.last().term) Refuse("source term is older than the local log");
    if (log.applied() != log.committed()) Refuse("local committed history requires replay");
    ReplicationTransfer batch{.previous = log.applied_position(), .prefix = log.applied_prefix(), .term = term,
        .confirm = std::move(query)};
    ExtendTransfer(membership, batch);
    return batch;
}

std::shared_ptr<const ReplicationGenesis> ApplyReplicationTransfer(const std::filesystem::path& root,
    const DataDirManifest& manifest, ReplicationDirectoryLog& log, ReplicationTransfer& transfer,
    const std::function<void()>& admit) {
    if (transfer.previous != log.applied_position() || transfer.prefix != log.applied_prefix() ||
        log.applied() != log.committed() || !transfer.term || transfer.term < log.last().term)
        Refuse("local term or cut changed during transfer");
    if (!transfer.snapshot && !transfer.entries.empty()) PrepareSuffix(root, manifest, log, transfer);
    if (transfer.snapshot) {
        InstallFromPeer(root, manifest, log, transfer, admit);
    } else if (!transfer.entries.empty()) {
        const auto position = transfer.entries.back().position;
        if (admit) admit();
        if (log.Append(transfer.previous, transfer.entries, position.index) != position)
            Refuse("catch-up no longer matches the local applied cut");
        transfer.entries.clear();
    }
    auto inventory = ReplayManagedCatalog(root, manifest, log, /*tables_checked=*/true);
    PruneManagedTables(root, log);
    DiscardUnfinishedReplicationTree(root);
    return inventory;
}

}  // namespace chunkdb
