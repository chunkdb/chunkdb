// Generated positive seeds must decode, or the fuzz targets start from inputs
// rejected before the decoders they are meant to reach.
#include "commit_fuzz_common.hpp"
#include "catalog_revision.hpp"
#include "chunk_form.hpp"
#include "chunk_store_internal.hpp"
#include "commit_group_wal.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "populated_index_format.hpp"
#include "replication_push.hpp"
#include "secondary_index.hpp"
#include "txn_intent_format.hpp"
#include "users.hpp"
#include "wal_archive.hpp"
#include "wal_replay.hpp"

#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string>

namespace {
using namespace chunkdb;
using fuzz::Bytes;
std::filesystem::path root;
int failures = 0;

std::string Read(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}
// Runs `decode` over the seed; a missing seed or any exception is a failure.
template <typename Decode> void Seed(std::string_view target, std::string_view name, Decode&& decode) {
    const auto path = root / target / name;
    try {
        const auto text = Read(path);
        if (text.empty()) throw std::runtime_error("missing seed");
        decode(Bytes(text.begin(), text.end()));
    } catch (const std::exception& error) {
        std::cerr << path.string() << ": " << error.what() << "\n";
        ++failures;
    }
}
// Seeds whose first byte selects a model.
template <typename Decode> void ModelSeed(std::string_view target, const std::string& name, Decode&& decode) {
    Seed(target, name, [&](const Bytes& bytes) { decode(bytes[0], Bytes(bytes.begin() + 1, bytes.end())); });
}

void ChunkForms() {
    for (unsigned model = 0; model < fuzz::kModelCount; ++model) {
        ModelSeed("chunk_form", "model-" + std::to_string(model), [](unsigned index, const Bytes& bytes) {
            const auto& geometry = fuzz::Model(index);
            const std::string_view form(reinterpret_cast<const char*>(bytes.data()), bytes.size());
            if (ChunkFormSchemaVersion(form) != geometry.layout().schema().version)
                throw std::runtime_error("seed schema version differs from its model");
            const auto state = DecodeChunkForm(geometry, form);
            geometry.layout().RequireValidVars(state.vars, state.presence_bitmap);
            if (geometry.layout().has_var_columns() && state.vars.empty())
                throw std::runtime_error("seed has no text or bytes values");
        });
    }
}

void Wal() {
    ModelSeed("wal", "message-write-tag", [](unsigned index, const Bytes& bytes) {
        const auto& geometry = fuzz::Model(index);
        Bytes payload(geometry.ChunkPayloadBytes(), 0U);
        Bytes presence(ChunkPresenceBitmapBytes(geometry), 0U);
        ChunkVars vars;
        const auto result = ReplayWal(bytes, geometry, fuzz::kCoord, fuzz::kId, kKnownFeatures, 0U, 1U,
            &payload, &presence, &vars);
        if (!result.stop_reason.empty() || result.valid_end != bytes.size() || result.revision != 1U)
            throw std::runtime_error("frame was not replayed: " + result.stop_reason);
    });
    ModelSeed("wal", "group", [](unsigned index, const Bytes& bytes) {
        std::istringstream input(std::string(bytes.begin(), bytes.end()), std::ios::binary);
        unsigned groups = 0U;
        const auto scan = ScanCommitGroupWal(input, bytes.size(), fuzz::Model(index), fuzz::kCoord, fuzz::kId,
            kKnownFeatures, [&](const CommitGroupWalFrame&) { ++groups; });
        if (scan.end != CommitGroupWalEnd::kComplete || scan.complete_bytes != bytes.size() || groups != 1U)
            throw std::runtime_error("group frame was not scanned");
    });
}

void Directory() {
    Seed("manifest", "catalog-revision", [](const Bytes& bytes) { (void)DecodeCatalogRevision(bytes); });
    for (const auto* name : {"feature-decision", "feature-decision-groups"})
        Seed("migrations", name, [](const Bytes& bytes) { (void)DecodeFeatureActivationJournal(bytes); });
    Seed("users", "users", [](const Bytes& bytes) {
        ValidateUsersImage(bytes);
        if (DecodeUsers(bytes).users.size() != 2U) throw std::runtime_error("seed does not hold its users");
    });
    for (const auto* name : {"building", "ready"})
        Seed("index_manifest", name, [](const Bytes& bytes) { (void)ParseIndexManifest(bytes); });
    Seed("txn_intent", "rollback-2d", [](const Bytes& bytes) { (void)ParseCheckedTxnIntent(bytes, 2U, fuzz::kId); });
    Seed("txn_intent", "committed-3d", [](const Bytes& bytes) { (void)ParseCheckedTxnIntent(bytes, 3U, fuzz::kId); });
    for (const auto* name : {"record", "covered", "timed"})
        Seed("wal_archive", name, [](const Bytes& bytes) { (void)ParseWalArchiveRecord(bytes); });
    for (const auto* name : {"chain", "timed-chain"})
        Seed("wal_archive", name, [](const Bytes& bytes) { (void)ParseWalArchiveChain(bytes, fuzz::kId); });
}

void CoordinateIndex() {
    for (unsigned model = 0; model < fuzz::kIndexModelCount; ++model) {
        const auto name = std::to_string(model);
        const auto stream = [](const Bytes& bytes) {
            return std::istringstream(std::string(bytes.begin(), bytes.end()), std::ios::binary);
        };
        ModelSeed("coordinate_index", "log-" + name, [&](unsigned index, const Bytes& bytes) {
            const auto& geometry = fuzz::IndexModel(index);
            auto input = stream(bytes);
            const auto log = ReadChunkIndexLog(input, bytes.size(), geometry, fuzz::kId,
                geometry.ChunkToLarge(fuzz::IndexCoord(index)));
            if (log.valid_bytes != bytes.size() || log.empty_boundaries.size() != 1U)
                throw std::runtime_error("seed log does not hold its records");
        });
        ModelSeed("coordinate_index", "count-" + name, [&](unsigned index, const Bytes& bytes) {
            auto input = stream(bytes);
            (void)ReadChunkCountRecord(input, fuzz::IndexModel(index), fuzz::kId, fuzz::IndexCoord(index));
        });
        for (const auto* inventory : {"inventory-", "inventory-pending-"}) {
            ModelSeed("coordinate_index", inventory + name, [&](unsigned index, const Bytes& bytes) {
                auto input = stream(bytes);
                unsigned entries = 0U;
                (void)ReadIndexInventory(input, bytes.size(), fuzz::IndexModel(index), fuzz::kId,
                    [&](const IndexInventoryEntry&) { ++entries; });
                if (entries != 1U) throw std::runtime_error("seed inventory does not hold its entry");
            });
        }
    }
}

void CommitGroup() {
    for (const auto* name : {"decision-observed", "decision-changed"})
        Seed("commit_group", name, [](const Bytes& bytes) { (void)ParseCommitGroupDecision(bytes, fuzz::kId); });
    Seed("commit_group", "receipt", [](const Bytes& bytes) { (void)ParseCommitGroupReceipt(bytes, fuzz::kId); });
    Seed("commit_group", "seal", [](const Bytes& bytes) { (void)ParseCommitGroupSeal(bytes, fuzz::kId); });
    Seed("commit_group", "journal-header", [](const Bytes& bytes) { (void)ParseCommitJournalHeader(bytes, fuzz::kJournal); });
    Seed("commit_group", "journal-inventory", [](const Bytes& bytes) { (void)ParseCommitJournalInventory(bytes, fuzz::kId); });
    for (const auto* name : {"id-inventory", "id-inventory-empty"})
        Seed("commit_group", name, [](const Bytes& bytes) { (void)ParseCommitIdInventory(bytes, fuzz::kJournal); });
}

void CommitOwner() {
    constexpr auto kSelecting = std::numeric_limits<std::uint64_t>::max();
    const auto& scope = fuzz::kScope;
    Seed("commit_owner", "scope", [](const Bytes& bytes) { (void)ParseCommitOwnerScope(bytes); });
    Seed("commit_owner", "coverage-key", [](const Bytes& bytes) { (void)DecodeCommitOwnerCoverageKey(bytes); });
    Seed("commit_owner", "group-key", [](const Bytes& bytes) { (void)DecodeCommitOwnerGroupKey(bytes); });
    Seed("commit_owner", "member-key", [](const Bytes& bytes) { (void)DecodeCommitOwnerMemberKey(bytes); });
    Seed("commit_owner", "counter", [&](const Bytes& bytes) { (void)ParseCommitCounter(bytes, scope); });
    unsigned index = 0U;
    for (const auto tree : {CommitOwnerTreeKind::kCoverage, CommitOwnerTreeKind::kGroups, CommitOwnerTreeKind::kMembers,
             CommitOwnerTreeKind::kOwnerEdges, CommitOwnerTreeKind::kObservations})
        Seed("commit_owner", "page-empty-" + std::to_string(index++),
            [&](const Bytes& bytes) { (void)ParseCommitOwnerPage(bytes, scope, tree, kSelecting); });
    for (const auto* name : {"page-leaf", "page-branch"})
        Seed("commit_owner", name, [&](const Bytes& bytes) {
            (void)ParseCommitOwnerPage(bytes, scope, CommitOwnerTreeKind::kMembers, kSelecting);
        });
    Seed("commit_owner", "member", [&](const Bytes& bytes) { (void)ParseCommitOwnerMember(bytes, scope, kSelecting); });
    for (const auto* name : {"root-inactive", "root-active"})
        Seed("commit_owner", name, [&](const Bytes& bytes) { (void)ParseCommitOwnerRoot(bytes, scope); });
    for (const auto* name : {"coverage-never-written", "coverage-image", "coverage-retained"})
        Seed("commit_owner", name, [&](const Bytes& bytes) {
            (void)ParseCommitOwnerCoverage(bytes, scope, kSelecting, fuzz::kCoverageKey);
        });
    for (const auto* name : {"group-journal", "group-seal-receipt"})
        Seed("commit_owner", name, [&](const Bytes& bytes) {
            (void)ParseCommitOwnerGroup(bytes, scope, kSelecting, fuzz::kGroupId);
        });
    for (const auto* name : {"observation-image", "observation-retained", "observation-wal"})
        Seed("commit_owner", name, [&](const Bytes& bytes) {
            (void)ParseCommitOwnerObservation(bytes, scope, kSelecting, fuzz::kMemberKey);
        });
    for (const std::string name : {"producer", "covered", "rollback", "feed", "id", "transition"}) {
        // Each edge decodes under the key written beside it.
        const auto key_text = Read(root / "commit_owner" / ("edge-key-" + name));
        std::array<std::uint8_t, kCommitOwnerEdgeKeyBytes> key{};
        if (key_text.size() == key.size()) std::copy(key_text.begin(), key_text.end(), key.begin());
        Seed("commit_owner", "edge-" + name, [&](const Bytes& bytes) {
            (void)ParseCommitOwnerEdge(bytes, scope, kSelecting, key);
        });
    }
    Seed("commit_owner", "edge-key-id", [](const Bytes& bytes) {
        if (!std::equal(bytes.begin(), bytes.end(), fuzz::kEdgeKey.begin(), fuzz::kEdgeKey.end()))
            throw std::runtime_error("seed edge key differs from the harness key");
    });
}

void Replication() {
    const auto push = [](std::uint8_t dims, std::size_t chunks) {
        return [dims, chunks](const Bytes& bytes) {
            const std::string_view text(reinterpret_cast<const char*>(bytes.data()), bytes.size());
            const auto value = DecodeReplicationValue(text);
            if (ReadReplicationPush(value, dims, "default").chunks.size() != chunks)
                throw std::runtime_error("seed push does not hold its chunks");
        };
    };
    Seed("replication", "form", push(2U, 1U));
    Seed("replication", "rows", push(2U, 1U));
    Seed("replication", "deleted-3d", push(3U, 1U));
    Seed("replication", "rows-3d", push(3U, 1U));
    Seed("replication", "progress", push(2U, 0U));
}
}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) { std::cerr << "usage: chunkdb_fuzz_seed_check CORPUS_DIRECTORY\n"; return 2; }
    root = argv[1];
    ChunkForms();
    Wal();
    Directory();
    CoordinateIndex();
    CommitGroup();
    CommitOwner();
    Replication();
    return failures == 0 ? 0 : 1;
}
