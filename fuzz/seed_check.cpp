// Generated positive seeds must decode, or the fuzz targets start from inputs
// rejected before the decoders they are meant to reach.
#include "commit_fuzz_common.hpp"
#include "catalog_revision.hpp"
#include "chunk_file_header.hpp"
#include "chunk_form.hpp"
#include "chunk_store_internal.hpp"
#include "commit_group_wal.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "populated_index_format.hpp"
#include "range_records.hpp"
#include "replication_members.hpp"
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
#include <utility>
#include <variant>
#include <vector>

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

// The WAL replay of a seed under `features`.
WalReplayResult Replay(const Bytes& bytes, const Geometry& geometry, const FeatureFlags& features) {
    Bytes payload(geometry.ChunkPayloadBytes(), 0U);
    Bytes presence(ChunkPresenceBitmapBytes(geometry), 0U);
    ChunkVars vars;
    return ReplayWal(bytes, geometry, fuzz::kCoord, fuzz::kId, features, 0U, 1U, &payload, &presence, &vars);
}

void Wal() {
    ModelSeed("wal", "message-write-tag", [](unsigned index, const Bytes& bytes) {
        const auto& geometry = fuzz::Model(index);
        const auto result = Replay(bytes, geometry, kKnownFeatures);
        if (!result.stop_reason.empty() || result.valid_end != bytes.size() || result.revision != 1U)
            throw std::runtime_error("frame was not replayed: " + result.stop_reason);
        const Bytes frame(bytes.begin() + static_cast<std::ptrdiff_t>(ChunkWalHeaderBytes(geometry.dims())), bytes.end());
        const auto info = InspectFeedFrame(frame, geometry, kKnownFeatures);
        if (info.revision != 1U || info.message != FeedMessage{"events", "payload"} || info.tag != "tag-1")
            throw std::runtime_error("frame does not carry its MESSAGE and WRITE_TAG fields");
    });
    ModelSeed("wal", "group", [](unsigned index, const Bytes& bytes) {
        std::istringstream input(std::string(bytes.begin(), bytes.end()), std::ios::binary);
        std::vector<CommitGroupWalFrame> groups;
        const auto scan = ScanCommitGroupWal(input, bytes.size(), fuzz::Model(index), fuzz::kCoord, fuzz::kId,
            kKnownFeatures, [&](const CommitGroupWalFrame& frame) { groups.push_back(frame); });
        if (scan.end != CommitGroupWalEnd::kComplete || scan.complete_bytes != bytes.size() || groups.size() != 1U ||
            groups.front().revision != 2U || groups.front().group != WalGroupRef{fuzz::kGroupId, 2U, 1U})
            throw std::runtime_error("group frame was not scanned");
    });
    // Admitted with every feature; refused under the features the header states.
    for (const auto& refusal : {std::pair{"write-tag-without-feature", "tlv_write_tag_without_feature"},
             std::pair{"message-without-feature", "tlv_message_without_feature"},
             std::pair{"group-without-feature", "tlv_group_without_feature"}}) {
        const std::string reason = refusal.second;
        ModelSeed("wal", refusal.first, [&reason](unsigned index, const Bytes& bytes) {
            const auto& geometry = fuzz::Model(index);
            const auto stated = fuzz::WalHeaderFeatures(bytes);
            if (!stated || (stated->incompat & ~kKnownFeatures.incompat) != 0U) throw std::runtime_error("seed header features");
            const auto known = Replay(bytes, geometry, kKnownFeatures);
            const bool grouped = reason == "tlv_group_without_feature";
            if (known.stop_reason != (grouped ? "frame_group_unresolved" : ""))
                throw std::runtime_error("frame refused with every feature: " + known.stop_reason);
            const auto refused = Replay(bytes, geometry, *stated);
            if (refused.stop_reason != reason || refused.stopped_at_crash_tail)
                throw std::runtime_error("frame not refused for its missing feature: " + refused.stop_reason);
        });
    }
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
    // Recovery parses the record and the rollback preflight checks it from a stream; both admit it.
    const auto intent = [](std::uint8_t dims, TxnIntentState state, std::vector<TxnIntentEntry> entries) {
        return [=](const Bytes& bytes) {
            const auto parsed = ParseCheckedTxnIntent(bytes, dims, fuzz::kId);
            std::istringstream input(std::string(bytes.begin(), bytes.end()), std::ios::binary);
            ValidateCheckedTxnIntentStream(input, bytes.size(), dims, fuzz::kId);
            const auto same = std::equal(parsed.entries.begin(), parsed.entries.end(), entries.begin(), entries.end(),
                [](const TxnIntentEntry& a, const TxnIntentEntry& b) { return a.coord == b.coord && a.wal_boundary == b.wal_boundary; });
            if (parsed.state != state || parsed.version != 9U || !same) throw std::runtime_error("seed intent fields differ");
        };
    };
    Seed("txn_intent", "rollback-2d", intent(2U, TxnIntentState::kRollback, {{{-1, 2}, 64U}, {{3, 4}, 0U}}));
    Seed("txn_intent", "committed-3d", intent(3U, TxnIntentState::kCommitted, {{{-1, 2, 3}, 72U}}));
    for (const auto* name : {"record", "id-files", "timed"})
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
        // The same log under a committed extent its first byte selects.
        ModelSeed("coordinate_index", "log-" + name + "-cut-aligned", [&](unsigned index, const Bytes& bytes) {
            const auto& geometry = fuzz::IndexModel(index);
            const auto cut = fuzz::IndexLogCut(geometry, index);
            if (cut != fuzz::IndexLogHeaderBytes(geometry) + 2U * fuzz::IndexLogRecordBytes(geometry))
                throw std::runtime_error("seed selects another cut");
            auto input = stream(bytes);
            const auto coord = fuzz::IndexCoord(index);
            const auto log = ReadChunkIndexLog(input, bytes.size(), geometry, fuzz::kId, geometry.ChunkToLarge(coord), cut);
            // The second record is the last committed one; the third is an uncommitted tail.
            if (log.valid_bytes != cut || !log.interrupted_tail || !log.latest.contains(coord) ||
                log.latest.at(coord).kind != ChunkIndexKind::kDeleted)
                throw std::runtime_error("seed log cut does not commit its second record");
        });
        ModelSeed("coordinate_index", "log-" + name + "-cut-misaligned", [&](unsigned index, const Bytes& bytes) {
            const auto& geometry = fuzz::IndexModel(index);
            const auto cut = fuzz::IndexLogCut(geometry, index);
            if (cut != fuzz::IndexLogHeaderBytes(geometry) + fuzz::IndexLogRecordBytes(geometry) + 1U)
                throw std::runtime_error("seed selects another cut");
            auto input = stream(bytes);
            try {
                (void)ReadChunkIndexLog(input, bytes.size(), geometry, fuzz::kId,
                    geometry.ChunkToLarge(fuzz::IndexCoord(index)), cut);
            } catch (const std::invalid_argument& error) {
                if (std::string_view(error.what()) == "index log committed boundary is not whole") return;
                throw;
            }
            throw std::runtime_error("a cut inside a record was admitted");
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
    // Each edge decodes under the key its input carries, as the harness splits it.
    const std::array<std::string, 6U> edges{"producer", "covered", "rollback", "feed", "id", "transition"};
    for (std::size_t source = 0; source < edges.size(); ++source)
        Seed("commit_owner", "edge-" + edges[source], [&](const Bytes& bytes) {
            const auto input = fuzz::SplitEdgeInput(bytes);
            if (!input) throw std::runtime_error("seed is shorter than an edge key");
            const auto edge = ParseCommitOwnerEdge(input->value, scope, kSelecting, input->key);
            if (edge.source.index() != source || edge.group_id != fuzz::kGroupId || edge.generation != 2U)
                throw std::runtime_error("seed edge fields differ");
        });
    Seed("commit_owner", "edge-value-id", [&](const Bytes& bytes) {
        if (!std::holds_alternative<CommitOwnerIdEdge>(ParseCommitOwnerEdge(bytes, scope, kSelecting, fuzz::kEdgeKey).source))
            throw std::runtime_error("seed is not an ID edge");
    });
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
    Seed("replication", "member", [](const Bytes& bytes) {
        const auto member = DecodeMemberRecord(bytes);
        if (member.name != "chunkdb-0" || member.extensions.size() != 1U)
            throw std::runtime_error("seed member does not hold its fields");
    });
    const auto members = [](MembersEntry::Kind kind, std::uint64_t index, std::size_t count) {
        return [=](const Bytes& bytes) {
            const auto record = DecodeMembersEntry({{1U, index}, bytes});
            if (record.kind != kind || record.members.index != index || record.members.members.size() != count)
                throw std::runtime_error("seed election record does not hold its members");
        };
    };
    using Kind = MembersEntry::Kind;
    Seed("replication", "members-term-start", members(Kind::kTermStart, 1U, 2U));
    Seed("replication", "members-learners", members(Kind::kLearners, 7U, 3U));
    Seed("replication", "members-joint", members(Kind::kJoint, 8U, 3U));
    Seed("replication", "members-final", members(Kind::kFinal, 9U, 2U));
}

void Ranges() {
    const auto file = [](std::size_t ranges, std::size_t changes) {
        return [=](const Bytes& bytes) {
            const auto decoded = DecodeRangeFile(bytes);
            if (decoded.records.ranges.size() != ranges || decoded.records.changes.size() != changes)
                throw std::runtime_error("seed file does not hold its ranges");
        };
    };
    Seed("ranges", "file", file(1U, 0U));
    Seed("ranges", "file-split", file(2U, 1U));
    const auto entry = [](const Bytes& bytes) {
        if (DecodeRangeEntry(bytes).records.size() != 4U) throw std::runtime_error("seed entry does not hold its records");
    };
    Seed("ranges", "entry", entry);
    Seed("ranges", "entry-removal", entry);
    Seed("ranges", "import", [](const Bytes& bytes) {
        if (DecodeRangeImportEntry(bytes).chunks.size() != 1U) throw std::runtime_error("seed copy does not hold its chunk");
    });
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
    Ranges();
    return failures == 0 ? 0 : 1;
}
