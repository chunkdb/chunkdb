#include <algorithm>
#include <cassert>
#include <cstdio>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <span>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "chunkdb/file_layout.hpp"
#include "commit_group_coordinator.hpp"
#include "directory_alias_test_utils.hpp"
#include "process_lock.hpp"
#include "store_manifest.hpp"
#include "table_swap_guard.hpp"
#include "test_utils.hpp"
#include "wal_writer.hpp"

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;
using Path = std::filesystem::path;
const CommitOwnerScope kCatalog{{1U}, {2U}, CommitOwnerRole::kCatalog};
const CommitOwnerScope kStandalone{{3U}, {4U}, CommitOwnerRole::kStandalone};
const CommitGroupId kGroup{5U};
constexpr std::string_view kOwnerFile = "chunkdb.groups.owner";

void Save(const Path& path, std::span<const std::uint8_t> bytes) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    if (!bytes.empty())
        output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    output.close();
    assert(output.good());
}

template <typename F>
void RejectWith(std::string_view reason, const F& action) {
    bool refused = false;
    try { action(); }
    catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find(reason) != std::string_view::npos;
        if (!refused) std::fprintf(stderr, "unexpected refusal: %s\n", error.what());
    }
    assert(refused);
}

StoreManifest Table(const CommitOwnerScope& scope, const StoreId& epoch, std::uint8_t dims = 2U) {
    StoreManifest manifest;
    manifest.features.incompat |= kFeatureCommitGroups;
    manifest.geometry.block_bits = 8U;
    manifest.geometry.dims = dims;
    manifest.geometry.large_chunk_width_chunks = 2U;
    manifest.geometry.large_chunk_height_chunks = 3U;
    manifest.store_id = epoch;
    manifest.schema = SingleBitsColumnSchema(8U);
    manifest.commit_owner = scope;
    return manifest;
}

void SaveTable(const Path& path, const StoreManifest& manifest) {
    std::filesystem::create_directories(path);
    Save(StoreManifestPath(path), SerializeStoreManifest(manifest));
}

Path WalPath(const Path& table, const StoreManifest& manifest, const ChunkCoord& coord) {
    return ChunkWalPath(table, Geometry(manifest.geometry, manifest.schema), coord);
}

Bytes WalHeader(const StoreManifest& manifest, const ChunkCoord& coord) {
    return BuildWalHeader(coord, manifest.store_id, manifest.features, manifest.geometry.dims);
}

Bytes GroupWal(const StoreManifest& manifest, const ChunkCoord& coord, const WalGroupRef& ref) {
    auto bytes = WalHeader(manifest, coord);
    WalFrameBuilder writer(&bytes, 1U, {}, {}, false, ref);
    const std::uint8_t value = 7U;
    writer.AppendSpan(0U, &value, 1U);
    (void)writer.Finish(12U, 34U);
    return bytes;
}

void SaveWal(const Path& path, const Bytes& bytes) {
    std::filesystem::create_directories(path.parent_path());
    Save(path, bytes);
}

struct Fixture {
    test::ScopedTempDir temporary{"chunkdb-group-wal-discovery"};
    Path root = std::filesystem::canonical(temporary.path());
    ProcessLock lock{root, ProcessLock::PinRootForArtifacts{}};

    void SelectActive(CommitGroupCoordinator& writer) const {
        const auto staged = writer.StageActivation();
        // The fixture selects a private candidate. Production supports only INACTIVE publication.
        Save(root / kOwnerFile, SerializeCommitOwnerRoot(staged.value));
        const auto selected = writer.AdmitSelection(staged.value);
        assert(selected.scan.uncertified.empty() && selected.scan.complete_bytes == kCommitJournalHeaderBytes);
    }
};

struct Discovered {
    std::vector<CommitGroupWalFrame> frames;
    std::vector<CommitGroupLiveWal> wals;
};

Discovered Discover(const CommitGroupCoordinator& owner) {
    Discovered result;
    owner.DiscoverLiveWals([&](const auto& frame) { result.frames.push_back(frame); },
        [&](const auto& wal) { result.wals.push_back(wal); });
    return result;
}

void ManagedCatalog() {
    Fixture f;
    DataDirManifest catalog;
    catalog.features.incompat |= kFeatureCommitGroups;
    catalog.data_dir_id = kCatalog.directory_id;
    catalog.commit_owner = kCatalog;
    Save(DataDirManifestPath(f.root), SerializeDataDirManifest(catalog));
    CommitGroupCoordinator writer(f.root, kCatalog, f.lock, false);
    (void)writer.InstallInactiveOwner();
    RejectWith("requires an ACTIVE owner", [&] { (void)Discover(writer); });
    f.SelectActive(writer);
    const CommitGroupCoordinator reader(f.root, kCatalog);
    RejectWith("requires the exclusive writer", [&] { (void)Discover(reader); });
    assert(Discover(writer).wals.empty());

    const auto alpha_path = f.root / "tables" / "alpha", beta_path = f.root / "tables" / "beta";
    const auto alpha = Table(kCatalog, StoreId{6U});
    const auto beta = Table(kCatalog, StoreId{7U}, 3U);
    SaveTable(alpha_path, alpha);
    SaveTable(beta_path, beta);

    // The journal is empty and there is no coordinate inventory. Two of the
    // three claimed members survive in different tables' canonical WALs.
    const ChunkCoord a{-21, 8}, b{9, -33, -4}, header_coord{5, 5}, torn_coord{-5, 6, 2};
    const auto first_path = WalPath(alpha_path, alpha, a), second_path = WalPath(beta_path, beta, b);
    const auto first = GroupWal(alpha, a, WalGroupRef{kGroup, 3U, 0U});
    const auto second = GroupWal(beta, b, WalGroupRef{kGroup, 3U, 2U});
    SaveWal(first_path, first);
    SaveWal(second_path, second);
    const auto header_path = WalPath(alpha_path, alpha, header_coord);
    const auto header = WalHeader(alpha, header_coord);
    SaveWal(header_path, header);
    const auto torn_path = WalPath(beta_path, beta, torn_coord);
    auto torn_header = WalHeader(beta, torn_coord);
    torn_header.resize(17U);
    SaveWal(torn_path, torn_header);
    auto temporary_wal = first_path;
    temporary_wal += ".tmp.test";
    Save(temporary_wal, Bytes{7U});
    const auto owner_bytes = LoadFile(f.root / kOwnerFile);

    const auto found = Discover(writer);
    assert(found.frames.size() == 2U && found.wals.size() == 4U);
    assert(found.frames[0].table_epoch == alpha.store_id && found.frames[0].coord == a && found.frames[0].dims == 2U);
    assert(found.frames[1].table_epoch == beta.store_id && found.frames[1].coord == b && found.frames[1].dims == 3U);
    assert(found.frames[0].group.member_ordinal == 0U && found.frames[1].group.member_ordinal == 2U);
    for (const auto& frame : found.frames) assert(frame.group.id == kGroup && frame.group.member_count == 3U);
    const auto find_wal = [&](const ChunkCoord& coord) -> const CommitGroupLiveWal& {
        const auto it = std::find_if(found.wals.begin(), found.wals.end(), [&](const auto& wal) { return wal.coord == coord; });
        assert(it != found.wals.end());
        return *it;
    };
    assert(find_wal(a).scan.complete_bytes == first.size() && find_wal(b).scan.complete_bytes == second.size());
    assert(find_wal(header_coord).scan.end == CommitGroupWalEnd::kComplete);
    assert(find_wal(header_coord).scan.complete_bytes == header.size());
    assert(find_wal(torn_coord).scan.end == CommitGroupWalEnd::kInterruptedCreation);
    assert(find_wal(torn_coord).scan.complete_bytes == 0U && find_wal(torn_coord).measured_bytes == torn_header.size());
    assert(!std::filesystem::exists(alpha_path / "chunkdb.index"));
    assert(!std::filesystem::exists(beta_path / "chunkdb.index"));

    const auto replacement = f.root / "alpha-replacement";
    const auto displaced = f.root / "alpha-displaced";
    Save(replacement, first);
    bool alpha_visited = false;
    RejectWith("native bindings or extents changed", [&] {
        writer.DiscoverLiveWals([&](const CommitGroupWalFrame& frame) {
            if (frame.table_epoch != beta.store_id) return;
            assert(alpha_visited);
            std::filesystem::rename(first_path, displaced);
            std::filesystem::rename(replacement, first_path);
        }, [&](const CommitGroupLiveWal& wal) {
            if (wal.table_epoch == alpha.store_id && wal.coord == a) alpha_visited = true;
        });
    });
    assert(LoadFile(first_path) == first && LoadFile(displaced) == first);
    const auto inventory = writer.DiscoverLiveWals([](const auto&) {}, [](const auto&) {});
    writer.ValidateLiveWalInventory(inventory);
    std::filesystem::remove(first_path);
    std::filesystem::rename(displaced, first_path);
    RejectWith("native bindings or extents changed", [&] { writer.ValidateLiveWalInventory(inventory); });

    auto duplicate = beta;
    duplicate.store_id = alpha.store_id;
    SaveTable(beta_path, duplicate);
    RejectWith("duplicate table epoch", [&] { (void)Discover(writer); });
    auto foreign = beta;
    foreign.commit_owner->owner_id[0] ^= 1U;
    SaveTable(beta_path, foreign);
    RejectWith("another commit owner scope", [&] { (void)Discover(writer); });
    SaveTable(beta_path, beta);
    auto pending = beta;
    pending.schema = WithPendingNarrowing(beta.schema, "bits", ColumnType{.kind = ColumnKind::kBits, .size = 4U});
    SaveTable(beta_path, pending);
    const auto pending_bytes = LoadFile(StoreManifestPath(beta_path));
    assert(ParseStoreManifest(pending_bytes).schema.pending.has_value());
    bool beta_visited = false;
    RejectWith("pending table schema", [&] {
        writer.DiscoverLiveWals([&](const CommitGroupWalFrame& frame) {
            if (frame.table_epoch == beta.store_id) beta_visited = true;
        }, [](const auto&) {});
    });
    assert(!beta_visited && LoadFile(StoreManifestPath(beta_path)) == pending_bytes);
    SaveTable(beta_path, beta);

    const auto missing_manifest = f.root / "tables" / "no-manifest";
    std::filesystem::create_directory(missing_manifest);
    RejectWith("missing table manifest", [&] { (void)Discover(writer); });
    std::filesystem::remove(missing_manifest);

    const auto swap = f.root / kTableSwapPendingFileName;
    Save(swap, {});
    RejectWith("pending swap", [&] { (void)Discover(writer); });
    std::filesystem::remove(swap);
    const auto parked = f.root / "tables" / ".chunkdb.swap.0000000000000001";
    std::filesystem::create_directory(parked);
    RejectWith("parked table", [&] { (void)Discover(writer); });
    std::filesystem::remove(parked);
    {
        test::ScopedDirectoryAlias alias(beta_path, f.root / "tables" / "redirected");
        RejectWith("redirected managed table directory", [&] { (void)Discover(writer); });
    }
    assert(LoadFile(f.root / kOwnerFile) == owner_bytes);
    assert(LoadFile(first_path) == first && LoadFile(second_path) == second);
    assert(LoadFile(header_path) == header && LoadFile(torn_path) == torn_header);
    assert(LoadFile(temporary_wal) == Bytes{7U});
}

void StandalonePlacement() {
    Fixture f;
    const auto table = Table(kStandalone, kStandalone.directory_id);
    SaveTable(f.root, table);
    CommitGroupCoordinator writer(f.root, kStandalone, f.lock, false);
    (void)writer.InstallInactiveOwner();
    f.SelectActive(writer);
    const ChunkCoord coord{-9, 11};
    const auto path = WalPath(f.root, table, coord);
    const auto bytes = GroupWal(table, coord, WalGroupRef{kGroup, 1U, 0U});
    SaveWal(path, bytes);
    const auto found = Discover(writer);
    assert(found.frames.size() == 1U && found.wals.size() == 1U);
    assert(found.frames[0].table_epoch == table.store_id && found.frames[0].coord == coord);

    const auto misplaced = f.root / "L_0_0" / path.filename();
    SaveWal(misplaced, bytes);
    RejectWith("wrong large-chunk directory", [&] { (void)Discover(writer); });
    std::filesystem::remove(misplaced);
    const auto malformed = path.parent_path() / "C_-09_11.wal";
    SaveWal(malformed, bytes);
    RejectWith("noncanonical live WAL name", [&] { (void)Discover(writer); });
    std::filesystem::remove(malformed);
    const auto outside = f.root / path.filename();
    SaveWal(outside, bytes);
    RejectWith("outside its large-chunk directory", [&] { (void)Discover(writer); });
    std::filesystem::remove(outside);
    {
        test::ScopedDirectoryAlias alias(path.parent_path(), f.root / "L_12_12");
        RejectWith("large-chunk entry is not a plain directory", [&] { (void)Discover(writer); });
    }
    {
        const auto directory_wal = WalPath(f.root, table, {-10, 10});
        std::filesystem::create_directories(directory_wal);
        RejectWith("live WAL is not a plain file", [&] { (void)Discover(writer); });
        std::filesystem::remove(directory_wal);
    }
    Save(path, GroupWal(table, {0, 0}, WalGroupRef{kGroup, 1U, 0U}));
    RejectWith("belongs to another chunk", [&] { (void)Discover(writer); });
    Save(path, bytes);

    RejectWith("WAL extent changed", [&] {
        writer.DiscoverLiveWals([&](const auto&) {
            std::ofstream output(path, std::ios::binary | std::ios::app);
            output.put('x');
            output.close();
            assert(output.good());
        }, [](const auto&) { assert(false); });
    });
    assert(LoadFile(path).size() == bytes.size() + 1U);
    Save(path, bytes);
#ifndef _WIN32
    const auto replacement = f.root / "wal-replacement";
    Save(replacement, bytes);
    RejectWith("path generation changed", [&] {
        writer.DiscoverLiveWals([&](const auto&) { std::filesystem::rename(replacement, path); },
            [](const auto&) { assert(false); });
    });
    assert(LoadFile(path) == bytes);
#endif
    const auto owner_path = f.root / kOwnerFile;
    const auto selected = LoadFile(owner_path);
    CommitOwnerRoot inactive;
    inactive.scope = kStandalone;
    RejectWith("canonical owner changed", [&] {
        writer.DiscoverLiveWals([&](const auto&) { Save(owner_path, SerializeCommitOwnerRoot(inactive)); },
            [](const auto&) {});
    });
    Save(owner_path, selected);
    assert(Discover(writer).wals.size() == 1U);
}
}  // namespace

int main() {
    ManagedCatalog();
    StandalonePlacement();
}
