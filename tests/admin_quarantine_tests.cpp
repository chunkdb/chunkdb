// chunkdb_admin quarantine (docs/BACKUP.md): a damaged chunk's files move
// into the table's .chunkdb.quarantine directory with a record, so the table
// opens without the chunk; crashes at each step leave a table a rerun
// finishes.

#include <algorithm>
#include <cassert>
#include <chrono>
#include <fstream>
#include <iostream>
#include <iterator>
#include <sstream>
#include <string>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "quarantine_record.hpp"
#include "store_manifest.hpp"
#include "table_swap_guard.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "verify.hpp"
#include "wal_archive.hpp"

namespace {
using namespace chunkdb;

bool Contains(const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; }

std::vector<char> Load(const std::filesystem::path& path) {
    std::ifstream input(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

// Flips one byte of an image, or of the first frame header of a WAL with a
// later frame, so neither is a crash tail.
void Damage(const std::filesystem::path& path) {
    auto bytes = Load(path);
    assert(!bytes.empty());
    std::size_t at = bytes.size() / 2U;
    if (path.extension() == ".wal") {
        const std::string magic = "FRM2";
        const auto frame = std::search(bytes.begin(), bytes.end(), magic.begin(), magic.end());
        assert(frame != bytes.end());
        at = static_cast<std::size_t>(frame - bytes.begin()) + 6U;
    }
    bytes[at] = static_cast<char>(bytes[at] ^ 0x5A);
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    assert(output);
}

int ExitCode(int status) {
#ifdef _WIN32
    return status;
#else
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
}

struct Fixture {
    std::string admin;
    test::ScopedTempDir directory{"chunkdb-admin-quarantine"};
    std::filesystem::path data = std::filesystem::canonical(directory.path()) / "data";
    std::filesystem::path table_dir = data / "tables" / "t";
    std::optional<Geometry> geometry;

    // With `shared` the table acknowledges writes through its shared
    // durability log.
    explicit Fixture(std::string executable, bool shared = false) : admin(std::move(executable)) {
        TableCatalog catalog(Config());
        GeometryConfig config;
        config.chunk_width_blocks = 2U; config.chunk_height_blocks = 2U; config.block_bits = 8U;
        auto options = catalog.default_options();
        if (shared) options.durability_mode = DurabilityMode::kFsyncWal;
        const auto table = catalog.Create("t", config, options);
        assert(((ReadStoreManifest(table_dir)->features.incompat & kFeatureSharedDurabilityLog) != 0U) == shared);
        (void)table->CreateFeedSlot("consumer");
        auto lease = table->Acquire();
        auto& store = lease->store();
        // Chunk (0,0): an image and a WAL of two frames; chunk (1,0): a WAL.
        store.SetBlockBits(0, 0, "00000001");
        store.CheckpointForTests(0, 0);
        store.SetBlockBits(1, 0, "00000010");
        store.SetBlockBits(0, 1, "00000011");
        store.SetBlockBits(2, 0, "00000100");
        store.WalBarrier();
        geometry.emplace(store.geometry());
    }
    [[nodiscard]] CatalogConfig Config() const {
        CatalogConfig config;
        config.data_dir = data;
        return config;
    }
    [[nodiscard]] std::filesystem::path File(std::int64_t x, std::int64_t y, bool wal) const {
        return wal ? ChunkWalPath(table_dir, *geometry, {x, y}) : ChunkDataPath(table_dir, *geometry, {x, y});
    }
    int Run(const std::string& args, std::string* output) const {
        const auto log = directory.path() / "admin.log";
        std::string command = "\"" + admin + "\" --data-dir \"" + data.string() + "\" " + args + " > \"" + log.string() + "\" 2>&1";
#ifdef _WIN32
        command = "\"" + command + "\"";
#endif
        const int status = std::system(command.c_str());
        const auto bytes = Load(log);
        output->assign(bytes.begin(), bytes.end());
        return ExitCode(status);
    }
    // Whether the tool exits with `status`; prints its output otherwise.
    [[nodiscard]] bool Exits(int status, const std::string& args, std::string* output) const {
        const int actual = Run(args, output);
        if (actual != status) std::cerr << args << ": exit " << actual << " instead of " << status << "\n" << *output;
        return actual == status;
    }
    [[nodiscard]] std::vector<std::filesystem::path> Entries() const {
        std::vector<std::filesystem::path> entries;
        const auto root = table_dir / kQuarantineDirName;
        if (!std::filesystem::exists(root)) return entries;
        for (const auto& entry : std::filesystem::directory_iterator(root)) entries.push_back(entry.path());
        return entries;
    }
    [[nodiscard]] bool Opens() const {
        try { TableCatalog catalog(Config()); return true; }
        catch (const std::exception&) { return false; }
    }
    [[nodiscard]] std::string Block(std::int64_t x, std::int64_t y) const {
        TableCatalog catalog(Config());
        auto lease = catalog.Require("t")->Acquire();
        return lease->store().ReadBlockBits(x, y).value_or("");
    }
};

// A damaged image keeps the table from opening; quarantine sets the chunk
// aside, records it and marks slots and their partitions, and the table
// serves without the chunk.
void QuarantinesDamagedImage(const std::string& admin, bool shared) {
    Fixture f(admin, shared);
    StoreId epoch{};
    {
        TableCatalog catalog(f.Config());
        const auto table = catalog.Require("t");
        epoch = table->store_id();
        (void)table->CreateFeedSlot("workers", false, {}, std::nullopt, false, 2U);
        (void)table->CreateFeedSlot("partly_marked", false, {}, std::nullopt, false, 2U);
    }
    auto before = ReadFeedSlotRecords(f.table_dir, epoch, 2U).value();
    // A slot can already have its summary mark while one partition has cleared it.
    auto& partly_marked = before.slots.at(2U);
    assert(partly_marked.name == "partly_marked" && partly_marked.partitions.size() == 2U);
    partly_marked.resync = true;
    partly_marked.partitions[0].resync = true;
    WriteFeedSlotRecords(f.table_dir, before);
    Damage(f.File(0, 0, false));
    assert(!f.Opens());
    std::string output;
    assert(f.Exits(0, "quarantine --table t --chunk 0 0", &output));
    assert(Contains(output, "quarantined chunk 0 0 of table t in tables/t/.chunkdb.quarantine/C_0_0."));
    assert(Contains(output, "C_0_0.wal C_0_0.chk (chunk_image_invalid)") && Contains(output, "3 slots start their next watch"));
    assert(!std::filesystem::exists(f.File(0, 0, false)) && !std::filesystem::exists(f.File(0, 0, true)));
    const auto entries = f.Entries();
    assert(entries.size() == 1U);
    const auto record = ParseQuarantineRecord(LoadFile(entries[0] / std::string(kQuarantineRecordName)));
    assert(record.coord.x == 0 && record.coord.y == 0 && record.files.size() == 2U);
    for (const auto& file : record.files) {
        const auto kept = LoadFile(entries[0] / file.name);
        assert(kept.size() == file.size && Crc32(kept) == file.crc32);
    }
    std::ostringstream findings;
    assert(VerifyDataDirectory(f.data, findings).errors == 0U);
    assert(Contains(findings.str(), "chunk_quarantined"));
    const auto slots = ReadFeedSlotRecords(f.table_dir, record.table_epoch, 2U);
    assert(slots && slots->slots.size() == before.slots.size());
    for (std::size_t i = 0U; i < before.slots.size(); ++i) {
        const auto& old = before.slots[i];
        const auto& marked = slots->slots[i];
        assert(marked.name == old.name && marked.resync && marked.written == old.written);
        assert(marked.partitions.size() == old.partitions.size());
        for (std::size_t p = 0U; p < old.partitions.size(); ++p)
            assert(marked.partitions[p].resync && marked.partitions[p].written == old.partitions[p].written);
    }
    // The table opens: the quarantined chunk is absent, the others serve.
    assert(f.Block(0, 0).empty() && f.Block(0, 1).empty());
    assert(f.Block(2, 0) == "00000100");
    // The chunk takes new writes again.
    {
        TableCatalog catalog(f.Config());
        auto lease = catalog.Require("t")->Acquire();
        lease->store().SetBlockBits(0, 0, "00001000");
    }
    assert(f.Block(0, 0) == "00001000");
}

// The machine stopped with acknowledged writes in the shared log that never
// reached one native WAL, and one image is damaged. Quarantine settles the
// log first: the other chunk keeps its write, and the quarantined chunk does
// not come back from the log.
#ifndef _WIN32
void SettlesSharedRedo(const std::string& admin) {
    Fixture f(admin, true);
    const auto crashed = f.directory.path() / "crashed";
    const auto native_bytes = std::filesystem::file_size(f.File(1, 0, true));
    {
        TableCatalog catalog(f.Config());
        const auto table = catalog.Require("t");
        // Without a slot nothing writes in the background during the copy,
        // except the heartbeat in the lock directory.
        table->DropFeedSlot("consumer");
        auto lease = table->Acquire();
        lease->store().SetBlockBits(1, 1, "00001001");
        lease->store().SetBlockBits(3, 0, "00001010");
        std::filesystem::create_directory(crashed);
        for (const auto& entry : std::filesystem::directory_iterator(f.data))
            if (entry.path().filename() != ".chunkdb.lock")
                std::filesystem::copy(entry.path(), crashed / entry.path().filename(),
                    std::filesystem::copy_options::recursive);
    }
    std::filesystem::remove_all(f.data);
    std::filesystem::rename(crashed, f.data);
    std::filesystem::resize_file(f.File(1, 0, true), native_bytes);
    Damage(f.File(0, 0, false));
    std::string output;
    assert(f.Exits(0, "quarantine --table t --chunk 0 0", &output) && Contains(output, "chunk_image_invalid"));
    assert(std::filesystem::file_size(f.File(1, 0, true)) > native_bytes);
    std::ostringstream findings;
    const auto errors = VerifyDataDirectory(f.data, findings).errors;
    if (errors != 0U) std::cerr << findings.str();
    assert(errors == 0U);
    assert(f.Block(0, 0).empty() && f.Block(1, 1).empty());
    assert(f.Block(2, 0) == "00000100" && f.Block(3, 0) == "00001010");
}
#endif

// Settling leaves another chunk's damaged last frame to the writer start,
// since it can be an acknowledged write.
void KeepsDamagedTailOfAnotherChunk(const std::string& admin) {
    Fixture f(admin, true);
    Damage(f.File(0, 0, false));
    assert(!f.Opens());
    Damage(f.File(1, 0, true));
    const auto wal = Load(f.File(1, 0, true));
    std::string output;
    (void)f.Run("quarantine --table t --chunk 0 0", &output);
    if (!Contains(output, "quarantined chunk 0 0")) std::cerr << output;
    assert(Contains(output, "quarantined chunk 0 0") && Load(f.File(1, 0, true)) == wal);
}

// Two damaged WALs under a shared log are quarantined one after the other,
// also after a failed start.
void QuarantinesTwoDamagedSharedWals(const std::string& admin) {
    Fixture f(admin, true);
    {
        TableCatalog catalog(f.Config());
        auto lease = catalog.Require("t")->Acquire();
        lease->store().SetBlockBits(4, 0, "00000101");
        lease->store().SetBlockBits(5, 0, "00000110");
    }
    Damage(f.File(0, 0, true));
    Damage(f.File(2, 0, true));
    assert(!f.Opens());
    std::string output;
    // The remaining damage is reported with exit status 1.
    assert(f.Exits(1, "quarantine --table t --chunk 0 0", &output));
    assert(Contains(output, "quarantined chunk 0 0") && Contains(output, "the table still has"));
    assert(std::filesystem::exists(f.File(2, 0, true)) && !f.Opens());
    assert(f.Exits(0, "quarantine --table t --chunk 2 0", &output) && Contains(output, "quarantined chunk 2 0"));
    assert(f.Opens() && f.Block(0, 0).empty() && f.Block(4, 0).empty() && f.Block(2, 0) == "00000100");
}

// Refusals: sound files without --force, a missing chunk, table or
// dimension, a running server, and invalid usage.
void Refusals(const std::string& admin) {
    Fixture f(admin);
    std::string output;
    assert(f.Exits(1, "quarantine --table t --chunk 1 0", &output) && Contains(output, "give --force"));
    assert(std::filesystem::exists(f.File(1, 0, true)) && f.Entries().empty());
    assert(f.Exits(1, "quarantine --table t --chunk 5 5", &output) && Contains(output, "has no image or WAL"));
    assert(f.Exits(1, "quarantine --table u --chunk 1 0", &output) && Contains(output, "has no table u"));
    assert(f.Exits(1, "quarantine --table t --chunk 1 0 0", &output) && Contains(output, "has 2 dimensions"));
    assert(f.Exits(2, "quarantine --table t --chunk 1", &output) && Contains(output, "Usage"));
    assert(f.Exits(2, "quarantine --chunk 1 0", &output));
    assert(f.Exits(2, "rebuild-version-clock --table t", &output));
    {
        TableCatalog running(f.Config());
        assert(f.Exits(1, "quarantine --table t --chunk 1 0 --force", &output));
        assert(std::filesystem::exists(f.File(1, 0, true)));
    }
    assert(f.Exits(0, "quarantine --table t --chunk 1 0 --force", &output) && Contains(output, "quarantined chunk 1 0"));
    assert(!Contains(output, "(") && f.Entries().size() == 1U);
    assert(f.Block(2, 0).empty() && f.Block(0, 0) == "00000001");
}

void RefusesPendingSwapAndFollower(const std::string& admin) {
    Fixture f(admin);
    std::string output;
    const auto pending = f.data / kTableSwapPendingFileName;
    {
        std::ofstream marker(pending, std::ios::binary);
        marker.put('x');
        assert(marker);
    }
    assert(f.Exits(1, "quarantine --table t --chunk 1 0 --force", &output) && Contains(output, "pending swap"));
    assert(std::filesystem::exists(f.File(1, 0, true)) && f.Entries().empty());
    assert(std::filesystem::remove(pending));
    {
        TableCatalog catalog(f.Config());
        GeometryConfig geometry;
        geometry.chunk_width_blocks = 2U;
        geometry.chunk_height_blocks = 2U;
        geometry.block_bits = 8U;
        const auto follower = [&] {
            return TableDefinition{.geometry = geometry, .options = catalog.default_options(), .schema = std::nullopt,
                .follower_epoch = StoreId{1U}};
        };
        (void)catalog.Create("replica", follower);
    }
    assert(f.Exits(1, "quarantine --table replica --chunk 0 0 --force", &output) && Contains(output, "follower"));
}

// A crash at each step leaves a table that opens or keeps the chunk whole,
// and running the command again finishes the quarantine.
void Crashes(const std::string& admin, bool shared) {
    for (const auto* point : {"BEFORE_RECORD", "AFTER_RECORD", "AFTER_REMOVE"}) {
        Fixture f(admin, shared);
        // A damaged WAL over a sound image: without its WAL the chunk is the
        // image's older state.
        Damage(f.File(0, 0, true));
        assert(!f.Opens());
        std::string output;
        const auto failpoint = "CHUNKDB_FAILPOINT_CRASH_QUARANTINE_" + std::string(point) + "_ONCE";
        {
            txn_test::ScopedEnv crash(failpoint.c_str(), "1");
            assert(f.Exits(86, "quarantine --table t --chunk 0 0", &output));
        }
        const bool removed_wal = std::string_view(point) == "AFTER_REMOVE";
        assert(std::filesystem::exists(f.File(0, 0, true)) != removed_wal);
        assert(std::filesystem::exists(f.File(0, 0, false)));
        assert(f.Opens() == removed_wal);
        std::ostringstream interrupted;
        (void)VerifyDataDirectory(f.data, interrupted);
        assert(Contains(interrupted.str(), "quarantine_interrupted"));
        if (removed_wal) assert(f.Block(0, 0) == "00000001");
        assert(f.Exits(0, "quarantine --table t --chunk 0 0", &output));
        assert(Contains(output, std::string_view(point) == "BEFORE_RECORD" ? "quarantined chunk" : "finished quarantine of chunk"));
        assert(f.Entries().size() == 1U);
        assert(!std::filesystem::exists(f.File(0, 0, true)) && !std::filesystem::exists(f.File(0, 0, false)));
        assert(f.Opens() && f.Block(0, 0).empty() && f.Block(2, 0) == "00000100");
        std::ostringstream finished;
        (void)VerifyDataDirectory(f.data, finished);
        assert(!Contains(finished.str(), "quarantine_interrupted"));
        // A run after a finished one changes nothing.
        assert(f.Exits(0, "quarantine --table t --chunk 0 0", &output) && Contains(output, "is already quarantined in"));
        assert(f.Entries().size() == 1U);
    }
}

void RefusesResumeWithoutSavedFile(const std::string& admin) {
    Fixture f(admin);
    const auto live_wal = f.File(0, 0, true);
    const auto live_image = f.File(0, 0, false);
    Damage(live_wal);
    std::string output;
    constexpr auto command = "quarantine --table t --chunk 0 0";
    {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_QUARANTINE_AFTER_RECORD_ONCE", "1");
        assert(f.Exits(86, command, &output));
    }
    const auto entries = f.Entries();
    assert(entries.size() == 1U);
    const auto saved_wal = entries.front() / live_wal.filename();
    assert(std::filesystem::remove(saved_wal));
    assert(f.Exits(1, command, &output) && Contains(output, "quarantined copy is missing"));
    assert(std::filesystem::exists(live_wal) && std::filesystem::exists(live_image));
    assert(std::filesystem::copy_file(live_wal, saved_wal));
    Damage(saved_wal);
    assert(f.Exits(1, command, &output) && Contains(output, "quarantined copy differs from its record"));
    assert(std::filesystem::exists(live_wal) && std::filesystem::exists(live_image));
}

void QuarantineEndsArchiveChain(const std::string& admin) {
    Fixture f(admin);
    auto config = f.Config();
    config.wal_archive.directory = f.directory.path() / "archive";
    config.wal_archive.interval = std::chrono::hours(24);
    {
        TableCatalog catalog(config);
        catalog.RunArchivePass();
        assert(catalog.ArchiveStatus()->last_seal_ms != 0U);
    }
    const auto staging = f.data / kWalArchiveStagingName;
    assert(std::filesystem::is_regular_file(staging / kWalArchiveChainName));
    std::string output;
    assert(f.Exits(0, "quarantine --table t --chunk 0 0 --force", &output));
    assert(!std::filesystem::exists(staging));
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: chunkdb_admin_quarantine_test <chunkdb_admin>\n";
        return 2;
    }
    const std::string admin = std::filesystem::absolute(argv[1]).string();
    for (const bool shared : {false, true}) {
        QuarantinesDamagedImage(admin, shared);
        Crashes(admin, shared);
    }
#ifndef _WIN32
    SettlesSharedRedo(admin);
#endif
    KeepsDamagedTailOfAnotherChunk(admin);
    QuarantinesTwoDamagedSharedWals(admin);
    Refusals(admin);
    RefusesPendingSwapAndFollower(admin);
    RefusesResumeWithoutSavedFile(admin);
    QuarantineEndsArchiveChain(admin);
    std::cout << "admin_quarantine tests passed\n";
    return 0;
}
