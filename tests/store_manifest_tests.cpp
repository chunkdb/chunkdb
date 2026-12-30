// Table manifest (`table.manifest`): a table (store) directory records its
// geometry and options when it is created, and a store refuses to open it with
// any other geometry instead of reading existing data as zeros and mixing new
// writes into it. The server and chunkdb_verify work on a data directory whose
// `default` table is such a store.
//
// argv[1] is the chunkdb_server binary and argv[2] the chunkdb_verify binary;
// both are run as child processes to check the command-line behavior.

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <aclapi.h>
#else
#include <sys/wait.h>
#endif

#include "backup.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "catalog_test_utils.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"

namespace {

using chunkdb::test::ScopedTempDir;

const chunkdb::GeometryConfig kDefaultGeometry{
    .large_chunk_width_chunks = 8,
    .large_chunk_height_chunks = 8,
    .chunk_width_blocks = 16,
    .chunk_height_blocks = 16,
    .block_bits = 16,
};

chunkdb::StoreConfig Config(
    const std::filesystem::path& data_dir,
    chunkdb::GeometryConfig geometry = kDefaultGeometry) {
    chunkdb::StoreConfig config;
    config.geometry = geometry;
    config.data_dir = data_dir;
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    return config;
}

chunkdb::StoreConfig ReadOnly(chunkdb::StoreConfig config) {
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    return config;
}

// Creates a data directory whose default table has `geometry`, runs `write`
// on that table, and returns the table directory.
std::filesystem::path CreateDataDir(
    const std::filesystem::path& data_dir,
    chunkdb::GeometryConfig geometry = kDefaultGeometry,
    const std::function<void(chunkdb::ChunkStore&)>& write = {},
    std::size_t checkpoint_update_interval = 256) {
    auto config = Config(data_dir, geometry);
    config.checkpoint_update_interval = checkpoint_update_interval;
    chunkdb::TableCatalog catalog(chunkdb::CatalogConfigFromStoreConfig(config));
    (void)chunkdb::test::CreateBitsTable(catalog, config.geometry);
    if (write) {
        auto lease = *catalog.Find("default")->Acquire();
        write(lease.store());
    }
    return data_dir / "tables" / "default";
}

std::vector<std::uint8_t> ReadBytes(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    assert(in);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

void WriteBytes(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    assert(out);
    out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    assert(out);
}

std::string ReadText(const std::filesystem::path& path) {
    const auto bytes = ReadBytes(path);
    return std::string(bytes.begin(), bytes.end());
}

// Every entry under `root` with the bytes of every file, so a test can show
// that a refused open left the directory exactly as it was.
std::map<std::string, std::vector<std::uint8_t>> Tree(const std::filesystem::path& root) {
    std::map<std::string, std::vector<std::uint8_t>> tree;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
        const auto relative = std::filesystem::relative(entry.path(), root).generic_string();
        tree[relative] = entry.is_regular_file() ? ReadBytes(entry.path())
                                                 : std::vector<std::uint8_t>{'<', 'd', '>'};
    }
    return tree;
}

// Runs `open` and returns the message it throws; fails the test if it does
// not throw.
std::string ExpectRefused(const std::function<void()>& open) {
    try {
        open();
    } catch (const std::exception& e) {
        return e.what();
    }
    assert(false && "the store opened but should have been refused");
    return {};
}

bool Contains(const std::string& text, const std::string& part) {
    return text.find(part) != std::string::npos;
}

std::vector<std::uint8_t> WithCrc(std::vector<std::uint8_t> bytes) {
    const std::size_t crc_offset = bytes.size() - 4U;
    const auto crc = chunkdb::Crc32(bytes.data(), crc_offset);
    for (std::size_t i = 0; i < 4U; ++i) {
        bytes[crc_offset + i] = static_cast<std::uint8_t>((crc >> (8U * i)) & 0xFFU);
    }
    return bytes;
}

// Keep owned fields valid while bypassing writer checks for damaged-reader fixtures.
std::vector<std::uint8_t> WithRawOptions(chunkdb::StoreManifest manifest,
                                       const std::vector<std::uint8_t>& raw) {
    manifest.options.clear();
    auto bytes = chunkdb::SerializeStoreManifest(manifest);
    const auto size = chunkdb::ReadLe32(bytes, 64U) + raw.size();
    bytes.insert(bytes.begin() + 68U, raw.begin(), raw.end());
    for (unsigned i = 0U; i < 4U; ++i)
        bytes[64U + i] = static_cast<std::uint8_t>(size >> (8U * i));
    return WithCrc(std::move(bytes));
}

int ExitCode(int status) {
#ifdef _WIN32
    return status;
#else
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
}

// Runs `executable args` with stdout and stderr captured; returns the exit
// code and stores the output in `*output`.
int Run(
    const std::string& executable,
    const std::string& args,
    const std::filesystem::path& output_path,
    std::string* output) {
    std::string command =
        "\"" + executable + "\" " + args + " > \"" + output_path.string() + "\" 2>&1";
#ifdef _WIN32
    // cmd strips the outermost quote pair of the whole line.
    command = "\"" + command + "\"";
#endif
    const int status = std::system(command.c_str());
    *output = ReadText(output_path);
    return ExitCode(status);
}

void TestNewStoreRecordsGeometryAndId() {
    ScopedTempDir dir("chunkdb-manifest-new");
    const auto data_dir = dir.path() / "data";
    const chunkdb::GeometryConfig geometry{
        .large_chunk_width_chunks = 2,
        .large_chunk_height_chunks = 3,
        .chunk_width_blocks = 4,
        .chunk_height_blocks = 5,
        .block_bits = 7,
    };
    chunkdb::StoreId first_id{};
    {
        chunkdb::ChunkStore store(Config(data_dir, geometry));
        first_id = store.store_id();
        store.SetBlockBits(3, 4, "1010101");
    }
    const auto bytes = ReadBytes(chunkdb::StoreManifestPath(data_dir));
    const auto manifest = chunkdb::ParseStoreManifest(bytes);
    assert(chunkdb::SameGeometry(manifest.geometry, geometry));
    assert(manifest.features.incompat == chunkdb::kTableBaselineFeatures.incompat &&
           manifest.features.ro_compat == 0U && manifest.features.compat == 0U);
    std::vector<std::string_view> enabled;
    for (const auto& feature : chunkdb::kFeatureRegistry)
        if ((manifest.features.incompat & feature.incompat) != 0U) enabled.push_back(feature.name);
    assert(enabled == (std::vector<std::string_view>{
        "feed_slots", "table_lineage", "slot_filters", "chunk_model", "commit_groups",
        "messages", "slot_partitions", "write_tags"}));
    // Every option is recorded, as the store was opened with it.
    const auto config = Config(data_dir, geometry);
    assert(manifest.options == chunkdb::EncodeTableOptions(chunkdb::TableOptions{
                                   .durability_mode = config.durability_mode,
                                   .checkpoint_update_interval = config.checkpoint_update_interval,
                                   .checkpoint_wal_bytes = config.checkpoint_wal_bytes,
                                   .wal_group_commit_updates = config.wal_group_commit_updates,
                                   .checkpoint_compression = config.checkpoint_compression,
                               }));
    assert(manifest.options.size() == 58U);
    // A table created with a block width is one column bits(block_bits).
    assert(manifest.schema == chunkdb::SingleBitsColumnSchema(7));
    assert(manifest.commit_owner && manifest.commit_owner->role == chunkdb::CommitOwnerRole::kStandalone);
    assert(bytes.size() == chunkdb::kStoreManifestMinSize + manifest.options.size() +
                               chunkdb::EncodeTableSchema(manifest.schema).size() +
                               chunkdb::EncodeChunkSchema(*manifest.chunk_schema).size() + 44U);
    const auto options = chunkdb::DecodeTableOptions(manifest.options);
    assert(options.durability_mode == chunkdb::DurabilityMode::kFsyncWal);
    assert(options.checkpoint_update_interval == config.checkpoint_update_interval);
    assert(manifest.store_id == first_id);
    assert(manifest.store_id != chunkdb::StoreId{});

    {
        chunkdb::ChunkStore reopened(Config(data_dir, geometry));
        assert(reopened.store_id() == first_id);
        assert(reopened.GetBlockBits(3, 4) == "1010101");
    }
    // The manifest is never rewritten.
    assert(ReadBytes(chunkdb::StoreManifestPath(data_dir)) == bytes);

    ScopedTempDir other("chunkdb-manifest-new-other");
    chunkdb::ChunkStore second(Config(other.path(), geometry));
    assert(second.store_id() != first_id);
}

void TestGeometryMismatchRefusedWithoutChanges() {
    ScopedTempDir dir("chunkdb-manifest-mismatch");
    {
        chunkdb::ChunkStore store(Config(dir.path()));
        store.SetBlockBits(100, 5, "1111000011110000");
        store.SetBlockBits(300, 5, "1010101010101010");
    }
    const auto before = Tree(dir.path());

    struct Change {
        const char* field;
        std::function<void(chunkdb::GeometryConfig*)> apply;
    };
    const std::vector<Change> changes = {
        {"large_chunk_width 4 (stored 8)",
         [](chunkdb::GeometryConfig* g) { g->large_chunk_width_chunks = 4; }},
        {"large_chunk_height 4 (stored 8)",
         [](chunkdb::GeometryConfig* g) { g->large_chunk_height_chunks = 4; }},
        {"chunk_width 32 (stored 16)",
         [](chunkdb::GeometryConfig* g) { g->chunk_width_blocks = 32; }},
        {"chunk_height 8 (stored 16)",
         [](chunkdb::GeometryConfig* g) { g->chunk_height_blocks = 8; }},
        {"block_bits 32 (stored 16)", [](chunkdb::GeometryConfig* g) { g->block_bits = 32; }},
    };
    for (const auto& change : changes) {
        auto geometry = kDefaultGeometry;
        change.apply(&geometry);
        for (const bool read_only : {false, true}) {
            auto config = Config(dir.path(), geometry);
            if (read_only) {
                config = ReadOnly(config);
            }
            const auto message = ExpectRefused([&] { chunkdb::ChunkStore store(config); });
            assert(Contains(message, change.field));
            assert(Contains(message, "stored geometry is " +
                                         chunkdb::DescribeGeometry(kDefaultGeometry)));
            assert(Tree(dir.path()) == before);
        }
    }

    // Several differing fields are all named.
    auto geometry = kDefaultGeometry;
    geometry.block_bits = 32;
    geometry.large_chunk_width_chunks = 4;
    const auto message =
        ExpectRefused([&] { chunkdb::ChunkStore store(Config(dir.path(), geometry)); });
    assert(Contains(message, "large_chunk_width 4 (stored 8)"));
    assert(Contains(message, "block_bits 32 (stored 16)"));
    assert(Tree(dir.path()) == before);

    chunkdb::ChunkStore store(Config(dir.path()));
    assert(store.GetBlockBits(100, 5) == "1111000011110000");
    assert(store.GetBlockBits(300, 5) == "1010101010101010");
}

void TestOmittedFieldsUseStoredGeometry() {
    ScopedTempDir dir("chunkdb-manifest-adopt");
    const chunkdb::GeometryConfig stored{
        .large_chunk_width_chunks = 4,
        .large_chunk_height_chunks = 4,
        .chunk_width_blocks = 8,
        .chunk_height_blocks = 8,
        .block_bits = 32,
    };
    const std::string bits(32, '1');
    {
        chunkdb::ChunkStore store(Config(dir.path(), stored));
        store.SetBlockBits(-9, 17, bits);
    }

    // No fields given: the request's geometry values are ignored.
    auto config = Config(dir.path(), kDefaultGeometry);
    config.geometry_fields = 0;
    {
        chunkdb::ChunkStore store(config);
        assert(chunkdb::SameGeometry(store.geometry().config(), stored));
        assert(store.GetBlockBits(-9, 17) == bits);
    }
    {
        chunkdb::ChunkStore reader(ReadOnly(config));
        assert(chunkdb::SameGeometry(reader.geometry().config(), stored));
        assert(reader.GetBlockBits(-9, 17) == bits);
    }

    // A given field must match; the others are still taken from the store.
    config.geometry_fields = chunkdb::kGeometryBlockBits;
    config.geometry.block_bits = 32;
    {
        chunkdb::ChunkStore store(config);
        assert(chunkdb::SameGeometry(store.geometry().config(), stored));
    }
    config.geometry.block_bits = 16;
    const auto message = ExpectRefused([&] { chunkdb::ChunkStore store(config); });
    assert(Contains(message, "block_bits 16 (stored 32)"));
    assert(!Contains(message, "large_chunk_width 8"));
}

void TestDamagedManifestRefused() {
    ScopedTempDir dir("chunkdb-manifest-damaged");
    { chunkdb::ChunkStore store(Config(dir.path())); }
    const auto manifest_path = chunkdb::StoreManifestPath(dir.path());
    const auto good = ReadBytes(manifest_path);

    struct Damage {
        const char* name;
        std::vector<std::uint8_t> bytes;
        const char* reason;
    };
    // Field offsets: version 4, reserved 6, flags 8..20, dimensions 20,
    // geometry 24..48 (chunk_height 40..44), store id 48..64, options size 64,
    // options, block schema size/body, chunk schema size/body, final CRC.
    std::vector<Damage> damages;
    damages.push_back({"truncated", {good.begin(), good.begin() + 63}, "size is 63 bytes"});
    damages.push_back({"cut", {good.begin(), good.end() - 1}, "checksum mismatch"});
    {
        auto bytes = good;
        bytes.insert(bytes.end() - 4, 0);  // one byte the options size does not cover
        damages.push_back({"extended", WithCrc(bytes), "schema size"});
    }
    {
        auto bytes = good;
        bytes[0] = 'X';
        damages.push_back({"magic", WithCrc(bytes), "bad magic"});
    }
    {
        auto bytes = good;
        bytes[48] ^= 0x01U;  // a store id byte, CRC left stale
        damages.push_back({"crc", bytes, "checksum mismatch"});
    }
    {
        auto bytes = good;
        bytes[4] = 6;
        damages.push_back({"version", WithCrc(bytes), "unsupported manifest version 6"});
    }
    {
        // The #38 manifest layout, written by development builds.
        auto bytes = good;
        bytes[4] = 1;
        bytes.resize(46);
        damages.push_back({"version 1", bytes, "written in an earlier format"});
    }
    {
        // The manifest before typed columns, written by development builds.
        auto bytes = good;
        bytes[4] = 2;
        damages.push_back({"version 2", WithCrc(bytes), "written in an earlier format"});
    }
    {
        // The manifest before text and bytes columns, written by development
        // builds.
        auto bytes = good;
        bytes[4] = 3;
        damages.push_back({"version 3", WithCrc(bytes), "written in an earlier format"});
    }
    {
        auto bytes = good;
        bytes[4] = 4;
        damages.push_back({"version 4", WithCrc(bytes), "written in an earlier format"});
    }
    {
        auto bytes = good;
        bytes[6] = 1;
        damages.push_back({"reserved", WithCrc(bytes), "reserved field is not zero"});
    }
    {
        auto bytes = good;
        for (std::size_t i = 40; i < 44; ++i) {
            bytes[i] = 0;  // chunk_height = 0
        }
        damages.push_back({"geometry", WithCrc(bytes), "invalid geometry"});
    }
    {
        auto bytes = good;
        for (std::size_t i = 48; i < 64; ++i) {
            bytes[i] = 0;
        }
        damages.push_back({"store id", WithCrc(bytes), "store id is zero"});
    }
    {
        // An option entry of a type no feature in the flags explains.
        damages.push_back({"option", WithRawOptions(chunkdb::ParseStoreManifest(good), {99, 0, 1, 0, 0xAB}),
            "unknown option type 99"});
    }
    {
        // Its declared length also exceeds the immutable owner-scope options.
        damages.push_back({"option length", WithRawOptions(chunkdb::ParseStoreManifest(good),
            {99, 0, 0xFF, 0xFF, 0xAB}), "overruns"});
    }
    // Malformed known options.
    const auto with_options = [&](std::vector<std::uint8_t> options) {
        return WithRawOptions(chunkdb::ParseStoreManifest(good), options);
    };
    damages.push_back({"durability", with_options({1, 0, 1, 0, 9}), "unknown durability mode 9"});
    damages.push_back(
        {"compression", with_options({5, 0, 1, 0, 2}), "unknown checkpoint compression 2"});
    damages.push_back(
        {"repeated", with_options({1, 0, 1, 0, 0, 1, 0, 1, 0, 1}), "option 1 appears twice"});
    damages.push_back({"u64 length", with_options({2, 0, 1, 0, 5}), "option 2 has length 1"});
    damages.push_back(
        {"zero", with_options({3, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0}), "option 3 has value 0"});
    damages.push_back(
        {"var limit", with_options({6, 0, 8, 0, 12, 0, 0, 0, 0, 0, 0, 0}), "var_max_chunk_bytes must be between 13"});
    damages.push_back({"retired option 7", with_options({7, 0, 8, 0, 1, 0, 0, 0, 0, 0, 0, 0}), "unknown option type 7"});
    {
        auto bytes = good;
        bytes.resize(chunkdb::kStoreManifestMaxSize + 1U, 0);
        damages.push_back({"oversized", bytes, "more than 1048576"});
    }
    {
        // A schema area whose column count is zero: the schema starts after
        // the options and its size, with version (8) and next id (4) first.
        auto bytes = good;
        const auto manifest = chunkdb::ParseStoreManifest(good);
        const std::size_t schema_at = 68U + chunkdb::ReadLe32(good, 64U) + 4U;
        for (std::size_t i = schema_at + 12U; i < schema_at + 16U; ++i) {
            bytes[i] = 0;
        }
        bytes.resize(schema_at + 16U);
        const auto schema_size = static_cast<std::uint32_t>(16U);
        for (std::size_t i = 0; i < 4U; ++i) {
            bytes[schema_at - 4U + i] = static_cast<std::uint8_t>((schema_size >> (8U * i)) & 0xFFU);
        }
        const auto chunks = chunkdb::EncodeChunkSchema(*manifest.chunk_schema);
        chunkdb::WriteLe32(bytes, static_cast<std::uint32_t>(chunks.size()));
        bytes.insert(bytes.end(), chunks.begin(), chunks.end());
        bytes.resize(bytes.size() + 4U);
        damages.push_back({"schema", WithCrc(bytes), "invalid schema: a table needs at least one column"});
    }

    for (const auto& damage : damages) {
        WriteBytes(manifest_path, damage.bytes);
        const auto before = Tree(dir.path());
        for (const bool read_only : {false, true}) {
            auto config = Config(dir.path());
            config.geometry_fields = 0;
            if (read_only) {
                config = ReadOnly(config);
            }
            const auto message = ExpectRefused([&] { chunkdb::ChunkStore store(config); });
            if (Contains(damage.reason, "written in an earlier format"))
                assert(Contains(message, "recreate the data directory"));
            else
                assert(Contains(message, "table manifest"));
            assert(Contains(message, damage.reason));
            assert(Tree(dir.path()) == before);
        }
    }

    // A manifest that is not a regular file.
    std::filesystem::remove(manifest_path);
    std::filesystem::create_directory(manifest_path);
    const auto message =
        ExpectRefused([&] { chunkdb::ChunkStore store(Config(dir.path())); });
    assert(Contains(message, "not a regular file"));
}

std::string ServerArgs(const std::filesystem::path& data_dir);

// Rewrites the manifest of an existing store with other feature flags and
// options, as a newer build that uses those features would have written it.
void RewriteManifest(
    const std::filesystem::path& data_dir,
    chunkdb::FeatureFlags features,
    std::vector<std::uint8_t> options = {}) {
    const auto path = chunkdb::StoreManifestPath(data_dir);
    auto manifest = chunkdb::ParseStoreManifest(ReadBytes(path));
    manifest.features = features;
    manifest.options = std::move(options);
    WriteBytes(path, chunkdb::SerializeStoreManifest(manifest));
}

// An unknown incompat bit refuses every open, an unknown ro_compat bit
// refuses writing but allows reading, an unknown compat bit is ignored.
void TestUnknownFeatureFlags(const std::string& server, const std::string& verify) {
    const chunkdb::FeatureFlags incompat{.incompat = 1U << 30U, .ro_compat = 0, .compat = 0};
    const chunkdb::FeatureFlags ro_compat{.incompat = 0, .ro_compat = 1U << 3U, .compat = 0};
    const chunkdb::FeatureFlags compat{.incompat = 0, .ro_compat = 0, .compat = 1U << 9U};
    // An option owned by the unknown feature: skipped, not corruption.
    const std::vector<std::uint8_t> foreign_option = {99, 0, 2, 0, 0xAB, 0xCD};

    ScopedTempDir dir("chunkdb-manifest-features");
    const auto data_dir = dir.path() / "data";
    const auto table_dir = CreateDataDir(data_dir, kDefaultGeometry, [](chunkdb::ChunkStore& store) {
        store.SetBlockBits(5, 5, "1100110011001100");
    });
    const auto baseline = chunkdb::ParseStoreManifest(ReadBytes(chunkdb::StoreManifestPath(table_dir)));
    auto extended_options = baseline.options;
    extended_options.insert(extended_options.end(), foreign_option.begin(), foreign_option.end());
    const auto catalog_config = chunkdb::CatalogConfigFromStoreConfig(Config(data_dir));
    const auto log = dir.path() / "child.log";
    std::string output;

    RewriteManifest(table_dir, chunkdb::UnionFeatures(baseline.features, incompat), extended_options);
    auto before = Tree(data_dir);
    const auto expect_unchanged = [&](bool writable) {
        auto after = Tree(data_dir);
        // A writer acquires the lock before checking table features. It can
        // replace the retained diagnostic record even when the open is refused.
        if (writable) {
            constexpr auto kWriterMetadata = ".chunkdb.lock/writer.meta";
            before.at(kWriterMetadata) = after.at(kWriterMetadata);
        }
        assert(after == before);
    };
    for (const bool read_only : {false, true}) {
        auto config = catalog_config;
        if (read_only) {
            config.access_mode = chunkdb::AccessMode::kReadOnly;
        }
        const auto message = ExpectRefused([&] { chunkdb::test::OwnedTableStore store(config, "default"); });
        assert(Contains(message, "does not support (unknown incompat=0x40000000"));
        expect_unchanged(!read_only);
    }
    assert(Run(verify, "--data-dir \"" + data_dir.string() + "\"", log, &output) == 1);
    assert(Contains(output, "VERIFY error manifest_unknown_features"));

    RewriteManifest(table_dir, chunkdb::UnionFeatures(baseline.features, ro_compat), extended_options);
    before = Tree(data_dir);
    {
        const auto message =
            ExpectRefused([&] { chunkdb::test::OwnedTableStore store(catalog_config, "default"); });
        assert(Contains(message, "can only be opened read-only"));
        assert(Contains(message, "ro_compat=0x8"));
        expect_unchanged(true);
    }
    {
        auto read_only = catalog_config; read_only.access_mode = chunkdb::AccessMode::kReadOnly;
        chunkdb::test::OwnedTableStore reader(read_only, "default");
        assert(reader.store().features().ro_compat == ro_compat.ro_compat);
        try {
            assert(reader.store().GetBlockBits(5, 5) == "1100110011001100");
        } catch (const std::exception& error) {
            std::fprintf(stderr, "unknown-feature read rejected: %s\n", error.what());
            throw;
        }
    }
    expect_unchanged(false);
    // The server always opens read-write.
    assert(Run(server, ServerArgs(data_dir), log, &output) != 0);
    assert(Contains(output, "table 'default'"));
    assert(Contains(output, "can only be opened read-only"));
    assert(!Contains(output, "store initialized"));
    expect_unchanged(true);
    assert(Run(verify, "--data-dir \"" + data_dir.string() + "\"", log, &output) == 1);
    assert(Contains(output, "VERIFY warning manifest_unknown_features"));
    assert(Contains(output, " errors=0"));

    RewriteManifest(table_dir, chunkdb::UnionFeatures(baseline.features, compat), extended_options);
    {
        chunkdb::test::OwnedTableStore store(catalog_config, "default");
        assert(store.store().features().compat == compat.compat);
        assert(store.store().GetBlockBits(5, 5) == "1100110011001100");
        store.store().SetBlockBits(6, 6, "0011001100110011");
    }
    {
        chunkdb::test::OwnedTableStore reopened(catalog_config, "default");
        assert(reopened.store().GetBlockBits(6, 6) == "0011001100110011");
    }
}

void TestDirectoryWithoutManifestRefused() {
    // An initialized store whose manifest was lost: its data is never
    // reinterpreted with whatever geometry the next start requests.
    {
        ScopedTempDir dir("chunkdb-manifest-lost");
        {
            chunkdb::ChunkStore store(Config(dir.path()));
            store.SetBlockBits(0, 0, "1111000011110000");
        }
        std::filesystem::remove(chunkdb::StoreManifestPath(dir.path()));
        const auto before = Tree(dir.path());
        for (const bool read_only : {false, true}) {
            auto config = Config(dir.path());
            if (read_only) {
                config = ReadOnly(config);
            }
            const auto message = ExpectRefused([&] { chunkdb::ChunkStore store(config); });
            assert(Contains(message, read_only ? "has no table.manifest" :
                "fresh owner namespace contains other owned state"));
            assert(Tree(dir.path()) == before);
        }
    }
    // Chunk data written by an older build (no manifest, chunk directories).
    {
        ScopedTempDir dir("chunkdb-manifest-legacy");
        std::filesystem::create_directories(dir.path() / "L_0_0");
        WriteBytes(dir.path() / "L_0_0" / "C_0_0.wal", {1, 2, 3});
        const auto before = Tree(dir.path());
        const auto message =
            ExpectRefused([&] { chunkdb::ChunkStore store(Config(dir.path())); });
        assert(Contains(message, "found 'L_0_0'"));
        assert(Contains(message, "not a table of this chunkdb build"));
        assert(Tree(dir.path()) == before);
    }
    // Bookkeeping of an older store counts as chunkdb data too.
    for (const char* name : {"chunkdb.version", ".chunkdb.initialized", "chunkdb.snapshot"}) {
        ScopedTempDir dir("chunkdb-manifest-legacy-bookkeeping");
        WriteBytes(dir.path() / name, {1});
        const auto before = Tree(dir.path());
        const auto message =
            ExpectRefused([&] { chunkdb::ChunkStore store(Config(dir.path())); });
        assert(Contains(message, std::string("found '") + name + "'"));
        assert(Tree(dir.path()) == before);
    }
    // Entries chunkdb never creates (a volume root's lost+found, desktop
    // metadata) do not keep a new store from being created, and stay as is.
    {
        ScopedTempDir dir("chunkdb-manifest-foreign");
        std::filesystem::create_directories(dir.path() / "lost+found");
        WriteBytes(dir.path() / ".DS_Store", {'h', 'i'});
        WriteBytes(dir.path() / "L_notes", {'x'});
        {
            chunkdb::ChunkStore store(Config(dir.path()));
            store.SetBlockBits(0, 0, "1111000011110000");
        }
        assert(ReadBytes(dir.path() / ".DS_Store") == (std::vector<std::uint8_t>{'h', 'i'}));
        assert(ReadBytes(dir.path() / "L_notes") == (std::vector<std::uint8_t>{'x'}));
        assert(std::filesystem::is_directory(dir.path() / "lost+found"));
        chunkdb::ChunkStore reopened(Config(dir.path()));
        assert(reopened.GetBlockBits(0, 0) == "1111000011110000");
    }
    // Read-only mode never initializes a store.
    {
        ScopedTempDir dir("chunkdb-manifest-read-only-empty");
        const auto message =
            ExpectRefused([&] { chunkdb::ChunkStore store(ReadOnly(Config(dir.path()))); });
        assert(Contains(message, "has no table.manifest"));
        assert(std::filesystem::is_empty(dir.path()));
        const auto missing = dir.path() / "missing";
        (void)ExpectRefused([&] { chunkdb::ChunkStore store(ReadOnly(Config(missing))); });
        assert(!std::filesystem::exists(missing));
    }
}

void TestUndecidedCreationTemporaryRefused() {
    // A manifest temporary that no checked creation decision owns, as an
    // initialization without one can leave: opening refuses, and neither
    // a writer nor a reader removes it to start over.
    ScopedTempDir dir("chunkdb-manifest-interrupted");
    std::filesystem::create_directories(dir.path() / ".chunkdb.lock");
    const auto stale_tmp = dir.path() / "table.manifest.tmp.2147483000.1.2.3";
    WriteBytes(
        stale_tmp,
        chunkdb::SerializeStoreManifest(
            {.features = {.incompat = chunkdb::kFeatureChunkModel}, .geometry = kDefaultGeometry, .store_id = chunkdb::NewStoreId(),
             .options = {}, .schema = chunkdb::SingleBitsColumnSchema(kDefaultGeometry.block_bits)}));

    auto geometry = kDefaultGeometry;
    geometry.block_bits = 9;
    // Only the writer lock may add its own artifacts.
    const auto owned = [&] {
        auto tree = Tree(dir.path());
        std::erase_if(tree, [](const auto& entry) { return entry.first.starts_with(".chunkdb.lock"); });
        return tree;
    };
    const auto before = owned();
    const auto message = ExpectRefused([&] { chunkdb::ChunkStore store(Config(dir.path(), geometry)); });
    assert(Contains(message, "creation temporary has no checked decision"));
    assert(owned() == before);
    (void)ExpectRefused([&] { chunkdb::ChunkStore store(ReadOnly(Config(dir.path(), geometry))); });
    assert(owned() == before);
    assert(!chunkdb::ReadStoreManifest(dir.path()));

    ScopedTempDir catalog_dir("chunkdb-catalog-manifest-interrupted");
    const auto catalog_temp = catalog_dir.path() / "chunkdb.manifest.tmp.2147483000.1.2.3";
    WriteBytes(catalog_temp, {1U, 2U, 3U});
    chunkdb::CatalogConfig catalog_config;
    catalog_config.data_dir = catalog_dir.path();
    const auto catalog_error = ExpectRefused([&] { chunkdb::TableCatalog catalog(catalog_config); });
    assert(Contains(catalog_error, "creation temporary has no checked decision"));
    assert(ReadBytes(catalog_temp) == (std::vector<std::uint8_t>{1U, 2U, 3U}));
    assert(!chunkdb::ReadDataDirManifest(catalog_dir.path()));
}

// A store at a volume root shares it with `lost+found`, which ext4 creates
// readable only by root. Nothing in the store may read or descend into it:
// not opening, not the full-directory barrier sync that runs when change
// tracking overflows, and not chunkdb_verify.
int TestStoreBesideUnreadableForeignDirectory(const std::string& verify) {
    ScopedTempDir dir("chunkdb-manifest-volume-root");
    const auto data_dir = dir.path() / "data";
    const auto foreign = data_dir / "lost+found";
    std::filesystem::create_directories(foreign / "inner");
#ifdef _WIN32
    // Like mode 000, this DACL leaves the attributes readable and denies
    // enumeration. The owner can still change it back.
    struct RestoreAccess {
        std::wstring name;
        PACL original = nullptr;
        PSECURITY_DESCRIPTOR descriptor = nullptr;
        ~RestoreAccess() {
            if (!descriptor) return;
            assert(SetNamedSecurityInfoW(name.data(), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION | UNPROTECTED_DACL_SECURITY_INFORMATION,
                nullptr, nullptr, original, nullptr) == ERROR_SUCCESS);
            LocalFree(descriptor);
        }
    } restore{foreign.wstring()};
    if (GetNamedSecurityInfoW(restore.name.data(), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION,
            nullptr, nullptr, &restore.original, nullptr, &restore.descriptor) != ERROR_SUCCESS) return 77;
    alignas(DWORD) unsigned char everyone[SECURITY_MAX_SID_SIZE]{};
    DWORD sid_size = sizeof(everyone);
    assert(CreateWellKnownSid(WinWorldSid, nullptr, everyone, &sid_size));
    alignas(ACL) unsigned char acl_bytes[256]{};
    auto* const acl = reinterpret_cast<PACL>(acl_bytes);
    assert(InitializeAcl(acl, sizeof(acl_bytes), ACL_REVISION));
    assert(AddAccessAllowedAce(acl, ACL_REVISION, FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE, everyone));
    if (SetNamedSecurityInfoW(restore.name.data(), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            nullptr, nullptr, acl, nullptr) != ERROR_SUCCESS) return 77;
#else
    struct RestoreAccess {
        std::filesystem::path path;
        std::filesystem::perms original;
        ~RestoreAccess() {
            std::error_code error;
            std::filesystem::permissions(path, original, error);
            assert(!error);
        }
    } restore{foreign, std::filesystem::status(foreign).permissions()};
    std::filesystem::permissions(foreign, std::filesystem::perms::none);
#endif
    std::error_code probe;
    (void)std::filesystem::directory_iterator(foreign, probe);
    if (!probe) return 77;  // A privileged test process may still enumerate it.
    assert(probe == std::errc::permission_denied);
    {
        auto config = Config(data_dir);
        config.durability_mode = chunkdb::DurabilityMode::kRelaxed;
        chunkdb::TableCatalog catalog(chunkdb::CatalogConfigFromStoreConfig(config));
        (void)chunkdb::test::CreateBitsTable(catalog, config.geometry);
        auto lease = *catalog.Find("default")->Acquire();
        lease.store().SetBlockBits(0, 0, "1111000011110000");
        lease.store().ForceUnsyncedOverflowForTests();
        catalog.WalBarrier();
    }
    {
        chunkdb::TableCatalog catalog(chunkdb::CatalogConfigFromStoreConfig(Config(data_dir)));
        auto lease = *catalog.Find("default")->Acquire();
        assert(lease.store().GetBlockBits(0, 0) == "1111000011110000");
    }
    std::string output;
    assert(Run(verify, "--data-dir \"" + data_dir.string() + "\"", dir.path() / "verify.log",
               &output) == 0);
    assert(Contains(output, "VERIFY info foreign_entry"));
    assert(Contains(output, " errors=0"));
    return 0;
}

// A crash while the version clock, its marker, the snapshot-generation
// record, a conditional intent or the writer's heartbeat was being replaced
// leaves a temp file of a
// process that is gone. The next writer removes them; a read-only store
// leaves them alone.
void TestInterruptedRecordReplacementsAreRemoved() {
    ScopedTempDir dir("chunkdb-manifest-record-tmp");
    {
        chunkdb::ChunkStore store(Config(dir.path(), kDefaultGeometry));
        store.SetBlockBits(0, 0, "1010101010101010");
    }
    std::filesystem::create_directories(dir.path() / ".chunkdb.intents");
    const std::vector<std::filesystem::path> stale = {
        dir.path() / "chunkdb.version.tmp.2147483000.1.2.3",
        dir.path() / ".chunkdb.initialized.tmp.2147483000.1.2.3",
        dir.path() / "chunkdb.snapshot.tmp.2147483000.1.2.3",
        dir.path() / ".chunkdb.intents" / "L_0_0__C_0_0.wal.rollback.tmp.2147483000.1.2.3",
        dir.path() / ".chunkdb.lock" / "writer.meta.tmp.2147483000.1.2.3",
    };
    for (const auto& path : stale) {
        WriteBytes(path, std::vector<std::uint8_t>{1, 2, 3});
    }
    {
        auto read_only = Config(dir.path(), kDefaultGeometry);
        read_only.access_mode = chunkdb::AccessMode::kReadOnly;
        chunkdb::ChunkStore store(read_only);
        assert(store.GetBlockBits(0, 0) == "1010101010101010");
    }
    for (const auto& path : stale) {
        assert(std::filesystem::exists(path));
    }
    {
        chunkdb::ChunkStore store(Config(dir.path(), kDefaultGeometry));
        assert(store.GetBlockBits(0, 0) == "1010101010101010");
    }
    for (const auto& path : stale) {
        assert(!std::filesystem::exists(path));
    }
}

// The data-directory manifest's version_floor option round-trips; a wrong
// length or a second entry is damage.
void TestDataDirVersionFloorOption() {
    chunkdb::DataDirManifest manifest{.features = {.incompat = chunkdb::kFeatureChunkModel}, .data_dir_id = chunkdb::NewStoreId(), .options = {}};
    assert(chunkdb::DataDirVersionFloor(manifest) == 0U);
    chunkdb::SetDataDirVersionFloor(&manifest, 16385);
    chunkdb::SetDataDirVersionFloor(&manifest, 32769);
    const auto parsed = chunkdb::ParseDataDirManifest(chunkdb::SerializeDataDirManifest(manifest));
    assert(chunkdb::DataDirVersionFloor(parsed) == 32769U);
    const std::vector<std::uint8_t> entry = {1, 0, 8, 0, 1, 0, 0, 0, 0, 0, 0, 0};
    for (const auto& options : {std::vector<std::uint8_t>{1, 0, 4, 0, 1, 0, 0, 0},
                                [&] { auto twice = entry; twice.insert(twice.end(), entry.begin(), entry.end()); return twice; }()}) {
        manifest.options = options;
        bool refused = false;
        try {
            (void)chunkdb::ParseDataDirManifest(chunkdb::SerializeDataDirManifest(manifest));
        } catch (const std::exception&) {
            refused = true;
        }
        assert(refused);
    }
}

chunkdb::ReplicationOrigin TestOrigin() {
    chunkdb::ReplicationOrigin origin{.position = {0x0102030405060708U, 0x1112131415161718U}};
    for (std::size_t i = 0; i < origin.group.size(); ++i) origin.group[i] = static_cast<std::uint8_t>(0x20U + i);
    for (std::size_t i = 0; i < origin.genesis.size(); ++i) {
        origin.genesis[i] = static_cast<std::uint8_t>(0x40U + i);
        origin.prefix[i] = static_cast<std::uint8_t>(0x80U + i);
    }
    return origin;
}

// The replication origin has a fixed layout that may only grow at its end.
void TestDataDirReplicationOriginOption() {
    chunkdb::DataDirManifest manifest{.features = {.incompat = chunkdb::kFeatureChunkModel}, .data_dir_id = chunkdb::NewStoreId(), .options = {}};
    assert(!chunkdb::DataDirReplicationOrigin(manifest));
    const auto origin = TestOrigin();
    auto earlier = origin;
    earlier.position = {};  // a copy from before the first entry
    chunkdb::SetDataDirReplicationOrigin(&manifest, earlier);
    assert(chunkdb::DataDirReplicationOrigin(chunkdb::ParseDataDirManifest(chunkdb::SerializeDataDirManifest(manifest))) == earlier);
    chunkdb::SetDataDirReplicationOrigin(&manifest, origin);

    std::vector<std::uint8_t> entry{4, 0, 100, 0, 1, 0, 0, 0};
    entry.insert(entry.end(), origin.group.begin(), origin.group.end());
    entry.insert(entry.end(), origin.genesis.begin(), origin.genesis.end());
    const std::vector<std::uint8_t> position{8, 7, 6, 5, 4, 3, 2, 1, 0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11};
    entry.insert(entry.end(), position.begin(), position.end());
    entry.insert(entry.end(), origin.prefix.begin(), origin.prefix.end());
    assert(entry.size() == 104U);
    assert(manifest.options == entry);

    // Neither option replaces the other.
    chunkdb::SetDataDirVersionFloor(&manifest, 16385);
    chunkdb::SetDataDirReplicationOrigin(&manifest, origin);
    chunkdb::SetDataDirVersionFloor(&manifest, 32769);
    const auto parsed = chunkdb::ParseDataDirManifest(chunkdb::SerializeDataDirManifest(manifest));
    assert(chunkdb::DataDirReplicationOrigin(parsed) == origin && chunkdb::DataDirVersionFloor(parsed) == 32769U);

    // A longer value of the same format keeps its unknown end.
    auto longer = entry;
    longer[2] = 103;
    longer.insert(longer.end(), {7, 8, 9});
    manifest.options = longer;
    const auto extended = chunkdb::ParseDataDirManifest(chunkdb::SerializeDataDirManifest(manifest));
    assert(chunkdb::DataDirReplicationOrigin(extended) == origin && extended.options == longer);

    const auto refuse = [&](const std::vector<std::uint8_t>& options, const std::string& reason) {
        manifest.options = options;
        const auto bytes = chunkdb::SerializeDataDirManifest(manifest);
        const auto message = ExpectRefused([&] { (void)chunkdb::ParseDataDirManifest(bytes); });
        assert(Contains(message, reason));
    };
    const auto with = [&](std::size_t first, std::size_t count, std::uint8_t value) {
        auto changed = entry;
        std::fill_n(changed.begin() + static_cast<std::ptrdiff_t>(first), count, value);
        return changed;
    };
    auto shorter = entry;
    shorter[2] = 99;
    shorter.pop_back();
    refuse(shorter, "replication origin has length 99");
    refuse({4, 0, 0, 0}, "replication origin has length 0");
    auto twice = entry;
    twice.insert(twice.end(), entry.begin(), entry.end());
    refuse(twice, "replication origin appears twice");
    refuse(with(4U, 1U, 2U), "unsupported replication origin format 2");
    refuse({4, 0, 4, 0, 2, 0, 0, 0}, "unsupported replication origin format 2");
    refuse(with(6U, 1U, 1U), "reserved field is not zero");
    refuse(with(8U, 16U, 0U), "zero group ID");
    refuse(with(56U, 8U, 0U), "only one of term and index");
    refuse(with(64U, 8U, 0U), "only one of term and index");
    manifest.options.clear();
    (void)ExpectRefused([&] { chunkdb::SetDataDirReplicationOrigin(&manifest, chunkdb::ReplicationOrigin{}); });
    assert(manifest.options.empty());
}

// The standalone form has nothing of the group but the recorded origin.
void TestStandaloneManifest() {
    chunkdb::DataDirManifest manifest{.features = chunkdb::kDefaultFeatures, .data_dir_id = chunkdb::NewStoreId(), .options = {}};
    manifest.commit_owner = chunkdb::CommitOwnerScope{manifest.data_dir_id, chunkdb::NewStoreId(), chunkdb::CommitOwnerRole::kCatalog};
    chunkdb::SetDataDirVersionFloor(&manifest, 16385);
    chunkdb::SetDataDirReplicationOrigin(&manifest, TestOrigin());
    const auto standalone = chunkdb::SerializeDataDirManifest(manifest);
    assert(chunkdb::SerializeDataDirManifest(chunkdb::StandaloneManifest(manifest)) == standalone);

    auto member = manifest;
    member.features.incompat |= chunkdb::kFeatureQuorumFailover;
    chunkdb::ReplicationMembership membership;
    membership.group = chunkdb::NewStoreId();
    membership.genesis = TestOrigin().genesis;
    membership.identity = chunkdb::NewStoreId();
    membership.local_member = "a";
    membership.endpoint = "chunks://a.test:4242/";
    member.replication_membership = membership;
    // Both or neither.
    (void)ExpectRefused([&] { (void)chunkdb::SerializeDataDirManifest(member); });
    chunkdb::ReplicationTermVote state;
    state.term = 7U;
    state.voted_for = chunkdb::NewStoreId();
    member.replication_term_vote = state;
    const auto stored = chunkdb::SerializeDataDirManifest(member);
    member = chunkdb::ParseDataDirManifest(stored);
    assert(member.replication_membership == membership && member.replication_term_vote == state);
    assert(chunkdb::SerializeDataDirManifest(chunkdb::StandaloneManifest(member)) == standalone);
    // A new vote changes no length, so it always fits.
    member.replication_term_vote = chunkdb::ReplicationTermVote{8U, {}};
    assert(chunkdb::SerializeDataDirManifest(member).size() == stored.size());
}

// A directory with an origin is an ordinary one. Manifest rewrites, a backup
// and its restore keep the origin.
void TestReplicationOriginIsKept(const std::string& verify) {
    ScopedTempDir dir("chunkdb-manifest-origin");
    const auto root = std::filesystem::canonical(dir.path());
    const auto data_dir = root / "data", backup = root / "backup", restored = root / "restored";
    (void)CreateDataDir(data_dir);
    const auto origin = TestOrigin();
    auto manifest = chunkdb::ReadDataDirManifest(data_dir).value();
    chunkdb::SetDataDirReplicationOrigin(&manifest, origin);
    WriteBytes(chunkdb::DataDirManifestPath(data_dir), chunkdb::SerializeDataDirManifest(manifest));
    {
        chunkdb::TableCatalog catalog(chunkdb::CatalogConfigFromStoreConfig(Config(data_dir)));
        (void)catalog.Create("scratch", kDefaultGeometry, catalog.default_options());
        {
            auto lease = *catalog.Find("scratch")->Acquire();
            lease.store().SetBlockBits(3, 4, "1010101010101010");
        }
        catalog.Drop("scratch");
        (void)catalog.BackupTo(backup, chunkdb::BackupOptions{});
    }
    chunkdb::RestoreBackup(backup, restored);
    const auto log = root / "verify.log";
    std::string output;
    for (const auto& path : {data_dir, backup, restored}) {
        const auto kept = chunkdb::ReadDataDirManifest(path).value();
        assert(chunkdb::DataDirReplicationOrigin(kept) == origin);
        assert(chunkdb::DataDirVersionFloor(kept) != 0U);  // the drop rewrote the manifest
        assert(Run(verify, "--data-dir \"" + path.string() + "\"", log, &output) == 0);
        assert(Contains(output, " errors=0"));
    }
    {
        chunkdb::TableCatalog opened(chunkdb::CatalogConfigFromStoreConfig(Config(restored)));
        assert(opened.Find("default"));
    }

    auto damaged = chunkdb::ReadDataDirManifest(restored).value();
    damaged.options.insert(damaged.options.end(), {4, 0, 4, 0, 2, 0, 0, 0});
    WriteBytes(chunkdb::DataDirManifestPath(restored), chunkdb::SerializeDataDirManifest(damaged));
    assert(Run(verify, "--data-dir \"" + restored.string() + "\"", log, &output) == 1);
    assert(Contains(output, "VERIFY error data_dir_manifest_invalid"));
    assert(Contains(output, "replication origin appears twice"));
}

void TestPublishNewFileNeverReplaces() {
    ScopedTempDir dir("chunkdb-manifest-publish");
    const auto target = dir.path() / "chunkdb.manifest";
    assert(chunkdb::PublishNewFile(target, {1, 2, 3}));
    assert(ReadBytes(target) == (std::vector<std::uint8_t>{1, 2, 3}));
    assert(!chunkdb::PublishNewFile(target, {4, 5, 6}));
    assert(ReadBytes(target) == (std::vector<std::uint8_t>{1, 2, 3}));
    std::size_t entries = 0;
    for (const auto& entry : std::filesystem::directory_iterator(dir.path())) {
        (void)entry;
        ++entries;
    }
    assert(entries == 1U);  // no temporary file is left behind
}

// Server arguments that end the run right after the store is opened: TLS
// with a certificate that does not exist (or a build without TLS) makes
// creating the network server fail, with no network access involved.
std::string ServerArgs(const std::filesystem::path& data_dir) {
    const auto missing = data_dir.string() + "-missing.pem";
    return "--auth none --listen-uri chunks://127.0.0.1:4242/ --tls-cert \"" + missing +
           "\" --tls-key \"" + missing + "\" --data-dir \"" + data_dir.string() + "\"";
}

// Steps 2 and 4 of the reported defect, through the server binary.
void TestServerUsesStoredTableGeometry(const std::string& server) {
    ScopedTempDir dir("chunkdb-manifest-server");
    for (const auto bits : {16U, 32U}) {
        auto geometry = kDefaultGeometry;
        geometry.block_bits = bits;
        geometry.large_chunk_width_chunks = bits == 16U ? 8U : 4U;
        const auto data_dir = dir.path() / std::to_string(bits);
        (void)CreateDataDir(data_dir, geometry);
        std::string output;
        // Opening uses each table's manifest; the missing TLS credentials
        // terminate this process after storage initialization.
        assert(Run(server, ServerArgs(data_dir), dir.path() / "server.log", &output) != 0);
        assert(Contains(output, "store initialized"));
        assert(Contains(output, chunkdb::DescribeGeometry(geometry)));
    }
}

void TestVerifyUsesManifestGeometry(const std::string& verify) {
    ScopedTempDir dir("chunkdb-manifest-verify");
    const auto data_dir = dir.path() / "data";
    // Not the default geometry: before the manifest, verify needed it passed
    // as flags and reported every artifact as invalid without them.
    const chunkdb::GeometryConfig geometry{
        .large_chunk_width_chunks = 2,
        .large_chunk_height_chunks = 2,
        .chunk_width_blocks = 4,
        .chunk_height_blocks = 4,
        .block_bits = 5,
    };
    const auto table_dir = CreateDataDir(
        data_dir, geometry,
        [](chunkdb::ChunkStore& store) {
            for (std::int64_t i = 0; i < 20; ++i) {
                store.SetBlockBits(i * 3, -i * 5, "10011");
            }
        },
        /*checkpoint_update_interval=*/2);
    const auto log = dir.path() / "verify.log";
    const std::string args = "--data-dir \"" + data_dir.string() + "\"";
    std::string output;

    assert(Run(verify, args, log, &output) == 0);
    assert(Contains(output, "SUMMARY checked="));
    assert(Contains(output, " errors=0"));

    // Geometry flags are gone: the manifest is the only source.
    assert(Run(verify, args + " --block-bits 5", log, &output) == 2);

    const auto manifest_path = chunkdb::StoreManifestPath(table_dir);
    const auto good = ReadBytes(manifest_path);
    auto damaged = good;
    damaged[30] ^= 0xFFU;
    WriteBytes(manifest_path, damaged);
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "VERIFY error manifest_invalid"));
    assert(Contains(output, "checksum mismatch"));

    std::filesystem::remove(manifest_path);
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "VERIFY error manifest_missing"));
    WriteBytes(manifest_path, good);
    assert(Run(verify, args, log, &output) == 0);

    // The data-directory manifest is checked first; without a usable one no
    // table is checked.
    const auto root_manifest = chunkdb::DataDirManifestPath(data_dir);
    const auto root_good = ReadBytes(root_manifest);
    auto root_damaged = root_good;
    root_damaged[10] ^= 0x01U;
    WriteBytes(root_manifest, root_damaged);
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "VERIFY error data_dir_manifest_invalid"));
    assert(Contains(output, "checksum mismatch"));
    assert(Contains(output, "SUMMARY checked=2 warnings=0 errors=1"));
    assert(Contains(output, "tables were not checked"));
    std::filesystem::remove(root_manifest);
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "VERIFY error data_dir_manifest_missing"));
    // A former single-store layout must be recreated.
    WriteBytes(root_manifest, good);
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "written in an earlier format"));
    assert(Contains(output, "recreate the data directory"));
    WriteBytes(root_manifest, root_good);

    // Leftovers of interrupted table operations and store state outside a
    // table are reported.
    std::filesystem::create_directories(data_dir / ".chunkdb.staging" / "terrain.0123");
    std::filesystem::create_directories(data_dir / ".chunkdb.dropped" / "old.4567");
    std::filesystem::create_directories(data_dir / "L_0_0");
    WriteBytes(data_dir / "tables" / "notes.txt", {'x'});
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "VERIFY warning interrupted_table_create"));
    assert(Contains(output, "VERIFY warning interrupted_table_drop"));
    assert(Contains(output, "VERIFY warning unexpected_entry"));
    assert(Contains(output, "VERIFY info foreign_entry"));
    assert(Contains(output, " errors=0"));
}

void TestVerifyStandaloneOwner(const std::string& verify) {
    ScopedTempDir dir("chunkdb-manifest-verify-standalone");
    const auto data_dir = dir.path() / "store";
    auto config = Config(data_dir);
    config.background_maintenance = false;
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "1010101010101010");
        store.CheckpointForTests(0, 0);
    }
    const auto log = dir.path() / "verify.log";
    const auto args = "--data-dir \"" + data_dir.string() + "\" --features";
    std::string output;
    assert(Run(verify, args, log, &output) == 0);
    assert(Contains(output, "commit_groups") && Contains(output, " errors=0"));
    assert(Contains(output, "messages,slot_partitions,write_tags]"));

    const auto index_path = data_dir / "chunkdb.index";
    auto index = ReadBytes(index_path);
    index.front() ^= 1U;
    WriteBytes(index_path, index);
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "coordinate_index_invalid"));

    const auto owner_path = data_dir / "chunkdb.groups.owner";
    assert(std::filesystem::remove(owner_path));
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "VERIFY error group_owner_missing") && !Contains(output, "coordinate_index_invalid"));
    chunkdb::CommitOwnerRoot owner;
    owner.scope = *chunkdb::ReadStoreManifest(data_dir)->commit_owner;
    owner.generation = 2U;
    const auto bytes = chunkdb::SerializeCommitOwnerRoot(owner);
    WriteBytes(owner_path, {bytes.begin(), bytes.end()});
    assert(Run(verify, args, log, &output) == 1);
    assert(Contains(output, "VERIFY error group_owner_invalid") && !Contains(output, "coordinate_index_invalid"));
}

}  // namespace

// A table with columns: verify sizes its chunks from the recorded schema.
void TestVerifyTypedTable(const std::string& verify) {
    ScopedTempDir dir("chunkdb-manifest-verify-typed");
    const auto data_dir = dir.path() / "data";
    const auto column = [](std::uint32_t id, const char* name, chunkdb::ColumnKind kind, std::uint32_t size) {
        chunkdb::Column result;
        result.id = id;
        result.name = name;
        result.type = chunkdb::ColumnType{.kind = kind, .size = size};
        return result;
    };
    auto temp = column(2, "temp", chunkdb::ColumnKind::kSigned, 8);
    temp.nullable = true;
    const chunkdb::TableSchema schema{
        .version = 1,
        .next_column_id = 4,
        .columns = {column(1, "id", chunkdb::ColumnKind::kUnsigned, 10), temp,
                    column(3, "height", chunkdb::ColumnKind::kFloat32, 32)},
    };
    auto geometry = kDefaultGeometry;
    geometry.block_bits = chunkdb::FixedBitsPerBlock(schema);
    {
        chunkdb::CatalogConfig config;
        config.data_dir = data_dir;
        chunkdb::TableCatalog catalog(config);
        chunkdb::TableOptions options;
        options.checkpoint_update_interval = 2;
        auto lease = *catalog.Create("world", geometry, options, schema)->Acquire();
        for (std::int64_t i = 0; i < 20; ++i) {
            lease.store().SetBlock(i * 3, -i * 5, {{"id", static_cast<std::uint64_t>(i)}, {"height", 0.5F}});
        }
    }
    assert(std::filesystem::exists(data_dir / "tables" / "world"));
    const auto log = dir.path() / "verify.log";
    std::string output;
    assert(Run(verify, "--data-dir \"" + data_dir.string() + "\"", log, &output) == 0);
    assert(Contains(output, " errors=0"));
}

void TestLineageManifestCodec() {
    const auto epoch = chunkdb::NewStoreId();
    const auto parent = chunkdb::NewStoreId();
    assert(parent != epoch);
    chunkdb::StoreManifest manifest{
        .features = {.incompat = chunkdb::kFeatureTableLineage | chunkdb::kFeatureChunkModel},
        .geometry = kDefaultGeometry, .store_id = epoch,
        .options = chunkdb::EncodeTableOptions({}),
        .schema = chunkdb::SingleBitsColumnSchema(kDefaultGeometry.block_bits),
        .lineage = chunkdb::TableLineage{parent, 0U}};
    const auto original_options = manifest.options;
    for (const auto revision : {std::uint64_t{0}, UINT64_MAX}) {
        manifest.lineage->fork_revision = revision;
        for (const bool partial : {false, true}) {
            manifest.lineage->partial_restore = partial;
            const auto bytes = chunkdb::SerializeStoreManifest(manifest);
            const auto decoded = chunkdb::ParseStoreManifest(bytes);
            assert(decoded.lineage == manifest.lineage);
            assert(decoded.options == original_options);
            assert(chunkdb::SerializeStoreManifest(decoded) == bytes);
        }
    }
    auto decoded = chunkdb::ParseStoreManifest(chunkdb::SerializeStoreManifest(manifest));
    decoded.features.compat = 1U << 9U;
    const std::vector<std::uint8_t> extension{99, 0, 2, 0, 0xAB, 0xCD};
    decoded.options.insert(decoded.options.end(), extension.begin(), extension.end());
    chunkdb::TableOptions replacement;
    replacement.checkpoint_update_interval = 17U;
    chunkdb::ReplaceTableOptions(&decoded, replacement);
    const auto rewritten = chunkdb::ParseStoreManifest(chunkdb::SerializeStoreManifest(decoded));
    assert(rewritten.lineage == manifest.lineage);
    assert(chunkdb::DecodeTableOptions(rewritten.options).checkpoint_update_interval == 17U);
    assert(std::equal(extension.begin(), extension.end(), rewritten.options.end() - extension.size()));

    const auto raw_pair = [&] {
        std::vector<std::uint8_t> raw;
        chunkdb::WriteLe16(raw, chunkdb::kOptionParentEpoch);
        chunkdb::WriteLe16(raw, 16U);
        raw.insert(raw.end(), parent.begin(), parent.end());
        chunkdb::WriteLe16(raw, chunkdb::kOptionForkRevision);
        chunkdb::WriteLe16(raw, 8U);
        chunkdb::WriteLe64(raw, 0U);
        return raw;
    }();
    const auto refuse = [&](std::vector<std::uint8_t> raw, const char* reason,
                            std::uint32_t features = chunkdb::kFeatureTableLineage) {
        auto damaged = manifest;
        damaged.lineage.reset();
        damaged.features.incompat = features | chunkdb::kFeatureChunkModel;
        const auto bytes = WithRawOptions(damaged, raw);
        assert(Contains(ExpectRefused([&] { (void)chunkdb::ParseStoreManifest(bytes); }), reason));
    };
    refuse(raw_pair, "requires table_lineage", 0U);
    refuse({raw_pair.begin(), raw_pair.begin() + 20}, "must both be present");
    refuse({raw_pair.begin() + 20, raw_pair.end()}, "must both be present");
    auto bad = raw_pair;
    bad.insert(bad.end(), raw_pair.begin(), raw_pair.begin() + 20);
    refuse(bad, "parent epoch appears twice");
    bad = raw_pair;
    bad.insert(bad.end(), raw_pair.begin() + 20, raw_pair.end());
    refuse(bad, "fork revision appears twice");
    bad = raw_pair; bad[2] = 15; bad.erase(bad.begin() + 19);
    refuse(bad, "parent epoch has invalid length");
    bad = raw_pair; bad[22] = 7; bad.pop_back();
    refuse(bad, "fork revision has invalid length");
    bad = raw_pair; bad[22] = 9; bad.push_back(0U);
    refuse(bad, "partial restore marker is invalid");
    bad.back() = 2U;
    refuse(bad, "partial restore marker is invalid");
    bad = raw_pair; std::fill(bad.begin() + 4, bad.begin() + 20, 0U);
    refuse(bad, "parent epoch is zero");
    bad = raw_pair; std::copy(epoch.begin(), epoch.end(), bad.begin() + 4);
    refuse(bad, "equals the table epoch");
    bad = raw_pair; bad.pop_back();
    refuse(bad, "overruns");
    auto bytes = chunkdb::SerializeStoreManifest(manifest);
    bytes[bytes.size() - 5U] ^= 1U;
    assert(Contains(ExpectRefused([&] { (void)chunkdb::ParseStoreManifest(bytes); }), "checksum"));
    auto absent = manifest; absent.lineage.reset();
    assert(!chunkdb::ParseStoreManifest(chunkdb::SerializeStoreManifest(absent)).lineage);
    for (const auto invalid : {chunkdb::StoreId{}, epoch}) {
        auto malformed = manifest; malformed.lineage->parent_epoch = invalid;
        (void)ExpectRefused([&] { (void)chunkdb::SerializeStoreManifest(malformed); });
    }
    auto disabled = manifest; disabled.features.incompat = 0;
    assert(Contains(ExpectRefused([&] { (void)chunkdb::SerializeStoreManifest(disabled); }), "requires table_lineage"));
}

// Option 15, the name floor, round-trips alongside lineage, owner scope and
// follower metadata, survives option replacement, and refuses invalid entries.
void TestNameFloorManifestCodec() {
    chunkdb::StoreManifest manifest{
        .features = {.incompat = chunkdb::kFeatureTableLineage | chunkdb::kFeatureChunkModel},
        .geometry = kDefaultGeometry, .store_id = chunkdb::NewStoreId(),
        .options = chunkdb::EncodeTableOptions({}),
        .schema = chunkdb::SingleBitsColumnSchema(kDefaultGeometry.block_bits)};
    const auto original_options = manifest.options;
    assert(chunkdb::ParseStoreManifest(chunkdb::SerializeStoreManifest(manifest)).name_floor == 0U);
    manifest.name_floor = 32769U;
    for (const bool lineage : {false, true}) {
        if (lineage) manifest.lineage = chunkdb::TableLineage{chunkdb::NewStoreId(), 7U};
        const auto bytes = chunkdb::SerializeStoreManifest(manifest);
        const auto decoded = chunkdb::ParseStoreManifest(bytes);
        assert(decoded.name_floor == 32769U && decoded.lineage == manifest.lineage);
        assert(decoded.options == original_options);
        assert(chunkdb::SerializeStoreManifest(decoded) == bytes);
    }
    manifest.features.incompat |= chunkdb::kFeatureCommitGroups;
    manifest.commit_owner = chunkdb::CommitOwnerScope{manifest.store_id, chunkdb::NewStoreId(),
        chunkdb::CommitOwnerRole::kStandalone};
    manifest.follower = 0U;
    const auto combined = chunkdb::SerializeStoreManifest(manifest);
    auto decoded = chunkdb::ParseStoreManifest(combined);
    assert(decoded.name_floor == manifest.name_floor && decoded.commit_owner == manifest.commit_owner &&
        decoded.lineage == manifest.lineage && decoded.follower == manifest.follower && decoded.options == original_options);
    assert(chunkdb::SerializeStoreManifest(decoded) == combined);
    chunkdb::TableOptions replacement;
    replacement.checkpoint_update_interval = 17U;
    chunkdb::ReplaceTableOptions(&decoded, replacement);
    decoded = chunkdb::ParseStoreManifest(chunkdb::SerializeStoreManifest(decoded));
    assert(decoded.name_floor == manifest.name_floor && decoded.commit_owner == manifest.commit_owner &&
        decoded.follower == manifest.follower);

    const auto raw = [](std::uint64_t value, std::uint16_t length = 8U) {
        std::vector<std::uint8_t> bytes;
        chunkdb::WriteLe16(bytes, chunkdb::kOptionNameFloor);
        chunkdb::WriteLe16(bytes, length);
        for (std::uint16_t i = 0; i < length; ++i) bytes.push_back(static_cast<std::uint8_t>(value >> (8U * (i % 8U))));
        return bytes;
    };
    const auto refuse = [&](std::vector<std::uint8_t> options, const char* reason) {
        auto damaged = manifest;
        damaged.lineage.reset();
        damaged.name_floor = 0U;
        damaged.options = std::move(options);
        const auto bytes = chunkdb::SerializeStoreManifest(damaged);
        assert(Contains(ExpectRefused([&] { (void)chunkdb::ParseStoreManifest(bytes); }), reason));
    };
    refuse(raw(0U), "name floor is zero");
    refuse(raw(5U, 4U), "name floor has invalid length");
    auto twice = raw(5U);
    const auto again = raw(6U);
    twice.insert(twice.end(), again.begin(), again.end());
    refuse(twice, "name floor appears twice");
}

void TestSecondaryIndexesRequireTheirFeature() {
    using namespace chunkdb;
    const StoreManifest indexed{
        .features = {.incompat = kFeatureChunkModel | kFeatureSecondaryIndexes, .compat = 1U << 29U},
        .geometry = kDefaultGeometry, .store_id = NewStoreId(),
        .options = EncodeTableOptions({}), .schema = SingleBitsColumnSchema(kDefaultGeometry.block_bits),
        .indexes = {{.name = "by_bits", .id = 1U, .column_id = 1U}},
    };
    const auto decoded = ParseStoreManifest(SerializeStoreManifest(indexed));
    assert(decoded.indexes == indexed.indexes);
    auto older = kKnownFeatures;
    older.incompat &= ~kFeatureSecondaryIndexes;
    assert(UnknownFeatures(decoded.features, older).compat != 0U);
    assert(Contains(ExpectRefused([&] {
        RequireOpenableFeatures(decoded.features, AccessMode::kReadWrite, older);
    }), "incompat=0x1000"));

    auto unbound = decoded;
    unbound.features.incompat &= ~kFeatureSecondaryIndexes;
    assert(Contains(ExpectRefused([&] { (void)SerializeStoreManifest(unbound); }),
        "feature and index definitions must both be present or absent"));
    unbound.indexes.clear();
    RequireOpenableFeatures(ParseStoreManifest(SerializeStoreManifest(unbound)).features, AccessMode::kReadWrite, older);
}

void TestPartOfAShardedTable() {
    using namespace chunkdb;
    ScopedTempDir dir("chunkdb-part-manifest");
    auto manifest = *chunkdb::ReadStoreManifest(CreateDataDir(dir.path()));
    chunkdb::TablePart part;
    part.map = "terrain";
    part.range = 7U;
    part.box.last.x = -1;
    part.parent_epoch = chunkdb::NewStoreId();
    manifest.part = part;
    assert(Contains(ExpectRefused([&] { (void)SerializeStoreManifest(manifest); }), "both be present or absent"));
    manifest.features.incompat |= chunkdb::kFeatureRangeParts;
    const auto bytes = SerializeStoreManifest(manifest);
    auto decoded = ParseStoreManifest(bytes);
    assert(decoded.part == part && SerializeStoreManifest(decoded) == bytes);
    // An ALTER keeps the range, and a build without the feature refuses the table.
    chunkdb::ReplaceTableOptions(&decoded, chunkdb::TableOptions{.checkpoint_update_interval = 99U});
    assert(ParseStoreManifest(SerializeStoreManifest(decoded)).part == part);
    const chunkdb::FeatureFlags older{.incompat = chunkdb::kKnownFeatures.incompat & ~chunkdb::kFeatureRangeParts};
    for (const auto mode : {chunkdb::AccessMode::kReadOnly, chunkdb::AccessMode::kReadWrite})
        assert(Contains(ExpectRefused([&] { chunkdb::RequireOpenableFeatures(decoded.features, mode, older); }),
            "unknown incompat=0x20000"));
    decoded.part.reset();
    assert(Contains(ExpectRefused([&] { (void)SerializeStoreManifest(decoded); }), "both be present or absent"));
    decoded.features.incompat &= ~chunkdb::kFeatureRangeParts;
    assert(!ParseStoreManifest(SerializeStoreManifest(decoded)).part);
    auto follower = manifest;
    follower.follower = 1U;
    assert(Contains(ExpectRefused([&] { (void)SerializeStoreManifest(follower); }), "is no follower"));
    auto flat = manifest;
    flat.part->dims = 3U;
    assert(Contains(ExpectRefused([&] { (void)SerializeStoreManifest(flat); }), "lacks an axis"));
}

void TestNamedFeatureRegistry() {
    constexpr auto shared_log = chunkdb::kFeatureSharedDurabilityLog;
    constexpr auto opt_in = chunkdb::kFeatureWalArchive | chunkdb::kFeatureSecondaryIndexes |
        chunkdb::kFeatureWalArchiveTime | chunkdb::kFeatureQuorumFailover | chunkdb::kFeatureRangeParts | shared_log;
    const auto catalog_apply = chunkdb::FindFeature("catalog_apply")->incompat;
    assert(catalog_apply == 0x2000U);
    const auto without_catalog_apply = chunkdb::RegisteredFeatures([](const auto& feature) {
        return feature.name != "catalog_apply";
    });
    assert(chunkdb::UnknownFeatures(chunkdb::kDefaultFeatures, without_catalog_apply).incompat == catalog_apply);
    for (const auto mode : {chunkdb::AccessMode::kReadOnly, chunkdb::AccessMode::kReadWrite}) {
        assert(Contains(ExpectRefused([&] {
            chunkdb::RequireOpenableFeatures(chunkdb::kDefaultFeatures, mode, without_catalog_apply);
        }), "unknown incompat=0x2000"));
    }
    std::uint32_t bits = 0U;
    for (const auto& feature : chunkdb::kFeatureRegistry) {
        assert(!feature.name.empty() && !feature.ownership.empty());
        assert(chunkdb::FindFeature(feature.name) == &feature);
        assert(feature.incompat != 0U && (feature.incompat & (feature.incompat - 1U)) == 0U);
        assert((bits & feature.incompat) == 0U);
        bits |= feature.incompat;
        assert(feature.table_scoped == (feature.incompat == shared_log || (feature.incompat != chunkdb::kFeatureActivation &&
            feature.incompat != chunkdb::kFeatureMigrations && feature.incompat != chunkdb::kFeatureCatalogRevision &&
            feature.incompat != chunkdb::kFeatureCatalogApply &&
            (feature.incompat & opt_in) == 0U)));
        assert(feature.enabled_by_default == ((feature.incompat & opt_in) == 0U));
    }
    assert(!chunkdb::FindFeature("unknown"));
    const auto* archive = chunkdb::FindFeature("wal_archive");
    assert(archive && archive->incompat == chunkdb::kFeatureWalArchive);
    const auto* indexes = chunkdb::FindFeature("secondary_indexes");
    assert(indexes && indexes->incompat == chunkdb::kFeatureSecondaryIndexes);
    const auto* archive_time = chunkdb::FindFeature("wal_archive_time");
    assert(archive_time && archive_time->incompat == chunkdb::kFeatureWalArchiveTime && !archive_time->enabled_by_default);
    const auto* quorum_failover = chunkdb::FindFeature("quorum_failover");
    assert(quorum_failover && quorum_failover->incompat == 0x8000U &&
        !quorum_failover->table_scoped && !quorum_failover->enabled_by_default);
    const auto* shared_durability_log = chunkdb::FindFeature("shared_durability_log");
    assert(shared_durability_log && shared_durability_log->incompat == 0x10000U &&
        shared_durability_log->table_scoped && !shared_durability_log->enabled_by_default);
    assert(bits == chunkdb::kKnownFeatures.incompat);
    assert(chunkdb::kCommonOpenFeatures.incompat == (bits & ~shared_log));
    assert(chunkdb::kDefaultFeatures.incompat == (bits & ~opt_in));
    const chunkdb::FeatureFlags future{.incompat = bits | (1U << 30U), .ro_compat = 3, .compat = 7};
    const auto table = chunkdb::TableScopedFeatures(future);
    assert(table.incompat == (chunkdb::kTableBaselineFeatures.incompat | shared_log));
    assert(table.incompat == (1901U | 0x10000U));
    assert(table.ro_compat == 0U && table.compat == 0U);
    assert(chunkdb::UnknownFeatures(future).incompat == (1U << 30U));
}

void TestLineageSurvivesTableMetadataChanges() {
    ScopedTempDir dir("chunkdb-lineage-metadata");
    const auto table_dir = CreateDataDir(dir.path());
    auto manifest = *chunkdb::ReadStoreManifest(table_dir);
    manifest.features.incompat |= chunkdb::kFeatureTableLineage;
    manifest.features.compat |= 1U << 9U;
    manifest.lineage = chunkdb::TableLineage{chunkdb::NewStoreId(), UINT64_MAX};
    const auto lineage = manifest.lineage;
    const std::vector<std::uint8_t> extension{99, 0, 2, 0, 0xAB, 0xCD};
    manifest.options.insert(manifest.options.end(), extension.begin(), extension.end());
    WriteBytes(chunkdb::StoreManifestPath(table_dir), chunkdb::SerializeStoreManifest(manifest));
    {
        chunkdb::TableCatalog catalog(chunkdb::CatalogConfigFromStoreConfig(Config(dir.path())));
        auto options = catalog.Find("default")->Info().options;
        options.checkpoint_update_interval = 17U;
        catalog.SetOptions("default", options);
        catalog.ChangeColumns("default", [](const chunkdb::TableSchema& schema) {
            return chunkdb::RenameColumn(schema, schema.columns.front().name, "renamed");
        });
        auto lease = *catalog.Find("default")->Acquire();
        lease.store().SetBlockBits(3, 4, "1010101010101010");
    }
    const auto persisted = *chunkdb::ReadStoreManifest(table_dir);
    assert(persisted.lineage == lineage);
    assert(persisted.schema.columns.front().name == "renamed");
    assert(chunkdb::DecodeTableOptions(persisted.options).checkpoint_update_interval == 17U);
    assert(std::equal(extension.begin(), extension.end(), persisted.options.end() - extension.size()));
    chunkdb::TableCatalog reopened(chunkdb::CatalogConfigFromStoreConfig(Config(dir.path())));
    auto lease = *reopened.Find("default")->Acquire();
    assert(lease.store().GetBlockBits(3, 4) == "1010101010101010");
}

int main(int argc, char** argv) {
    if (argc == 3 && std::string_view(argv[1]) == "--unreadable-directory")
        return TestStoreBesideUnreadableForeignDirectory(argv[2]);
    if (argc != 3) {
        throw std::invalid_argument(
            "usage: chunkdb_store_manifest_test <chunkdb_server> <chunkdb_verify>");
    }
    TestNewStoreRecordsGeometryAndId();
    TestLineageManifestCodec();
    TestPartOfAShardedTable();
    TestNamedFeatureRegistry();
    TestSecondaryIndexesRequireTheirFeature();
    TestLineageSurvivesTableMetadataChanges();
    TestGeometryMismatchRefusedWithoutChanges();
    TestOmittedFieldsUseStoredGeometry();
    TestDamagedManifestRefused();
    TestDirectoryWithoutManifestRefused();
    TestUndecidedCreationTemporaryRefused();
    TestInterruptedRecordReplacementsAreRemoved();
    TestDataDirVersionFloorOption();
    TestDataDirReplicationOriginOption();
    TestStandaloneManifest();
    TestReplicationOriginIsKept(argv[2]);
    TestPublishNewFileNeverReplaces();
    TestServerUsesStoredTableGeometry(argv[1]);
    TestUnknownFeatureFlags(argv[1], argv[2]);
    TestVerifyUsesManifestGeometry(argv[2]);
    TestVerifyStandaloneOwner(argv[2]);
    TestVerifyTypedTable(argv[2]);
    TestNameFloorManifestCodec();
    return 0;
}
