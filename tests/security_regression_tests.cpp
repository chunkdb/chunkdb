// Regression tests for the security fixes in the 2026-07-28 audit remediation.
//
// These exist because every one of the fixes below was silently reverted once,
// when a refactor moved the affected function to a new translation unit from a
// base that predated the fix. The full suite stayed green throughout: none of
// these behaviors had a test. Each case here pins one fix so that a future move
// of the same code fails loudly instead of quietly restoring the defect.

#include <cassert>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"

#include "chunk_store_internal.hpp"
#include "chunkdb/file_layout.hpp"
#include "txn_intent_format.hpp"
#include "test_utils.hpp"

namespace {

// Recovery derives the WAL path from checked coordinates before truncating it.
void TestConditionalIntentNamesRequireCanonicalWalPaths() {
    const chunkdb::Geometry geometry({4U, 4U, 2U, 2U, 8U});
    const std::filesystem::path data_dir = "/tmp/chunkdb-intent-grammar";
    for (const auto coord : {chunkdb::ChunkCoord{1, 2}, chunkdb::ChunkCoord{-5, -8}}) {
        const auto intent = chunkdb::ConditionalIntentPath(data_dir, geometry, coord);
        const auto name = intent.filename().string();
        assert(name == (coord.x < 0 ? "L_-2_-2__C_-5_-8.wal.rollback" : "L_0_0__C_1_2.wal.rollback"));
        chunkdb::ChunkCoord parsed;
        assert(chunkdb::ParseConditionalIntentFileName(name, geometry, &parsed));
        assert(chunkdb::ChunkWalPath(data_dir, geometry, parsed) == chunkdb::ChunkWalPath(data_dir, geometry, coord));
    }

    const chunkdb::ChunkCoord prior{4, 7};
    for (const auto name : {
            "..__..__etc__passwd.rollback", "..__C_0_0.wal.rollback",
            "__L_0_0__C_0_0.wal.rollback", "L_0_0____C_0_0.wal.rollback",
            "L_0_0__..__C_0_0.wal.rollback", "L_0_0__.__C_0_0.wal.rollback",
            "L_0_0__C_0_0.wal__.rollback", "L_0_0__C_0_0.wal",
            "L_0_0__C_00_0.wal.rollback", "L_1_0__C_0_0.wal.rollback",
            "L_0_0__C_0_0_0.wal.rollback", "L_0_0__C_0_0.chk.rollback"}) {
        auto parsed = prior;
        assert(!chunkdb::ParseConditionalIntentFileName(name, geometry, &parsed));
        assert(parsed == prior);
    }
}

// The server must fail closed rather than listen with authentication silently
// disabled. This is the guardrail that the container image's baked-in
// CHUNKDB_TOKEN=dev-token used to bypass: with a default credential present
// the process always started, and the credential was publicly known. Logins
// now need users; an engine that requires them but has none must not start.
void TestEngineRefusesAuthEnabledWithoutUsers() {
    chunkdb::test::ScopedTempDir dir("chunkdb-security-regression");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path();
    const auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    bool threw = false;
    try {
        const chunkdb::EngineConfig engine_config{
            .require_auth = true,
            .users = nullptr,
        };
        chunkdb::CommandEngine engine(engine_config, catalog);
        (void)engine;
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    assert(threw && "auth enabled without users must be rejected at construction");
}

}  // namespace

int main() {
    TestConditionalIntentNamesRequireCanonicalWalPaths();
    TestEngineRefusesAuthEnabledWithoutUsers();
    return 0;
}
