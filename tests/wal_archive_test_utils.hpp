#pragma once

#include <cassert>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"

namespace chunkdb::archive_test {

// Creates tables `a` and `b` and changes both in `count` commits, with
// archiving off. In a new directory their transactions are 1 to `count`.
inline void CommitAcrossTables(const std::filesystem::path& data, std::uint32_t count) {
    CatalogConfig config;
    config.data_dir = data;
    // Archiving refuses tables with the shared durability log.
    config.shared_durability_log_for_new_tables = false;
    const auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    const auto run = [&](const std::string& line) {
        const auto reply = engine.Execute(session, line + "\r\n");
        assert(!reply.empty() && !reply.starts_with("-"));
    };
    run("HELLO 3");
    run("CREATE TABLE a (n u8) CHUNK 1 x 1");
    run("CREATE TABLE b (n u8) CHUNK 1 x 1");
    for (std::uint32_t value = 1U; value <= count; ++value) {
        run("BEGIN");
        run("SET BLOCK 0 0 IN a n = " + std::to_string(value));
        run("SET BLOCK 0 0 IN b n = " + std::to_string(value));
        run("COMMIT");
    }
}

}  // namespace chunkdb::archive_test
