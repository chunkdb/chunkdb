#pragma once

#include <cassert>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>

#include "chunk_store_internal.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_group_format.hpp"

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

// The result of a commit with an ID over 500 tables, about 45 KiB, in a
// directory whose identity has only bytes of value 1.
inline CommitGroupDecision LargeResult(std::uint64_t txn) {
    CommitGroupDecision decision;
    decision.directory_id.fill(1U);
    decision.id.fill(2U);
    decision.durability = CommitGroupDurability::kSynced;
    decision.txn = txn;
    decision.created_ms = UnixMillisNow();
    CommitRequestBinding request{.user = "ann", .id = {static_cast<std::uint8_t>(txn)}, .fingerprint = {}};
    request.fingerprint.fill(9U);
    decision.request = request;
    for (std::uint16_t table = 1U; table <= 500U; ++table) {
        CommitGroupId epoch{};
        epoch[0] = static_cast<std::uint8_t>(table >> 8U);
        epoch[1] = static_cast<std::uint8_t>(table);
        decision.versions.push_back({epoch, txn, std::string(64U, 't')});
    }
    return decision;
}

}  // namespace chunkdb::archive_test
