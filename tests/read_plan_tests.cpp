// EXPLAIN (docs/reference/blocks/explain.md): what it reports about a read,
// and that the read then does what the report said. The engine's hook before
// an indexed page is rechecked counts the reads that used an index.

#include <cassert>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <ios>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunk_store_internal.hpp"
#include "secondary_index.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

namespace {

using namespace chunkdb;
using Parameters = std::vector<std::optional<std::string>>;
using Plan = std::map<std::string, std::string>;

struct IndexedReads final : CommandEngineTestHook {
    void Run(Point point, std::string_view) override {
        if (point == Point::kBeforeIndexedBlockRecheck) ++count;
    }
    std::size_t count = 0U;
};

struct Database {
    IndexedReads indexed;
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    SessionState session;

    explicit Database(const CatalogConfig& config) {
        catalog = std::make_shared<TableCatalog>(config);
        engine = std::make_unique<CommandEngine>(
            EngineConfig{.require_auth = false, .txn_max_duration = txn_test::kTxnDuration}, catalog);
        engine->SetHookForTests(&indexed);
        assert(engine->Execute(session, "HELLO 3 WITH block_value_lookup=true\r\n").starts_with("%"));
    }
    std::string Run(const std::string& statement, const Parameters& parameters = {}) {
        return engine->Execute(session, statement + "\r\n", parameters);
    }
    void Ok(const std::string& statement) {
        const auto reply = Run(statement);
        if (reply.starts_with("-")) {
            std::fprintf(stderr, "%s: %s", statement.c_str(), reply.c_str());
            assert(false);
        }
    }
};

CatalogConfig Config(const test::ScopedTempDir& directory, QueryLimits limits = {}) {
    CatalogConfig config;
    config.data_dir = directory.path();
    config.background_maintenance = false;
    config.query_limits = limits;
    return config;
}

// An integer parameter: eight bytes, little-endian, whatever the column width.
std::string Le(std::uint64_t value) {
    std::string out;
    for (std::size_t i = 0U; i < 8U; ++i) out.push_back(static_cast<char>((value >> (8U * i)) & 0xffU));
    return out;
}

// One RESP3 value as text: 'bulk', number, true, null, [array], {key: value}.
std::string Render(const std::string& reply, std::size_t* at) {
    const char kind = reply.at(*at);
    const auto end = reply.find("\r\n", *at);
    assert(end != std::string::npos);
    const auto head = reply.substr(*at + 1U, end - *at - 1U);
    *at = end + 2U;
    const auto number = [&head] {
        std::size_t value = 0U;
        const auto parsed = std::from_chars(head.data(), head.data() + head.size(), value);
        assert(parsed.ec == std::errc{});
        return value;
    };
    switch (kind) {
        case ':':
        case ',': return head;
        case '#': return head == "t" ? "true" : "false";
        case '_': return "null";
        case '$': {
            const auto text = reply.substr(*at, number());
            *at += text.size() + 2U;
            return "'" + text + "'";
        }
        case '*':
        case '%': {
            std::string out(1U, kind == '*' ? '[' : '{');
            const auto count = number();
            for (std::size_t i = 0U; i < count; ++i) {
                if (i != 0U) out += ", ";
                if (kind == '%') {
                    const auto key = Render(reply, at);
                    out += key.substr(1U, key.size() - 2U) + ": ";
                }
                out += Render(reply, at);
            }
            return out + (kind == '*' ? ']' : '}');
        }
        default:
            std::fprintf(stderr, "unexpected reply: %s\n", reply.c_str());
            assert(false);
            return {};
    }
}

Plan Decode(const std::string& reply) {
    if (!reply.starts_with("%9\r\n")) {
        std::fprintf(stderr, "expected a plan, got '%s'\n", reply.c_str());
        assert(false);
    }
    Plan plan;
    std::size_t at = 4U;
    for (std::size_t i = 0U; i < 9U; ++i) {
        const auto key = Render(reply, &at);
        const auto value = Render(reply, &at);
        plan.emplace(key.substr(1U, key.size() - 2U), value);
    }
    assert(at == reply.size() && plan.size() == 9U);
    return plan;
}

void ExpectField(const Plan& plan, const std::string& field, const std::string& want) {
    if (plan.at(field) != want) {
        std::fprintf(stderr, "%s: expected %s, got %s\n", field.c_str(), want.c_str(), plan.at(field).c_str());
        assert(false);
    }
}

bool Refused(const std::string& reply, const std::string& quoted_reason) {
    return reply.starts_with("-ERR INVALID_ARGUMENT reason=" + quoted_reason.substr(1U, quoted_reason.size() - 2U) + " ");
}

// Explains `read`, then runs it and holds the report against what happened.
Plan Check(Database& db, SessionState& session, const std::string& read, const Parameters& parameters = {}) {
    const auto run = [&](const std::string& statement) {
        return db.engine->Execute(session, statement + "\r\n", parameters);
    };
    db.indexed.count = 0U;
    const auto plan = Decode(run("EXPLAIN " + read));
    assert(db.indexed.count == 0U);
    const auto reply = run(read);
    const auto fail = [&](const char* what) {
        std::fprintf(stderr, "%s: %s: access %s, reason %s, reply '%.80s'\n", read.c_str(), what,
            plan.at("access").c_str(), plan.at("reason").c_str(), reply.c_str());
        assert(false);
    };
    if (plan.at("refused") == "true") {
        if (!Refused(reply, plan.at("reason"))) fail("the read was to be refused");
        if (plan.at("allow_scan") != "'needed'") fail("a refusal that ALLOW SCAN has no part in");
    } else {
        if (reply.starts_with("-")) fail("the read was to run");
        const std::size_t want = plan.at("access") == "'index'" ? 1U : 0U;
        if (db.indexed.count != want) fail("the access differs");
    }
    // Where ALLOW SCAN is needed and given, the read fails without it.
    constexpr std::string_view allow = " ALLOW SCAN";
    if (const auto at = read.find(allow); at != std::string::npos && plan.at("allow_scan") == "'needed'") {
        auto without = read;
        without.erase(at, allow.size());
        if (!Refused(run(without), plan.at("reason"))) fail("the read runs without ALLOW SCAN");
    }
    return plan;
}

// The cursor of a GET BLOCKS lookup page, whose last field it is.
std::string After(const std::string& page) {
    constexpr std::string_view key = "$5\r\nafter\r\n$";
    const auto at = page.rfind(key);
    assert(at != std::string::npos);
    const auto start = page.find("\r\n", at + key.size()) + 2U;
    return page.substr(start, page.size() - start - 2U);
}

void MakeTable(Database& db) {
    db.Ok("ENABLE FEATURE 'secondary_indexes'");
    db.Ok("CREATE TABLE t (v i16 NULL, marker u8, label text(300) NULL) CHUNK 4 x 4");
    db.Ok("SET BLOCK 0 0 IN t v = 1, marker = 5, label = 'apple'");
    db.Ok("SET BLOCK 1 0 IN t v = 1, marker = 6, label = 'apricot'");
    db.Ok("SET BLOCK 64 0 IN t v = 1, marker = 7");
    db.Ok("CREATE INDEX by_v ON t (v)");
    db.Ok("CREATE INDEX by_label ON t (label PREFIX 2)");
}

void TestReply() {
    test::ScopedTempDir directory("chunkdb-read-plan-reply");
    Database db(Config(directory));
    MakeTable(db);
    const auto text = [&](const std::string& statement, const Parameters& parameters = {}) {
        std::size_t at = 0U;
        const auto reply = db.Run(statement, parameters);
        auto rendered = Render(reply, &at);
        assert(at == reply.size());
        return rendered;
    };
    assert(text("EXPLAIN GET BLOCKS FROM t WHERE v = $1 AND marker > $2", {Le(1U), Le(5U)}) ==
        "{statement: 'GET BLOCKS', table: 't', access: 'index', index: {name: 'by_v', column: 'v', prefix: null, "
        "ranges: [{low: 1, include_low: true, high: 1, include_high: true}]}, residual: 'marker > $2', "
        "reason: null, detail: null, allow_scan: 'not_needed', refused: false}");
    assert(text("explain get blocks 0 0 to 64 0 from t where marker = 5  allow scan") ==
        "{statement: 'GET BLOCKS', table: 't', access: 'scan', index: null, residual: 'marker = 5', "
        "reason: 'no_index', detail: 'no comparison joined by AND in WHERE can use an index of the table', "
        "allow_scan: 'needed', refused: false}");
    // The parameters are admitted as those of the read.
    const std::string read = "GET BLOCKS FROM t WHERE label = $1 AND marker > $2";
    const auto limits = db.engine->PlanPayload(db.session, read).parameter_limits;
    assert(limits.size() == 2U && db.engine->PlanPayload(db.session, "EXPLAIN " + read).parameter_limits == limits);
}

void TestReportAgainstRead() {
    test::ScopedTempDir directory("chunkdb-read-plan-truth");
    Database db(Config(directory));
    MakeTable(db);
    const auto check = [&](const std::string& read, const std::string& access, const std::string& reason,
                           const std::string& allow_scan, bool refused = false) {
        const auto plan = Check(db, db.session, read);
        ExpectField(plan, "access", "'" + access + "'");
        ExpectField(plan, "reason", reason.empty() ? "null" : "'" + reason + "'");
        ExpectField(plan, "allow_scan", "'" + allow_scan + "'");
        ExpectField(plan, "refused", refused ? "true" : "false");
        assert((plan.at("detail") == "null") == reason.empty());
        return plan;
    };
    const std::string lookup = "GET BLOCKS FROM t COLUMNS marker WHERE ";
    check(lookup + "v = 1", "index", "", "not_needed");
    check(lookup + "v = 1 ALLOW SCAN", "index", "", "not_needed");
    check(lookup + "label = 'apple'", "index", "", "not_needed");
    check(lookup + "marker = 5", "scan", "no_index", "needed", true);
    check(lookup + "marker = 5 ALLOW SCAN", "scan", "no_index", "needed");
    check(lookup + "v = 1 OR marker = 5", "scan", "no_index", "needed", true);
    auto plan = check(lookup + "v = 1 AND marker / 2 = 3 ALLOW SCAN", "scan", "no_index", "needed");
    assert(plan.at("detail").find("arithmetic") != std::string::npos);
    ExpectField(plan, "residual", "'v = 1 AND marker / 2 = 3'");

    const std::string small = "GET BLOCKS 0 0 TO 63 0 FROM t";
    const std::string large = "GET BLOCKS 0 0 TO 64 0 FROM t";
    check(small + " WHERE v = 1", "scan", "small_selection", "not_needed");
    check(large + " WHERE v = 1", "index", "", "on_index_limit");
    check(large + " WHERE v = 1 LIMIT 3 AFTER 2 0", "index", "", "on_index_limit");
    check(large + " WHERE v = 1 LIMIT 3 AFTER 16 0", "scan", "end_of_area", "not_needed");
    // A cursor outside the rectangle continues it, or is past its end.
    check(large + " WHERE v = 1 LIMIT 3 AFTER -5 100", "index", "", "on_index_limit");
    assert(db.Run(large + " WHERE v = 1 LIMIT 3 AFTER -5 100") == db.Run(large + " WHERE v = 1 LIMIT 3"));
    check(large + " WHERE v = 1 LIMIT 3 AFTER 50 0", "scan", "end_of_area", "not_needed");
    check(large + " WHERE marker = 5", "scan", "no_index", "needed", true);
    check(large + " WHERE marker = 5 ALLOW SCAN", "scan", "no_index", "needed");
    ExpectField(check(large, "scan", "no_condition", "not_needed"), "residual", "null");
    for (const std::string read : {"GET AREA 0 0 TO 20 0 FROM t WHERE v = 1", "GET AREA AROUND 0 0 RADIUS 2 FROM t",
             "GET AREA AROUND 0 0 RADIUS 2 WITHIN 0 0 TO 9 9 FROM t AFTER 50 0",
             "SCAN CHUNKS FROM t WHERE v = 1 WITH DATA", "SCAN CHUNKS FROM t BLOCKS 0 0 TO 64 0",
             "AGGREGATE AREA 0 0 TO 20 0 FROM t COUNT(*) WHERE v = 1", "AGGREGATE CHUNK 0 0 FROM t SUM(marker)"}) {
        plan = check(read, "scan", "statement_scans", "not_needed");
        assert(read.starts_with(plan.at("statement").substr(1U, plan.at("statement").size() - 2U)));
        ExpectField(plan, "residual", read.find("WHERE") == std::string::npos ? "null" : "'v = 1'");
    }

    // Without the HELLO option a large rectangle is scanned unless ALLOW SCAN
    // asks for the index.
    SessionState plain;
    assert(db.engine->Execute(plain, "HELLO 3\r\n").starts_with("%"));
    const auto option_off = [&](const std::string& where, const std::string& with_option) {
        const auto off = Check(db, plain, large + where);
        ExpectField(off, "access", "'scan'");
        ExpectField(off, "reason", "'option_off'");
        ExpectField(off, "allow_scan", "'not_needed'");
        ExpectField(off, "residual", "'" + where.substr(7U) + "'");
        // The index is the one that the read gets with the option on.
        const auto on = Check(db, db.session, large + where);
        ExpectField(on, "reason", with_option);
        ExpectField(off, "index", on.at("index"));
        return off;
    };
    plan = option_off(" WHERE v = 1", "null");
    assert(plan.at("index").find("by_v") != std::string::npos && plan.at("detail").starts_with("'an index fits, and"));
    plan = option_off(" WHERE marker = 5", "'no_index'");
    ExpectField(plan, "index", "null");
    assert(plan.at("detail").starts_with("'no index fits, so") && plan.at("detail").ends_with("need ALLOW SCAN'"));
    ExpectField(Check(db, plain, large + " WHERE v = 1 ALLOW SCAN"), "access", "'index'");
    ExpectField(Check(db, plain, lookup + "marker = 5"), "refused", "true");

    // Continuations, and what is left of them without their index.
    const auto indexed = lookup + "v = 1 LIMIT 1 AFTER '" + After(db.Run(lookup + "v = 1 LIMIT 1")) + "'";
    const auto scanned = lookup + "v = 1 LIMIT 1 AFTER '" +
        After(db.Run(lookup + "marker >= 5 LIMIT 1 ALLOW SCAN")) + "'";
    check(indexed, "index", "", "not_needed");
    check(scanned, "scan", "no_index", "needed", true);
    check(scanned + " ALLOW SCAN", "scan", "no_index", "needed");
    db.Ok("DROP INDEX by_v ON t");
    check(indexed, "scan", "index_unavailable", "needed", true);
    check(indexed + " ALLOW SCAN", "scan", "index_unavailable", "needed", true);
    db.Ok("DROP INDEX by_label ON t");
    plan = check(lookup + "v = 1", "scan", "no_index", "needed", true);
    ExpectField(plan, "detail", "'the table has no ready index'");
}

void TestBoundsAndResidual() {
    test::ScopedTempDir directory("chunkdb-read-plan-bounds");
    Database db(Config(directory));
    db.Ok("ENABLE FEATURE 'secondary_indexes'");
    db.Ok("CREATE TABLE k (a i8, b u16, f f32, d f64, flag bool, s bits(4), label text(300), data bytes(300)) CHUNK 4 x 4");
    db.Ok("SET BLOCK 0 0 IN k a = -5, b = 7, f = 1.5, d = 0.1, flag = TRUE, s = b'1010', label = 'apple', data = x'00ff01'");
    for (const std::string column : {"a", "b", "f", "d", "flag", "s"})
        db.Ok("CREATE INDEX by_" + column + " ON k (" + column + ")");
    db.Ok("CREATE INDEX by_label ON k (label PREFIX 2)");
    db.Ok("CREATE INDEX by_data ON k (data PREFIX 2)");
    const auto check = [&](const std::string& where, const std::string& ranges, const std::string& residual) {
        const auto plan = Check(db, db.session, "GET BLOCKS FROM k WHERE " + where + " COLUMNS a");
        ExpectField(plan, "access", "'index'");
        const auto& index = plan.at("index");
        if (!index.ends_with("ranges: " + ranges + "}")) {
            std::fprintf(stderr, "%s: expected ranges %s, got %s\n", where.c_str(), ranges.c_str(), index.c_str());
            assert(false);
        }
        ExpectField(plan, "residual", residual.empty() ? "null" : "'" + residual + "'");
    };
    const auto one = [](const std::string& low, bool include_low, const std::string& high, bool include_high) {
        return "{low: " + low + ", include_low: " + (include_low ? "true" : "false") + ", high: " + high +
            ", include_high: " + (include_high ? "true" : "false") + "}";
    };
    check("a = -5", "[" + one("-5", true, "-5", true) + "]", "");
    check("-6 < a", "[" + one("-6", false, "null", true) + "]", "");
    // The bound is the nearest value the column can hold.
    check("a < 1000", "[" + one("null", true, "127", true) + "]", "");
    check("b BETWEEN 2 AND 300", "[" + one("2", true, "300", true) + "]", "");
    check("a IN (3, -5, 3, NULL)", "[" + one("-5", true, "-5", true) + ", " + one("3", true, "3", true) + "]", "");
    check("f >= 1.5", "[" + one("1.5", true, "null", true) + "]", "");
    check("f < -2.5", "[" + one("null", true, "-2.5", false) + "]", "");
    check("d = 0.1", "[" + one("0.1", true, "0.1", true) + "]", "");
    check("flag = TRUE", "[" + one("true", true, "true", true) + "]", "");
    check("s = b'1010'", "[" + one("'\x05'", true, "'\x05'", true) + "]", "");
    check("b IS NOT NULL", "[" + one("null", true, "null", true) + "]", "");
    check("a = NULL", "[]", "");
    // The first usable comparison sets the bounds of a fixed-width index.
    check("a >= -5 AND a < 0", "[" + one("-5", true, "null", true) + "]", "a < 0");
    check("(b = 7 AND ( a = -5 AND flag = TRUE )) AND (s = b'1000' OR d < 2.0)",
        "[" + one("7", true, "7", true) + "]", "a = -5 AND flag = TRUE AND (s = b'1000' OR d < 2.0)");
    // A prefix key holds a cut value, so nothing is decided by the index.
    check("label >= 'app' AND label < 'b'", "[" + one("'ap'", true, "'b'", false) + "]", "label >= 'app' AND label < 'b'");
    const std::string cut("'\x00\xff'", 4U);
    check("data = x'00ff01'", "[" + one(cut, true, cut, true) + "]", "data = x'00ff01'");
}

void TestLimits() {
    QueryLimits limits;
    limits.max_area_chunks = 20000U;
    test::ScopedTempDir directory("chunkdb-read-plan-limits");
    Database db(Config(directory, limits));
    db.Ok("ENABLE FEATURE 'secondary_indexes'");
    db.Ok("CREATE TABLE t (v u8, marker u8) CHUNK 1 x 1");
    for (std::size_t x = 0U; x <= 64U; ++x) db.Ok("SET BLOCK " + std::to_string(x) + " 0 IN t v = 1");
    db.Ok("CREATE INDEX by_v ON t (v)");
    // Known without the index: the page has more chunks than one may cover.
    Check(db, db.session, "GET BLOCKS 0 0 TO 16383 0 FROM t WHERE v = 2");
    const auto wide = Check(db, db.session, "GET BLOCKS 0 0 TO 16384 0 FROM t WHERE v = 2");
    ExpectField(wide, "reason", "'index_candidate_limit'");
    ExpectField(wide, "refused", "true");
    assert(wide.at("index").find("by_v") != std::string::npos);
    ExpectField(Check(db, db.session, "GET BLOCKS 0 0 TO 16384 0 FROM t WHERE v = 2 ALLOW SCAN"), "refused", "false");
    // Known only from the index, which EXPLAIN does not visit.
    const std::string many = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE v = 1";
    for (const auto& read : {many, many + " ALLOW SCAN"}) {
        const auto plan = Decode(db.Run("EXPLAIN " + read));
        ExpectField(plan, "access", "'index'");
        ExpectField(plan, "allow_scan", "'on_index_limit'");
    }
    assert(Refused(db.Run(many), "'index_candidate_limit'"));
    assert(db.Run(many + " ALLOW SCAN").starts_with("*65\r\n"));

    // A page by value has no such limit until a transaction reads it.
    db.Ok("CREATE TABLE full (v u8) CHUNK 64 x 128");
    db.Ok("SET BLOCKS 0 0 TO 63 64 IN full v = 1 WHERE NOT EXISTS");
    db.Ok("CREATE INDEX by_v ON full (v)");
    const std::string lookup = "GET BLOCKS FROM full WHERE v = 1 AND v = 2";
    ExpectField(Check(db, db.session, lookup), "allow_scan", "'not_needed'");
    for (const auto* begin : {"BEGIN", "BEGIN READ ONLY"}) {
        db.Ok(begin);
        for (const auto& read : {lookup, many}) {
            const auto plan = Decode(db.Run("EXPLAIN " + read));
            ExpectField(plan, "access", "'index'");
            ExpectField(plan, "allow_scan", "'on_index_limit'");
            ExpectField(plan, "refused", "false");
            assert(Refused(db.Run(read), "'index_candidate_limit'"));
            db.Ok(read + " ALLOW SCAN");
        }
        db.Ok("ROLLBACK");
    }
}

void TestErrorsOfTheRead() {
    test::ScopedTempDir directory("chunkdb-read-plan-errors");
    Database db(Config(directory));
    MakeTable(db);
    const auto same = [&](const std::string& read) {
        // As wide as EXPLAIN and its space, so an error names the same column.
        const auto want = db.Run("        " + read);
        const auto reply = db.Run("EXPLAIN " + read);
        if (!want.starts_with("-ERR ") || reply != want) {
            std::fprintf(stderr, "%s: read '%s', EXPLAIN '%s'\n", read.c_str(), want.c_str(), reply.c_str());
            assert(false);
        }
    };
    for (const auto* read : {
             "GET BLOCKS FROM missing WHERE v = 1",
             "GET BLOCKS FROM t WHERE missing = 1",
             "GET BLOCKS FROM t WHERE v = 'text'",
             "GET BLOCKS FROM t COLUMNS missing WHERE v = 1",
             "GET BLOCKS FROM t WHERE v = 1 LIMIT 0",
             "GET BLOCKS FROM t WHERE v = 1 AFTER 'cursor'",
             "GET BLOCKS 0 0 0 TO 1 1 1 FROM t WHERE v = 1",
             "GET BLOCKS 9 0 TO 0 0 FROM t",
             "GET AREA 9 0 TO 0 0 FROM t LIMIT 1",
             "GET AREA 0 0 TO 99 99 FROM t",
             "GET AREA 0 0 TO 1 1 FROM t SCALE 3 USING MAX",
             "AGGREGATE AREA 0 0 TO 99 99 FROM t COUNT(*)",
             "AGGREGATE CHUNK 0 0 FROM t SUM(missing)",
             "SCAN CHUNKS FROM t LIMIT 0",
             "SCAN CHUNKS FROM t AREA 5 0 TO 0 0",
             "SCAN CHUNKS FROM t AREA 0 0 0 TO 1 1 1",
             "SCAN CHUNKS FROM t WHERE missing = 1",
         })
        same(read);
    db.Ok("BEGIN");
    same("SCAN CHUNKS FROM t");
    db.Ok("ROLLBACK");
    db.Ok("BEGIN READ ONLY");
    same("SCAN CHUNKS FROM t SINCE 0");
    ExpectField(Check(db, db.session, "SCAN CHUNKS FROM t"), "access", "'scan'");
    db.Ok("ROLLBACK");
}

void TestTransactions() {
    test::ScopedTempDir directory("chunkdb-read-plan-transactions");
    QueryLimits limits;
    limits.txn_max_read_chunks = 1U;
    Database db(Config(directory, limits));
    MakeTable(db);
    const std::string lookup = "GET BLOCKS FROM t WHERE v = 1";
    const std::string large = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE v = 1";
    db.Ok("BEGIN READ ONLY");
    for (const auto& read : {lookup, large})
        ExpectField(Check(db, db.session, read), "allow_scan", "'on_index_limit'");
    // An indexed cursor continues in the transaction that returned it.
    const auto next = [&] { return lookup + " COLUMNS marker LIMIT 1 AFTER '" + After(db.Run(lookup + " COLUMNS marker LIMIT 1")) + "'"; };
    const auto inside = next();
    const auto continued = Check(db, db.session, inside);
    ExpectField(continued, "access", "'index'");
    ExpectField(continued, "allow_scan", "'on_index_limit'");
    db.Ok("COMMIT");
    const auto outside = next();
    ExpectField(Check(db, db.session, outside), "access", "'index'");
    ExpectField(Check(db, db.session, inside), "reason", "'index_unavailable'");
    db.Ok("BEGIN READ ONLY");
    for (const auto& read : {outside, outside + " ALLOW SCAN"}) {
        const auto plan = Check(db, db.session, read);
        ExpectField(plan, "reason", "'index_unavailable'");
        ExpectField(plan, "refused", "true");
    }
    db.Ok("COMMIT");

    // The first statement takes the snapshot, and no chunk counts as read.
    SessionState other;
    assert(db.engine->Execute(other, "HELLO 3\r\n").starts_with("%"));
    db.Ok("BEGIN");
    for (const auto& read : {lookup, large, std::string("AGGREGATE AREA 0 0 TO 9 9 FROM t COUNT(*)")})
        (void)Decode(db.Run("EXPLAIN " + read));
    assert(db.engine->Execute(other, "SET BLOCK 64 0 IN t marker = 9\r\n").starts_with(":"));
    db.Ok("GET CHUNK 0 0 FROM t");
    assert(db.Run(large).find("a transaction reads at most 1 chunks") != std::string::npos);
    db.Ok("SET BLOCK 0 0 IN t marker = 8");
    assert(db.Run("COMMIT").starts_with(":"));
}

void TestFailedIndex() {
    test::ScopedTempDir directory("chunkdb-read-plan-failed");
    Database db(Config(directory));
    db.Ok("ENABLE FEATURE 'secondary_indexes'");
    db.Ok("CREATE TABLE t (n u16) CHUNK 4 x 4 WITH durability_mode = 'fsync-wal'");
    db.Ok("SET BLOCK 0 0 IN t n = 7");
    db.Ok("SET BLOCK 1 0 IN t n = 7");
    db.Ok("CREATE INDEX by_n ON t (n)");
    const auto index = directory.path() / "tables" / "t" / "indexes" / "1";
    const auto run = SecondaryIndex::RunPath(index, ReadIndexManifest(index).runs.front().generation);
    // Flip a key byte in the first data block, whose offset the footer has.
    std::fstream file(run, std::ios::binary | std::ios::in | std::ios::out);
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(std::filesystem::file_size(run)));
    file.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    const auto at = static_cast<std::size_t>(ReadLe64(bytes, bytes.size() - 44U + 8U)) + 10U;
    file.seekp(static_cast<std::streamoff>(at));
    file.put(static_cast<char>(bytes.at(at) ^ 1U));
    file.close();
    assert(file);

    const std::string lookup = "GET BLOCKS FROM t WHERE n = 7";
    const std::string large = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE n = 7";
    // The first read meets the damage. From then on the index is known as failed.
    ExpectField(Decode(db.Run("EXPLAIN " + lookup)), "access", "'index'");
    assert(Refused(db.Run(lookup), "'index_unavailable'"));
    for (const auto& read : {lookup, large}) {
        const auto plan = Check(db, db.session, read);
        ExpectField(plan, "reason", "'index_unavailable'");
        ExpectField(plan, "refused", "true");
        assert(plan.at("index").find("by_n") != std::string::npos);
        ExpectField(Check(db, db.session, read + " ALLOW SCAN"), "access", "'scan'");
    }
    SessionState plain;
    assert(db.engine->Execute(plain, "HELLO 3\r\n").starts_with("%"));
    const auto off = Check(db, plain, large);
    ExpectField(off, "reason", "'option_off'");
    assert(off.at("detail").starts_with("'an index fits but cannot serve"));
    db.Ok("RECOVER TABLE t");
    for (const auto& read : {lookup, large}) ExpectField(Check(db, db.session, read), "access", "'index'");
}

void TestReadOnlyServer() {
    test::ScopedTempDir directory("chunkdb-read-plan-read-only");
    auto config = Config(directory);
    Database writer(config);
    writer.Ok("ENABLE FEATURE 'secondary_indexes'");
    writer.Ok("CREATE TABLE t (n u16) CHUNK 4 x 4 WITH durability_mode = 'fsync-wal', checkpoint_updates = 1000");
    writer.Ok("SET BLOCK 0 0 IN t n = 7");
    writer.Ok("CREATE INDEX by_n ON t (n)");
    config.access_mode = AccessMode::kReadOnly;
    Database reader(config);
    const std::string lookup = "GET BLOCKS FROM t WHERE n = 7";
    const std::string large = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE n = 7";
    for (const auto& read : {lookup, large}) ExpectField(Check(reader, reader.session, read), "access", "'index'");
    // The saved runs lag this write until the writer's checkpoint.
    writer.Ok("SET BLOCK 1 0 IN t n = 7");
    for (const auto& read : {lookup, large}) {
        const auto plan = Check(reader, reader.session, read);
        ExpectField(plan, "reason", "'index_unavailable'");
        ExpectField(plan, "refused", "true");
        ExpectField(Check(reader, reader.session, read + " ALLOW SCAN"), "access", "'scan'");
    }
    {
        const auto lease = writer.catalog->Require("t")->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
    }
    for (const auto& read : {lookup, large}) ExpectField(Check(reader, reader.session, read), "access", "'index'");
}

}  // namespace

int main() {
    TestReply();
    TestReportAgainstRead();
    TestBoundsAndResidual();
    TestLimits();
    TestErrorsOfTheRead();
    TestTransactions();
    TestFailedIndex();
    TestReadOnlyServer();
    return 0;
}
