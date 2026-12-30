// AREA AROUND with WITHIN, and pages that continue after a chunk outside their
// area (docs/reference/chunks/chunk-statements.md): a ball divided over the
// boxes of a random map gives each chunk once, for every statement that takes
// one. The model is a plain map of a small world.

#include <algorithm>
#include <cassert>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/types.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

namespace {

using namespace chunkdb;

constexpr auto kLowest = std::numeric_limits<std::int64_t>::min();
constexpr auto kHighest = std::numeric_limits<std::int64_t>::max();

struct Fixture {
    test::ScopedTempDir directory{"chunkdb-area-clip"};
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    SessionState session;
    SessionState other;

    explicit Fixture(QueryLimits limits = {}) {
        CatalogConfig config;
        config.data_dir = directory.path();
        config.background_maintenance = false;
        config.query_limits = limits;
        catalog = std::make_shared<TableCatalog>(config);
        engine = std::make_unique<CommandEngine>(
            EngineConfig{.require_auth = false, .txn_max_duration = txn_test::kTxnDuration}, catalog);
        for (auto* state : {&session, &other}) assert(engine->Execute(*state, "HELLO 3\r\n").starts_with('%'));
    }
    std::string Run(const std::string& statement) { return engine->Execute(session, statement + "\r\n"); }
    std::string RunOther(const std::string& statement) { return engine->Execute(other, statement + "\r\n"); }
    std::string Ok(const std::string& statement) {
        auto reply = Run(statement);
        if (!reply.starts_with('-')) return reply;
        std::fprintf(stderr, "%s: %s", statement.c_str(), reply.c_str());
        assert(false);
        return reply;
    }
};

void Expect(const std::string& reply, std::string_view wanted, const std::string& statement) {
    if (reply == wanted) return;
    std::fprintf(stderr, "%s: expected '%s', got '%s'\n", statement.c_str(), std::string(wanted).c_str(), reply.c_str());
    assert(false);
}

void ExpectError(Fixture& f, const std::string& statement, std::string_view code, std::string_view part) {
    const auto reply = f.Run(statement);
    if (reply.starts_with("-ERR " + std::string(code) + " ") && reply.find(part) != std::string::npos) return;
    std::fprintf(stderr, "%s: expected %s with '%s', got '%s'\n", statement.c_str(), std::string(code).c_str(),
        std::string(part).c_str(), reply.c_str());
    assert(false);
}

// The counts at the start of an area write's reply.
void ExpectCounts(const std::string& reply, std::size_t chunks, std::size_t blocks, const std::string& statement) {
    const auto wanted = "\r\n$6\r\nchunks\r\n:" + std::to_string(chunks) + "\r\n$6\r\nblocks\r\n:" + std::to_string(blocks) + "\r\n";
    if (reply.starts_with('%') && reply.find(wanted) == 2U) return;
    std::fprintf(stderr, "%s: expected %zu chunks and %zu blocks, got '%s'\n", statement.c_str(), chunks, blocks, reply.c_str());
    assert(false);
}

struct Box {
    ChunkCoord first{kLowest, kLowest, kLowest};
    ChunkCoord last{kHighest, kHighest, kHighest};
};

struct Ball {
    ChunkCoord center{};
    std::int64_t radius = 0;
};

std::string Point(const ChunkCoord& at, bool deep) {
    return std::to_string(at.x) + " " + std::to_string(at.y) + (deep ? " " + std::to_string(at.z) : "");
}

std::string Area(const Ball& ball, bool deep) {
    return "AREA AROUND " + Point(ball.center, deep) + " RADIUS " + std::to_string(ball.radius);
}

std::string Area(const Ball& ball, const Box& box, bool deep) {
    return Area(ball, deep) + " WITHIN " + Point(box.first, deep) + " TO " + Point(box.last, deep);
}

// Of a small world, whose squares fit in 64 bits.
bool Holds(const Ball& ball, const ChunkCoord& at) {
    const auto x = at.x - ball.center.x;
    const auto y = at.y - ball.center.y;
    const auto z = at.z - ball.center.z;
    return x * x + y * y + z * z <= ball.radius * ball.radius;
}

bool Holds(const Box& box, const ChunkCoord& at) {
    return at.x >= box.first.x && at.x <= box.last.x && at.y >= box.first.y && at.y <= box.last.y &&
        at.z >= box.first.z && at.z <= box.last.z;
}

// The chunks that a statement selects, also those without blocks.
std::vector<ChunkCoord> Cells(const Ball& ball, const Box& box, bool deep) {
    std::vector<ChunkCoord> cells;
    const auto reach = ball.radius;
    for (auto x = ball.center.x - reach; x <= ball.center.x + reach; ++x)
        for (auto y = ball.center.y - reach; y <= ball.center.y + reach; ++y)
            for (auto z = deep ? ball.center.z - reach : 0; z <= (deep ? ball.center.z + reach : 0); ++z)
                if (Holds(ball, {x, y, z}) && Holds(box, {x, y, z})) cells.push_back({x, y, z});
    return cells;
}

// Boxes that fill the space, as repeated splits make them. A map over two axes
// leaves z unlimited, also for a table with three.
std::vector<Box> Divide(std::mt19937& random, bool deep) {
    std::vector<Box> parts(1U);
    const auto axes = deep && random() % 3U != 0U ? 3U : 2U;
    for (auto splits = random() % 6U; splits != 0U; --splits) {
        auto& lower = parts[random() % parts.size()];
        auto upper = lower;
        const auto at = static_cast<std::int64_t>(random() % 9U) - 4;
        const auto axis = random() % axes;
        auto& first = axis == 0U ? upper.first.x : axis == 1U ? upper.first.y : upper.first.z;
        auto& last = axis == 0U ? lower.last.x : axis == 1U ? lower.last.y : lower.last.z;
        if (at <= first || at > last) continue;
        first = at;
        last = at - 1;
        parts.push_back(upper);
    }
    return parts;
}

// One block in the lowest corner of some chunks, by chunk.
using World = std::map<ChunkCoord, std::uint64_t>;
constexpr std::int64_t kSide = 2;

World ReadWorld(Fixture& f, const std::string& table, std::int64_t reach) {
    const auto lease = f.catalog->Require(table)->Acquire();
    auto& store = lease->store();
    const bool deep = store.geometry().dims() == 3U;
    World world;
    for (auto x = -reach; x <= reach; ++x)
        for (auto y = -reach; y <= reach; ++y)
            for (auto z = deep ? -reach : 0; z <= (deep ? reach : 0); ++z) {
                const auto row = deep ? store.GetBlock3D(x * kSide, y * kSide, z * kSide) : store.GetBlock(x * kSide, y * kSide);
                if (row) world[{x, y, z}] = std::get<std::uint64_t>(row->front());
            }
    return world;
}

std::int64_t WorldReach(bool deep) { return deep ? 3 : 5; }

void Create(Fixture& f, const std::string& table, bool deep) {
    f.Ok("CREATE TABLE " + table + " (v u16) CHUNK 2 x 2" + (deep ? " x 2" : ""));
}

void Fill(Fixture& f, const std::string& table, bool deep) {
    Create(f, table, deep);
    const auto reach = WorldReach(deep) * kSide;
    // A statement locks its chunks together, and the thread sanitizer follows
    // only 64 locks of a thread.
    const auto step = deep ? 3 * kSide : 5 * kSide;
    for (auto x = -reach; x <= reach; x += kSide) {
        for (auto y = -reach; y <= reach; y += step) {
            const ChunkCoord lowest{x, y, deep ? -reach : 0};
            const ChunkCoord highest{x, std::min(reach, y + step - 1), deep ? reach : 0};
            f.Ok("SET BLOCKS " + Point(lowest, deep) + " TO " + Point(highest, deep) + " IN " + table +
                " v = (pos_x + 10) * 50 + pos_y + 10 WHERE NOT EXISTS AND (pos_y + 10) % 2 = 0" +
                (deep ? " AND (pos_z + 10) % 2 = 0" : "") + " AND (pos_x * 3 + pos_y * 5 + 100) % 7 <> 0");
        }
    }
}

// Reads the replies of this file from left to right.
class Reader {
  public:
    explicit Reader(std::string_view text) : text_(text) {}
    [[nodiscard]] std::string_view Line() {
        const auto end = text_.find("\r\n", at_);
        assert(end != std::string_view::npos);
        const auto line = text_.substr(at_, end - at_);
        at_ = end + 2U;
        return line;
    }
    [[nodiscard]] std::int64_t Number(char kind) {
        const auto line = Line();
        assert(line.starts_with(kind));
        std::int64_t value = 0;
        const auto parsed = std::from_chars(line.data() + 1, line.data() + line.size(), value);
        assert(parsed.ec == std::errc{} && parsed.ptr == line.data() + line.size());
        return value;
    }
    [[nodiscard]] std::string_view Bulk() {
        const auto size = static_cast<std::size_t>(Number('$'));
        const auto bytes = text_.substr(at_, size);
        assert(bytes.size() == size);
        at_ += size + 2U;
        return bytes;
    }
    [[nodiscard]] ChunkCoord Coord(bool deep) {
        ChunkCoord coord;
        coord.x = Number(':');
        coord.y = Number(':');
        if (deep) coord.z = Number(':');
        return coord;
    }
    [[nodiscard]] bool AtEnd() const { return at_ == text_.size(); }

  private:
    std::string_view text_;
    std::size_t at_ = 0U;
};

using Forms = std::map<ChunkCoord, std::string>;

Forms ReadForms(Reader& reader, bool deep) {
    Forms forms;
    for (auto left = reader.Number('*'); left != 0; --left) {
        const auto fields = reader.Number('*');
        assert(fields == (deep ? 4 : 3));
        const auto coord = reader.Coord(deep);
        assert(forms.empty() || forms.rbegin()->first < coord);
        forms.emplace(coord, std::string(reader.Bulk()));
    }
    return forms;
}

// GET AREA without LIMIT and AFTER.
Forms WholeArea(Fixture& f, const std::string& area, bool deep) {
    const auto reply = f.Ok("GET " + area + " FROM t");
    Reader reader(reply);
    auto forms = ReadForms(reader, deep);
    assert(reader.AtEnd());
    return forms;
}

struct Page {
    Forms forms{};
    std::optional<ChunkCoord> after{};
};

Page ReadPage(Fixture& f, const std::string& area, const std::optional<ChunkCoord>& after, std::size_t limit, bool deep) {
    const auto reply = f.Ok("GET " + area + " FROM t LIMIT " + std::to_string(limit) + (after ? " AFTER " + Point(*after, deep) : ""));
    Reader reader(reply);
    const auto fields = reader.Number('%');
    const auto chunks = reader.Bulk();
    assert(fields == 3 && chunks == "chunks");
    Page page;
    page.forms = ReadForms(reader, deep);
    const auto more = reader.Bulk();
    const auto has_more = reader.Line();
    const auto next = reader.Bulk();
    assert(more == "more" && next == "after" && (has_more == "#t" || has_more == "#f"));
    if (has_more == "#t") {
        const auto axes = reader.Number('*');
        assert(axes == (deep ? 3 : 2));
        page.after = reader.Coord(deep);
    } else {
        const auto null = reader.Line();
        assert(null == "_");
    }
    assert(reader.AtEnd());
    return page;
}

// What a client does whose area lies in several ranges: it asks each owner for
// a page after the same chunk and keeps the rows up to the lowest position that
// an unfinished owner reached. That chunk lies outside every other area.
Forms MergedPages(Fixture& f, const std::vector<std::string>& areas, std::size_t limit, bool deep) {
    Forms merged;
    std::optional<ChunkCoord> after;
    for (;;) {
        Forms round;
        std::optional<ChunkCoord> reached;
        for (const auto& area : areas) {
            const auto page = ReadPage(f, area, after, limit, deep);
            for (const auto& [coord, form] : page.forms) {
                const bool added = round.emplace(coord, form).second;
                assert(added && (!after || *after < coord));
            }
            if (page.after && (!reached || *page.after < *reached)) reached = page.after;
        }
        for (const auto& [coord, form] : round)
            if (!reached || !(*reached < coord)) {
                const bool added = merged.emplace(coord, form).second;
                assert(added);
            }
        if (!reached) return merged;
        assert(!after || *after < *reached);
        after = reached;
    }
}

void PartsReadLikeTheWhole(bool deep) {
    Fixture f;
    Fill(f, "t", deep);
    const auto world = ReadWorld(f, "t", WorldReach(deep));
    assert(world.size() > 40U);
    const auto everything = Area(Ball{.center = {}, .radius = 12}, Box{.first = {-5, -5, deep ? -5 : 0}, .last = {5, 5, deep ? 5 : 0}}, deep);
    const auto forms = WholeArea(f, everything, deep);
    assert(forms.size() == world.size());
    const auto forms_in = [&](const Ball& ball, const Box& box) {
        Forms wanted;
        for (const auto& [coord, form] : forms)
            if (Holds(ball, coord) && Holds(box, coord)) wanted.emplace(coord, form);
        return wanted;
    };
    std::mt19937 random(deep ? 4903U : 4902U);
    const auto pick = [&](std::int64_t reach) {
        return static_cast<std::int64_t>(random() % static_cast<std::uint32_t>(2 * reach + 1)) - reach;
    };
    for (int round = 0; round < (deep ? 40 : 80); ++round) {
        const Ball ball{.center = {pick(6), pick(6), deep ? pick(4) : 0}, .radius = static_cast<std::int64_t>(random() % 7U)};
        const auto parts = Divide(random, deep);
        std::vector<std::string> areas;
        std::uint64_t blocks = 0U;
        std::uint64_t sum = 0U;
        for (const auto& part : parts) {
            const auto area = Area(ball, part, deep);
            areas.push_back(area);
            const auto wanted = forms_in(ball, part);
            assert(WholeArea(f, area, deep) == wanted);
            // The same chunks in SCAN CHUNKS, in the same order.
            const auto scan = f.Ok("SCAN CHUNKS FROM t " + area);
            Reader reader(scan);
            assert(reader.Number('%') == 5);
            assert(reader.Bulk() == "chunks");
            assert(reader.Number('*') == static_cast<std::int64_t>(wanted.size()));
            for (const auto& item : wanted) {
                assert(reader.Number('*') == (deep ? 4 : 3));
                const auto coord = reader.Coord(deep);
                const auto version = reader.Number(':');
                assert(coord == item.first && version > 0);
            }
            // CHECK TABLE counts the chunks with files.
            if (round % 8 == 0) Expect(f.Run("CHECK TABLE t " + area),
                "%2\r\n$6\r\nchunks\r\n:" + std::to_string(wanted.size()) + "\r\n$7\r\ndamaged\r\n*0\r\n", area);
            std::uint64_t part_sum = 0U;
            for (const auto& item : wanted) part_sum += world.at(item.first);
            const auto count = std::to_string(wanted.size());
            Expect(f.Run("AGGREGATE " + area + " FROM t COUNT(*), SUM(v)"),
                "%2\r\n$8\r\ncount(*)\r\n:" + count + "\r\n$6\r\nsum(v)\r\n" +
                    (wanted.empty() ? std::string("_\r\n") : ":" + std::to_string(part_sum) + "\r\n"), area);
            blocks += wanted.size();
            sum += part_sum;
            const auto plan = f.Ok("EXPLAIN GET " + area + " FROM t");
            assert(plan.find("statement_scans") != std::string::npos);
        }
        const auto whole = WholeArea(f, Area(ball, deep), deep);
        const auto wanted = forms_in(ball, Box{});
        assert(whole == wanted && blocks == whole.size());
        if (blocks != 0U)
            Expect(f.Run("AGGREGATE " + Area(ball, deep) + " FROM t SUM(v)"),
                "%1\r\n$6\r\nsum(v)\r\n:" + std::to_string(sum) + "\r\n", Area(ball, deep));
        for (const auto limit : {std::size_t{1U}, std::size_t{7U}, std::size_t{60U}, std::size_t{4096U}}) {
            // Small pages of a large ball are only slow.
            if ((limit == 1U && ball.radius > 2) || (limit == 7U && ball.radius > 4)) continue;
            const auto merged = MergedPages(f, areas, limit, deep);
            assert(merged == whole);
        }
    }
}

// A cursor before, between and after the cells of an area, inside and outside
// of a transaction, for boxes and balls.
void PagesContinueOutsideTheirArea(bool deep) {
    Fixture f;
    Fill(f, "t", deep);
    const Ball ball{.center = {1, 0, 0}, .radius = 2};
    const Box box{.first = {-1, 0, deep ? -1 : 0}, .last = {2, 3, 0}};
    const std::int64_t z = deep ? 1 : 0;
    for (const auto* begin : {"", "BEGIN", "BEGIN READ ONLY"}) {
        if (*begin != '\0') f.Ok(begin);
        for (const auto& area : {Area(ball, deep), Area(ball, box, deep),
                 "AREA " + Point(box.first, deep) + " TO " + Point(box.last, deep)}) {
            const auto whole = WholeArea(f, area, deep);
            assert(!whole.empty());
            for (std::int64_t x = -3; x <= 5; ++x)
                for (std::int64_t y = -4; y <= 4; y += 2)
                    for (auto depth = -3 * z; depth <= 3 * z; ++depth) {
                        const ChunkCoord after{x, y, depth};
                        Forms rest;
                        for (const auto& item : whole)
                            if (after < item.first) rest.insert(item);
                        const auto page = ReadPage(f, area, after, 4096U, deep);
                        assert(page.forms == rest && !page.after);
                    }
            for (const auto& after : {ChunkCoord{kLowest, kLowest, deep ? kLowest : 0}, ChunkCoord{kHighest, kHighest, deep ? kHighest : 0}}) {
                const auto page = ReadPage(f, area, after, 4096U, deep);
                assert(after.x < 0 ? page.forms == whole : page.forms.empty());
                assert(!page.after);
            }
        }
        if (*begin != '\0') f.Ok("ROLLBACK");
    }
}

void PartsWriteLikeTheWhole(bool deep) {
    Fixture f;
    Fill(f, "t", deep);
    const auto reach = WorldReach(deep);
    auto world = ReadWorld(f, "t", reach);
    std::mt19937 random(deep ? 4905U : 4904U);
    const auto pick = [&](std::int64_t around) {
        return static_cast<std::int64_t>(random() % static_cast<std::uint32_t>(2 * around + 1)) - around;
    };
    for (int round = 0; round < (deep ? 12 : 25); ++round) {
        const Ball ball{.center = {pick(5), pick(5), deep ? pick(3) : 0}, .radius = static_cast<std::int64_t>(random() % (deep ? 3U : 4U))};
        const bool transaction = random() % 2U == 0U;
        const bool remove = round % 6 == 5;
        const auto parts = Divide(random, deep);
        for (const auto& part : parts) {
            const auto area = Area(ball, part, deep);
            const auto statement = remove ? "DELETE " + area + " FROM t WHERE v % 3 = 0" : "SET " + area + " IN t v = v + 1";
            if (transaction) f.Ok("BEGIN");
            const auto reply = f.Ok(statement);
            std::size_t changed = 0U;
            for (auto at = world.begin(); at != world.end();) {
                const bool selected = Holds(ball, at->first) && Holds(part, at->first) && (!remove || at->second % 3U == 0U);
                if (selected) ++changed;
                if (selected && remove) {
                    at = world.erase(at);
                    continue;
                }
                if (selected) ++at->second;
                ++at;
            }
            ExpectCounts(reply, changed, changed, statement);
            if (transaction) {
                // Every selected chunk is a dependency, and no other one.
                const auto selected = Cells(ball, part, deep);
                assert(f.session.transaction->tables.at("t").read_set.size() == selected.size());
                f.Ok("COMMIT");
            }
        }
        const auto stored = ReadWorld(f, "t", reach);
        assert(stored == world);
    }
}

// The parts of a copy land where the whole one does, because AT belongs to the
// box of the ball.
void PartsCopyLikeTheWhole(bool deep) {
    Fixture f;
    Fill(f, "t", deep);
    std::mt19937 random(deep ? 4907U : 4906U);
    const auto source = ReadWorld(f, "t", WorldReach(deep));
    for (int round = 0; round < 8; ++round) {
        const Ball ball{.center = {static_cast<std::int64_t>(random() % 5U) - 2, static_cast<std::int64_t>(random() % 5U) - 2, 0},
            .radius = 1 + static_cast<std::int64_t>(random() % (deep && txn_test::kThreadSanitizer ? 1U : 2U))};
        const auto whole = "whole" + std::to_string(round);
        const auto divided = "divided" + std::to_string(round);
        Create(f, whole, deep);
        Create(f, divided, deep);
        const auto at = " AT " + Point({4, -6, deep ? 2 : 0}, deep);
        std::size_t copied = 0U;
        for (const auto& part : Divide(random, deep)) {
            const auto statement = "COPY " + Area(ball, part, deep) + " FROM t INTO " + divided + at;
            std::size_t wanted = 0U;
            for (const auto& item : source) wanted += Holds(ball, item.first) && Holds(part, item.first) ? 1U : 0U;
            ExpectCounts(f.Ok(statement), wanted, wanted, statement);
            copied += wanted;
        }
        const auto statement = "COPY " + Area(ball, deep) + " FROM t INTO " + whole + at;
        ExpectCounts(f.Ok(statement), copied, copied, statement);
        const auto target = ReadWorld(f, whole, 8);
        const auto parts = ReadWorld(f, divided, 8);
        assert(target.size() == copied && parts == target);
    }
}

// A move takes only the chunks inside WITHIN and leaves the rest of the ball.
void AMoveTakesTheClip(bool deep) {
    Fixture f;
    Fill(f, "t", deep);
    const auto source = ReadWorld(f, "t", WorldReach(deep));
    const Ball ball{.center = {1, -1, 0}, .radius = 2};
    const Box box{.first = {0, -9, deep ? -1 : 0}, .last = {2, 0, deep ? 1 : 0}};
    // Forty chunks further on x, so that nothing meets.
    const ChunkCoord corner{(ball.center.x - ball.radius + 40) * kSide, (ball.center.y - ball.radius) * kSide,
        deep ? -ball.radius * kSide : 0};
    World kept;
    World taken;
    for (const auto& item : source)
        (Holds(ball, item.first) && Holds(box, item.first) ? taken : kept).insert(item);
    assert(!taken.empty());
    const auto move = "MOVE " + Area(ball, box, deep) + " IN t AT " + Point(corner, deep);
    ExpectCounts(f.Ok(move), 2U * taken.size(), 2U * taken.size(), move);
    const auto left = ReadWorld(f, "t", WorldReach(deep));
    assert(left == kept);
    for (const auto& [coord, value] : taken)
        Expect(f.Run("GET BLOCK " + Point({(coord.x + 40) * kSide, coord.y * kSide, coord.z * kSide}, deep) + " FROM t"),
            "*1\r\n:" + std::to_string(value) + "\r\n", move);
}

// WITHIN next to the ball, or in a corner of its box that the ball does not
// reach. Every statement answers as if it had found nothing.
void AnEmptySelection(bool deep) {
    Fixture f;
    Fill(f, "t", deep);
    Create(f, "copy", deep);
    const Ball ball{.center = {}, .radius = 3};
    const std::string none = "%3\r\n$6\r\nchunks\r\n:0\r\n$6\r\nblocks\r\n:0\r\n$8\r\nversions\r\n";
    for (const auto& box : {Box{.first = {3, 3, 0}, .last = {5, 5, deep ? 2 : 0}}, Box{.first = {4, -9, 0}, .last = {4, 9, 0}},
             Box{.first = {kHighest, kHighest, deep ? kHighest : 0}, .last = {kHighest, kHighest, deep ? kHighest : 0}}}) {
        const auto area = Area(ball, box, deep);
        Expect(f.Run("GET " + area + " FROM t"), "*0\r\n", area);
        Expect(f.Run("GET " + area + " FROM t WITH SCHEMA"), "*2\r\n:1\r\n*0\r\n", area);
        for (const auto* options : {" LIMIT 1", " AFTER 0 0"})
            Expect(f.Run("GET " + area + " FROM t" + options + (deep && options[1] == 'A' ? " 0" : "")),
                "%3\r\n$6\r\nchunks\r\n*0\r\n$4\r\nmore\r\n#f\r\n$5\r\nafter\r\n_\r\n", area);
        Expect(f.Run("AGGREGATE " + area + " FROM t COUNT(*)"), "%1\r\n$8\r\ncount(*)\r\n:0\r\n", area);
        Expect(f.Run("AGGREGATE " + area + " FROM t COUNT(*) BY CHUNK"), "*0\r\n", area);
        Expect(f.Run("CHECK TABLE t " + area), "%2\r\n$6\r\nchunks\r\n:0\r\n$7\r\ndamaged\r\n*0\r\n", area);
        assert(f.Ok("SCAN CHUNKS FROM t " + area).starts_with("%5\r\n$6\r\nchunks\r\n*0\r\n$4\r\nmore\r\n#f\r\n"));
        const auto at = " AT " + Point({}, deep);
        const std::vector<std::string> writes{"SET " + area + " IN t v = 1", "SET " + area + " IN t v = 1 WHERE NOT EXISTS",
            "DELETE " + area + " FROM t", "COPY " + area + " FROM t INTO copy" + at + " CLEAR ABSENT",
            "COPY " + area + " FROM t INTO t" + at, "MOVE " + area + " IN t" + at};
        const auto before = ReadWorld(f, "t", WorldReach(deep));
        for (const auto& write : writes) Expect(f.Run(write), none + "*0\r\n", write);
        const auto returned = "SET " + area + " IN t v = 1 RETURNING v";
        Expect(f.Run(returned), "%4" + none.substr(2U) + "*0\r\n$4\r\nrows\r\n*0\r\n", returned);
        f.Ok("BEGIN");
        for (const auto& write : writes) Expect(f.Run(write), none + "_\r\n", write);
        Expect(f.Run("GET " + area + " FROM t"), "*0\r\n", area);
        assert(f.session.transaction->tables.at("t").read_set.empty() && f.session.transaction->written_chunks == 0U);
        f.Ok("COMMIT");
        const auto after = ReadWorld(f, "t", WorldReach(deep));
        assert(after == before);
    }
}

// A transaction depends on the chunks inside WITHIN and on no other chunk of
// the ball.
void ConflictsFollowTheClip() {
    Fixture f;
    Fill(f, "t", false);
    const Ball ball{.center = {}, .radius = 3};
    const auto area = Area(ball, Box{.first = {0, 0, 0}, .last = {9, 9, 0}}, false);
    for (const bool inside : {false, true}) {
        f.Ok("BEGIN");
        f.Ok("AGGREGATE " + area + " FROM t SUM(v)");
        f.Ok("SET BLOCK 100 100 IN t v = 1");
        assert(f.RunOther("SET BLOCK " + std::string(inside ? "2 2" : "-2 2") + " IN t v = 7").starts_with(':'));
        const auto reply = f.Run("COMMIT");
        assert(inside ? reply.starts_with("-ERR CONFLICT ") : reply.starts_with(':'));
    }
}

// Only the chunks inside WITHIN count, however large the ball is.
void LimitsCountTheSelection(bool deep) {
    const Ball ball{.center = {}, .radius = 3};
    const Box box{.first = {-1, 0, 0}, .last = {9, 9, deep ? 1 : 0}};
    const auto cells = Cells(ball, box, deep).size();
    assert(cells > 5U && cells < Cells(ball, Box{}, deep).size());
    const auto clipped = Area(ball, box, deep);
    // Its cells are the corner itself, and the ball holds all of them.
    const auto corner = Area(Ball{.center = {}, .radius = kHighest}, Box{.first = {2, 2, 0}, .last = {3, 3, 0}}, deep);
    for (const auto limit : {cells, cells - 1U}) {
        Fixture f(QueryLimits{.max_area_chunks = limit});
        Create(f, "t", deep);
        const std::vector<std::pair<std::string, std::string>> statements{{"GET ", " FROM t"},
            {"AGGREGATE ", " FROM t COUNT(*)"}, {"SET ", " IN t v = v"}, {"DELETE ", " FROM t WHERE v = 1"},
            {"MOVE ", " IN t AT " + Point({200, 200, 0}, deep)}};
        for (const auto& [before, after] : statements) {
            ExpectError(f, before + Area(ball, deep) + after, "INVALID_ARGUMENT", std::to_string(limit));
            if (limit == cells) f.Ok(before + clipped + after);
            else ExpectError(f, before + clipped + after, "INVALID_ARGUMENT", std::to_string(limit));
            // The lowest block of that ball lies outside the coordinates.
            if (before != "MOVE ") f.Ok(before + corner + after);
        }
        // A page counts cells too, and the last one ends the area.
        const auto page = ReadPage(f, clipped, std::nullopt, limit, deep);
        assert(page.after.has_value() == (limit != cells));
    }
    for (const auto limit : {cells, cells - 1U}) {
        Fixture f(QueryLimits{.txn_max_written_chunks = limit});
        Create(f, "t", deep);
        const auto statement = "SET " + clipped + " IN t v = 1 WHERE NOT EXISTS";
        if (limit == cells) ExpectCounts(f.Ok(statement), cells, cells * (deep ? 8U : 4U), statement);
        else ExpectError(f, statement, "INVALID_ARGUMENT", "writes at most " + std::to_string(limit) + " chunks");
    }
}

void TheEndsOfTheCoordinates() {
    Fixture f;
    // Of one block, so that every chunk coordinate is also a block one.
    f.Ok("CREATE TABLE t (v u8) CHUNK 1 x 1 x 1");
    const std::string low = std::to_string(kLowest);
    const std::string high = std::to_string(kHighest);
    const std::string radius = " RADIUS " + high;
    for (const auto& at : {high + " 0 0", high + " 1 0", high + " " + high + " " + high, low + " " + low + " " + low, "-1 " + low + " " + low})
        f.Ok("SET BLOCK " + at + " IN t v = 1");
    const auto count = [&](const std::string& area, std::size_t wanted) {
        Expect(f.Run("AGGREGATE AREA AROUND " + area + " FROM t COUNT(*)"),
            "%1\r\n$8\r\ncount(*)\r\n:" + std::to_string(wanted) + "\r\n", area);
        const auto forms = WholeArea(f, "AREA AROUND " + area, true);
        assert(forms.size() == wanted);
    };
    // The ball of the longest radius touches the side of the space in one chunk.
    count("0 0 0" + radius + " WITHIN " + high + " -1 -1 TO " + high + " 1 1", 1U);
    count(low + " " + low + " " + low + radius + " WITHIN -1 " + low + " " + low + " TO " + high + " " + low + " " + low, 1U);
    count(low + " " + low + " " + low + radius + " WITHIN 0 " + low + " " + low + " TO " + high + " " + high + " " + high, 0U);
    count(high + " " + high + " " + high + " RADIUS 1 WITHIN " + low + " " + low + " " + low + " TO " + high + " " + high + " " + high, 1U);
    // The ends are the longest way apart.
    count(low + " " + low + " " + low + radius + " WITHIN " + high + " " + high + " " + high + " TO " + high + " " + high + " " + high, 0U);
    // Pages end there too.
    const auto edge = "AREA AROUND 0 0 0" + radius + " WITHIN " + high + " -1 -1 TO " + high + " 1 1";
    const auto page = ReadPage(f, edge, ChunkCoord{0, kHighest, kHighest}, 1U, true);
    assert(page.forms.size() == 1U && !page.after);
    const auto end = ReadPage(f, edge, ChunkCoord{kHighest, 0, 0}, 1U, true);
    assert(end.forms.empty() && !end.after);
    // WITHIN does not save a copy whose ball leaves the space: AT names a
    // corner that does not exist.
    ExpectError(f, "COPY AREA AROUND " + low + " 0 0 RADIUS 1 WITHIN " + low + " 0 0 TO 0 0 0 FROM t INTO t AT 0 0 0",
        "OUT_OF_RANGE", "64-bit");
}

void WrongClauses() {
    Fixture f;
    Fill(f, "t", false);
    Create(f, "deep", true);
    const std::string ball = "AREA AROUND 0 0 RADIUS 2";
    const std::vector<std::pair<std::string, std::string>> statements{{"GET ", " FROM t"}, {"GET ", " FROM t LIMIT 1"},
        {"EXPLAIN GET ", " FROM t LIMIT 1"}, {"AGGREGATE ", " FROM t COUNT(*)"}, {"SET ", " IN t v = 1"},
        {"DELETE ", " FROM t"}, {"COPY ", " FROM t INTO t AT 0 0"}, {"MOVE ", " IN t AT 0 0"},
        {"SCAN CHUNKS FROM t ", ""}, {"EXPLAIN SCAN CHUNKS FROM t ", ""}, {"CHECK TABLE t ", ""}};
    for (const auto& [before, after] : statements) {
        ExpectError(f, before + ball + " WITHIN 1 0 TO 0 0" + after, "INVALID_ARGUMENT", "WITHIN corners are reversed");
        ExpectError(f, before + ball + " WITHIN 0 1 TO 0 0" + after, "INVALID_ARGUMENT", "WITHIN corners are reversed");
        ExpectError(f, before + ball + " WITHIN 0 0 0 TO 1 1 1" + after, "SYNTAX", "different dimensions");
        ExpectError(f, before + ball + " WITHIN 0 0 TO 1 1 1" + after, "SYNTAX", "different dimensions");
        ExpectError(f, before + ball + " WITHIN 0 0" + after, "SYNTAX", "expected TO");
        ExpectError(f, before + "AREA 0 0 TO 1 1 WITHIN 0 0 TO 1 1" + after, "SYNTAX", "WITHIN");
    }
    ExpectError(f, "GET " + ball + " WITHIN 0 0 TO 1 1 FROM deep", "INVALID_ARGUMENT", "dimensions differ");
    ExpectError(f, "GET AREA AROUND 0 0 0 RADIUS 1 WITHIN 0 0 1 TO 0 0 0 FROM deep", "INVALID_ARGUMENT", "WITHIN corners are reversed");
}

}  // namespace

int main() {
    for (const bool deep : {false, true}) {
        PartsReadLikeTheWhole(deep);
        PagesContinueOutsideTheirArea(deep);
        PartsWriteLikeTheWhole(deep);
        PartsCopyLikeTheWhole(deep);
        AMoveTakesTheClip(deep);
        AnEmptySelection(deep);
        LimitsCountTheSelection(deep);
    }
    ConflictsFollowTheClip();
    TheEndsOfTheCoordinates();
    WrongClauses();
}
