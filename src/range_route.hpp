#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "range_map.hpp"
#include "range_records.hpp"
#include "users.hpp"

namespace chunkdb {

// Statements on a sharded table (docs/reference/tables/range-statements.md).
// The coordinates of a statement, or its RANGE, name one range. The group
// answers from that range or refuses, before it reads or writes anything.

// A refusal with the code and the fields that a client needs to go on.
class RangeRefusedError : public TableArgumentError {
  public:
    using Fields = std::vector<std::pair<std::string, std::string>>;
    RangeRefusedError(std::string reason, const std::string& message, Fields fields = {}, bool busy = false)
        : TableArgumentError(std::move(reason), message), fields_(std::move(fields)), busy_(busy) {}
    // What follows the reason in the reply.
    [[nodiscard]] const Fields& fields() const noexcept { return fields_; }
    // BUSY in place of INVALID_ARGUMENT: the same statement can succeed later.
    [[nodiscard]] bool busy() const noexcept { return busy_; }

  private:
    Fields fields_;
    bool busy_ = false;
};

// What a statement does with the tables that it names.
struct TableUse {
    enum class Kind : std::uint8_t {
        // Needs no table by its name.
        kNone,
        // Needs one range, which its chunks or RANGE name.
        kRange,
        // Shows the table itself, or with RANGE one of its ranges.
        kTable,
        // Changes all parts of the table that this group has.
        kParts,
        // Does not work on a sharded table.
        kRefused,
    };
    Kind kind = Kind::kNone;
    bool writes = false;
    // Null for a listing of all tables.
    const std::string* table = nullptr;
    Right right = Right::kRead;
    // MONITOR stands for the right.
    bool monitor = false;
    // The source of a COPY from another table, or the other table of a swap.
    const std::string* other = nullptr;
    // The tables of the other steps of a migration.
    std::vector<const std::string*> more{};
    std::optional<std::uint64_t> range{};
};
// Lists every statement, so that a new one does not compile before it is
// decided here. The result refers to the statement.
[[nodiscard]] TableUse TableUseOf(const cql::Statement& statement);

// The chunks of a statement.
struct NamedChunks {
    // Whether the statement has coordinates.
    bool named = false;
    // The smallest box around them, which is in a range exactly if all of them
    // are. Nothing for an area without a chunk.
    std::optional<RangeBox> box{};
    friend bool operator==(const NamedChunks&, const NamedChunks&) = default;
};
// `shape` has the axes and the chunk size of the table, and `source` those of
// the table that a COPY reads. Throws std::invalid_argument for coordinates that
// do not fit them. What does not fit int64 is left to the statement itself.
[[nodiscard]] NamedChunks ChunksOf(const cql::Statement& statement, const GeometryConfig& shape, const GeometryConfig& source);

// The ranges of a group as its statements need them, for one state of the
// records. It never changes, and any thread reads it.
class RangeRoutes {
  public:
    explicit RangeRoutes(std::shared_ptr<const RangeRecords> records);

    [[nodiscard]] const RangeRecords& records() const noexcept { return *records_; }
    [[nodiscard]] bool Sharded(const std::string& table) const { return records_->tables.contains(table); }
    // The ranges of a sharded table that did not end here, in ascending order. The
    // group has a part of the table in each of them.
    [[nodiscard]] std::vector<RangeId> Held(const std::string& table) const;
    // Those of them that this group reads.
    // `group` is the ID of the group: records of another one own nothing here.
    [[nodiscard]] std::vector<RangeId> Readable(const std::string& table, const StoreId& group) const;
    // The only range that answers. Throws RangeRefusedError: range_required
    // without a range or a chunk, cross_range for chunks of several ranges,
    // range_moved for a range that ended, range_not_here for the rest, also for one
    // that comes back to this group and does not serve yet, and
    // range_frozen for a write that has to wait.
    [[nodiscard]] RangeId Find(const std::string& table, const StoreId& group, const NamedChunks& chunks,
        std::optional<RangeId> range, bool writes) const;
    // Whether the group still answers reads in the range.
    [[nodiscard]] bool Reads(RangeId range, const StoreId& group) const;
    // The refusal of statements on a range that they cannot use now.
    [[nodiscard]] static RangeRefusedError Refusal(const RangeRecords& records, const StoreId& group, RangeId range, bool writes);

  private:
    struct Map {
        // Every range that did not end. A group has few of them.
        std::vector<std::pair<RangeId, const LocalRange*>> live{};
        // The others. They tell where their chunks went.
        std::vector<std::pair<RangeId, const LocalRange*>> ended{};
    };
    [[nodiscard]] const Map* MapOf(const std::string& table) const;

    std::shared_ptr<const RangeRecords> records_;
    std::map<std::string, Map> maps_{};
};

}  // namespace chunkdb
