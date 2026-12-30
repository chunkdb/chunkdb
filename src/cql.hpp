#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "chunkdb/area_selector.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/change_feed.hpp"
#include "sectioned_chunk_form.hpp"
#include "users.hpp"

namespace chunkdb::expr {
struct Expression;
struct WriteExpressions;
}  // namespace chunkdb::expr

// CQL statements (docs/CQL.md): parsed from one request line, not yet
// executed.
namespace chunkdb::cql {

// A statement that does not follow the grammar; `what()` says where.
class ParseError : public std::invalid_argument {
  public:
    using std::invalid_argument::invalid_argument;
};

class DuplicateHelloOptionError : public std::invalid_argument {
  public:
    explicit DuplicateHelloOptionError(std::string option)
        : std::invalid_argument("duplicate HELLO option"), option_(std::move(option)) {}
    [[nodiscard]] const std::string& option() const noexcept { return option_; }
  private:
    std::string option_;
};

class UnknownCommandError : public ParseError {
  public:
    using ParseError::ParseError;
};

// An integer literal: its magnitude and sign, so both u64 and i64 values
// fit.
struct Integer {
    bool negative = false;
    std::uint64_t magnitude = 0;

    friend bool operator==(const Integer&, const Integer&) = default;
};

struct Null {
    friend bool operator==(const Null&, const Null&) = default;
};
struct Text {
    std::string value;
    friend bool operator==(const Text&, const Text&) = default;
};
struct Bytes {
    std::vector<std::uint8_t> value;
    friend bool operator==(const Bytes&, const Bytes&) = default;
};
struct Bits {
    // '0' and '1', the first the lowest bit.
    std::string digits;
    friend bool operator==(const Bits&, const Bits&) = default;
};
// The most parameters one statement takes.
inline constexpr std::size_t kMaxParameters = 65535;
inline constexpr std::size_t kMaxBlockBatchPoints = 1024;

// `$n`: the n-th value sent after the statement, 1-based.
struct Parameter {
    std::size_t index = 0;
    friend bool operator==(const Parameter&, const Parameter&) = default;
};

using Literal = std::variant<Null, Integer, double, bool, Text, Bytes, Bits, Parameter>;

struct Assignment {
    std::string column;
    Literal value;
    friend bool operator==(const Assignment&, const Assignment&) = default;
};

struct GetBlock {
    std::int64_t x = 0;
    std::int64_t y = 0;
    std::string table;
    std::vector<std::string> columns;  // empty: every column
    bool with_version = false;
    bool with_schema = false;
    std::int64_t z = 0;
    std::uint8_t dims = 2;
};
struct GetBlockPoints {
    std::vector<ChunkCoord> points{};
    std::string table{};
    std::vector<std::string> columns{};
    bool with_version = false;
    bool with_schema = false;
    std::uint8_t dims = 2;
};
// RETURNING [OLD | NEW] (* | column, ...) of a block write (docs/DESIGN-2.0.md
// E4): the block before the write (OLD) or after it (NEW).
struct Returning {
    bool new_values = false;
    // In the order given; empty for *, every column in schema order.
    std::vector<std::string> columns;
};
// PUBLISH 'channel' payload on a write (docs/design/MESSAGES.md): the message
// its commit publishes in the change feed.
struct Publish {
    std::string channel;
    // Text, Bytes or a Parameter.
    Literal payload;
};
struct SetBlock {
    std::int64_t x = 0;
    std::int64_t y = 0;
    std::string table;
    std::vector<Assignment> values;
    std::optional<std::uint64_t> if_version;
    std::int64_t z = 0;
    std::uint8_t dims = 2;
    // IF <expr> and values that are more than a single value
    // (docs/design/EXPRESSIONS_DESIGN.md); null for a statement without them.
    std::shared_ptr<const expr::WriteExpressions> expressions;
    // RETURNING; null without it.
    std::shared_ptr<const Returning> returning;
    // PUBLISH; null without it.
    std::shared_ptr<const Publish> publish;
    Parameter tag{};
    // ID $n; index 0 without it.
    Parameter id{};
};
struct DeleteBlock {
    std::int64_t x = 0;
    std::int64_t y = 0;
    std::string table;
    std::optional<std::uint64_t> if_version;
    std::int64_t z = 0;
    std::uint8_t dims = 2;
    // IF <expr>; null without it.
    std::shared_ptr<const expr::WriteExpressions> expressions;
    // RETURNING (OLD only); null without it.
    std::shared_ptr<const Returning> returning;
    // PUBLISH; null without it.
    std::shared_ptr<const Publish> publish;
    Parameter tag{};
    // ID $n; index 0 without it.
    Parameter id{};
};
struct GetChunk {
    std::int64_t chunk_x = 0;
    std::int64_t chunk_y = 0;
    std::string table;
    std::vector<std::string> columns;
    std::int64_t chunk_z = 0;
    std::uint8_t dims = 2;
};
struct ChunkBlockEdit {
    ChunkCoord point{};
    // Empty for DELETE. SET always names at least one column.
    std::vector<Assignment> values{};
};
struct SetChunk {
    std::int64_t chunk_x = 0;
    std::int64_t chunk_y = 0;
    std::string table;
    Parameter state;
    std::optional<std::uint64_t> if_version;
    std::int64_t chunk_z = 0;
    std::uint8_t dims = 2;
    std::optional<std::vector<Assignment>> metadata;
    std::vector<std::string> columns;
    bool if_absent = false;
    // PUBLISH; null without it.
    std::shared_ptr<const Publish> publish;
    std::vector<ChunkBlockEdit> blocks{};
    Parameter tag{};
    // ID $n; index 0 without it.
    Parameter id{};
};
struct ChunkInput {
    ChunkCoord coord{};
    Parameter state{};
    std::optional<std::uint64_t> if_version{};
    bool if_absent = false;
};
struct SetChunks {
    std::string table;
    std::uint8_t dims = 2;
    std::vector<ChunkInput> chunks;
    Parameter tag{};
};
struct WriteArea {
    bool remove = false;
    bool around = false;
    bool blocks = false;
    std::uint8_t dims = 2;
    std::int64_t x0 = 0, y0 = 0, z0 = 0;
    std::int64_t x1 = 0, y1 = 0, z1 = 0;
    std::int64_t radius = 0;
    // WITHIN: only with `around`, as in the other area statements.
    ChunkAreaClip within{};
    std::string table;
    // The condition, when present, is WHERE.
    std::shared_ptr<const expr::WriteExpressions> expressions;
    std::shared_ptr<const Returning> returning;
    Parameter tag{};
};
// COPY or MOVE of a selection (docs/reference/chunks/copy-area.md).
struct CopyArea {
    // MOVE: the selected blocks leave their place, and both tables are one.
    bool move = false;
    bool around = false;
    bool blocks = false;
    std::uint8_t dims = 2;
    std::int64_t x0 = 0, y0 = 0, z0 = 0;
    std::int64_t x1 = 0, y1 = 0, z1 = 0;
    std::int64_t radius = 0;
    ChunkAreaClip within{};
    std::string source;
    std::string target;
    // The block that takes the lowest corner of the selection's box.
    ChunkCoord at{};
    // CLEAR ABSENT: absent blocks of the selection delete blocks of the target.
    bool clear_absent = false;
    // WHERE (expr.hpp): only the present source blocks for which it is TRUE.
    std::shared_ptr<const expr::Expression> where;
    std::shared_ptr<const Returning> returning;
    Parameter tag{};
};
// A chunk range or ball, or with `blocks` a range of block coordinates
// (BLOCKS); dims selects whether z0 and z1 participate.
struct GetArea {
    bool around = false;
    std::int64_t x0 = 0;
    std::int64_t y0 = 0;
    std::int64_t x1 = 0;
    std::int64_t y1 = 0;
    std::int64_t radius = 0;
    std::string table;
    std::vector<std::string> columns;
    bool with_schema = false;
    std::int64_t z0 = 0;
    std::int64_t z1 = 0;
    std::uint8_t dims = 2;
    std::optional<std::uint64_t> limit;
    std::optional<ChunkCoord> after;
    // SCALE k USING reduction: one cell per k blocks on every active axis.
    std::optional<ChunkFormScale> scale;
    // BLOCKS x0 y0 TO x1 y1: x0 to z1 are block coordinates.
    bool blocks = false;
    // WHERE (expr.hpp): only the present blocks for which it is TRUE.
    std::shared_ptr<const expr::Expression> where;
    bool allow_scan = false;
    ChunkAreaClip within{};
};

// Table-wide value lookup; the cursor is the one returned by the last page.
struct GetBlockValues {
    std::string table{};
    std::vector<std::string> columns{};
    std::shared_ptr<const expr::Expression> where{};
    std::optional<std::uint64_t> limit{};
    std::optional<std::string> after{};
    bool allow_scan = false;
    // RANGE n: a range of a sharded table.
    std::optional<std::uint64_t> range{};
};

// One function of AGGREGATE; `column` is empty for COUNT(*) only.
struct AggregateFunction {
    enum class Kind : std::uint8_t { kCount, kSum, kMin, kMax, kAvg };
    Kind kind = Kind::kCount;
    std::string column;
    friend bool operator==(const AggregateFunction&, const AggregateFunction&) = default;
};
// AGGREGATE over a chunk range or ball; CHUNK c is the range from c to c.
struct Aggregate {
    bool around = false;
    std::int64_t x0 = 0;
    std::int64_t y0 = 0;
    std::int64_t x1 = 0;
    std::int64_t y1 = 0;
    std::int64_t radius = 0;
    std::string table;
    std::vector<AggregateFunction> functions;
    bool by_chunk = false;
    std::int64_t z0 = 0;
    std::int64_t z1 = 0;
    std::uint8_t dims = 2;
    // WHERE (expr.hpp): only the present blocks for which it is TRUE.
    std::shared_ptr<const expr::Expression> where;
    // BLOCKS x0 y0 TO x1 y1: x0 to z1 are block coordinates.
    bool blocks = false;
    ChunkAreaClip within{};
};

// CHECK [name] (expr): the condition's text as written, trimmed.
struct CheckDefinition {
    std::optional<std::string> name;
    std::string expression;
};
struct ColumnDefinition {
    std::string name;
    ColumnType type;
    bool nullable = false;
    bool required = false;
    std::optional<Literal> default_value;
    // DEFAULT COMMIT_TIME, in place of a default value.
    bool default_commit_time = false;
    // Block columns of CREATE TABLE only.
    std::vector<CheckDefinition> checks{};
};
struct Option {
    std::string name;
    Literal value;
};
struct HelloRequest {
    std::uint64_t protocol = 0U;
    std::optional<std::string> user;
    std::vector<Option> options;
    std::size_t parameters = 0U;
};
struct CreateTable {
    std::string table;
    std::vector<ColumnDefinition> columns;
    std::uint32_t chunk_width = 16;
    std::uint32_t chunk_height = 16;
    std::optional<std::pair<std::uint32_t, std::uint32_t>> large;
    std::vector<Option> options;
    bool if_not_exists = false;
    std::uint32_t chunk_depth = 1;
    std::uint32_t large_depth = 1;
    std::uint8_t dims = 2;
    std::vector<ColumnDefinition> chunk_columns;
    // CHECK clauses after the columns.
    std::vector<CheckDefinition> checks{};
    // IN MAP m: a sharded table with a part in each range of the map.
    std::optional<std::string> map{};
    // ID '...' after the map: the same for this table in every group.
    std::optional<StoreId> id{};
};
struct AddColumn {
    ColumnDefinition column;
    bool if_not_exists = false;
    bool chunk_column = false;
};
struct DropColumn {
    std::string column;
    bool if_exists = false;
    bool chunk_column = false;
};
struct RenameColumn {
    std::string column;
    std::string new_name;
    bool chunk_column = false;
};
struct AlterColumnType {
    std::string column;
    ColumnType type;
    // Without USING: widen, or narrow after checking every value.
    std::optional<Conversion> conversion;
};
struct SetOption {
    Option option;
};
// ALTER COLUMN c SET DEFAULT v | DROP DEFAULT | SET NULL | DROP NULL |
// SET REQUIRED | DROP REQUIRED.
struct AlterColumnAttribute {
    enum class Change : std::uint8_t { kSetDefault, kDropDefault, kSetNull, kDropNull, kSetRequired, kDropRequired };
    std::string column;
    Change change = Change::kSetDefault;
    // kSetDefault only: the value, or none for DEFAULT COMMIT_TIME.
    std::optional<Literal> value{};
};
// RENAME TO: the table's new name.
struct RenameTable {
    std::string new_name;
};
// ADD CHECK [name] (expr), DROP CHECK [IF EXISTS] name.
struct AddCheck {
    CheckDefinition check;
};
struct DropCheck {
    std::string name;
    bool if_exists = false;
};
// AT DEFINITION '...' after the name of a sharded table: the key of the definition that
// the statement changes (DefinitionKey), in this struct and those below.
struct AlterTable {
    std::string table;
    std::optional<StoreId> at_definition{};
    std::variant<AddColumn, DropColumn, RenameColumn, AlterColumnType, SetOption, AlterColumnAttribute, RenameTable,
        AddCheck, DropCheck>
        change;
};
struct CreateIndex {
    std::string table{};
    std::string name{};
    std::string column{};
    bool if_not_exists = false;
    std::uint32_t prefix = 0U;
    std::optional<StoreId> at_definition{};
};
struct DropIndex {
    std::string table{};
    std::string name{};
    bool if_exists = false;
    std::optional<StoreId> at_definition{};
};

struct DropTable {
    std::string table;
    bool if_exists = false;
    // ID '...': only the sharded table with this ID.
    std::optional<StoreId> id{};
};
struct ShowTables {};
// Runs the recovery a restart runs, for one fenced table.
struct RecoverTable {
    std::string table;
};
struct CreateSlot {
    std::string name;
    std::string table;
    bool if_not_exists = false;
    // Empty for the whole table; AREA ..., AREA ... gives several.
    std::vector<FeedArea> areas{};
    std::optional<std::vector<std::string>> columns{};
    bool no_before = false;
    bool chunks = false;
    std::optional<std::string> owner{};
    // PARTITIONS n, 1 to 256.
    std::optional<std::uint32_t> partitions{};
    std::vector<std::string> channels{};
    std::optional<StoreId> if_epoch{};
    std::optional<StoreId> at_definition{};
};
struct DropSlot {
    std::string name;
    std::string table;
    bool if_exists = false;
    std::optional<StoreId> if_epoch{};
    std::optional<StoreId> at_definition{};
};
struct ShowSlots {
    std::optional<std::string> table;
    // Only slots whose names start with it.
    std::optional<std::string> prefix{};
};
struct Describe {
    std::string table;
    // RANGE n: a range of a sharded table.
    std::optional<std::uint64_t> range{};
};
struct FlushWal {};
struct Backup {
    // A path selects BACKUP TO; no path selects BACKUP STREAM.
    std::optional<std::string> path{};
    // SKIP DAMAGED: leave out chunks whose files fail their checks.
    bool skip_damaged = false;
};
// Restores table `table` of a completed backup as a new table `name`
// (docs/design/RESTORE_TABLE.md); without AS, `name` is `table`.
struct RestoreTable {
    std::string table;
    std::string path;
    std::string name;
    // Also when the table holds only its part of a cross-table transaction.
    bool allow_split = false;
};
// Exchanges the names of two tables atomically.
struct SwapTables {
    std::string first;
    std::string second;
};
struct ShowMetrics {};
struct ShowStatus {};
struct ShowReplicationGroup {};
// Makes this replication group the one that has the maps of a new cluster.
struct CreateCluster {
    // The name of this group in the cluster.
    std::string group{};
    bool if_not_exists = false;
};
struct CreateRangeMap {
    std::string map{};
    std::uint8_t dims = 2U;
    bool if_not_exists = false;
};
struct ShowCluster {};
// Asks a server of another group for its group and its leader.
struct ClusterProbe {};
struct ShowRangeMap {
    std::string map{};
    // FOR: the map of this table, and no name of a map.
    std::string table{};
};
struct AlterReplicationGroup {
    enum class Change { kAdd, kRemove, kReplace, kTransfer };
    Change change = Change::kAdd;
    // Empty for a transfer.
    std::string member{};
    // REPLACE ... WITH: the learner that takes the vote. TRANSFER ... TO: the next
    // leader, or absent for the best one.
    std::optional<std::string> successor{};
    // AT CONFIGURATION: the configuration index that the sender has seen.
    std::optional<std::uint64_t> configuration{};
};
struct ReplicationRpc {
    bool vote = false;
    // The leader asks the receiver to campaign at once.
    bool transfer = false;
    std::string instance{};
    std::uint64_t term = 0;
    std::uint64_t previous_term = 0;
    std::uint64_t previous_index = 0;
    std::string prefix{};
    std::uint64_t commit = 0;
    // A checked batch of entries after the preceding position. With `snapshot`
    // an election record that states the members there.
    Parameter payload{};
    bool snapshot = false;
};
struct ReplicationHello {
    std::string group;
    std::string identity;
    std::string genesis;
    // The record that the sender has of itself.
    Parameter member;
};
// Asks a server whether it is in a group or waits for one.
struct ReplicationProbe {};
// A server without a group asks for a place in that of the receiver.
struct ReplicationJoin {
    // Empty for any group.
    std::string group;
    // What the program of the sender can store and open.
    std::uint64_t entry_version = 0;
    std::uint64_t known_features = 0;
    // The record of the sender, which no entry has admitted yet.
    Parameter member;
    // Without it the member wants a vote once it has caught up.
    bool learner = false;
};
// The leader offers an index that this member shall build before the log has it,
// and asks how far it is.
struct ReplicationPrepare {
    std::string instance{};
    std::uint64_t term = 0;
    // A change entry that alters the indexes of one table.
    Parameter change{};
};
// A part of the leader's directory: its snapshot, or a piece of a table tree.
struct ReplicationFetch {
    // The snapshot of this term, at this index or above.
    std::uint64_t term = 0U;
    std::uint64_t index = 0U;
    std::uint64_t offset = 0U;
    // A table tree by its digest in hex. Term and index are then unused.
    std::string tree{};
    // The record of the first file, or absent for the records themselves.
    std::optional<std::uint64_t> record{};
    // The server also applies its own piece bound.
    std::uint64_t limit = std::numeric_limits<std::uint64_t>::max();
};
struct ShowAppliedCatalog {};
struct ShowConnections {};
struct Cancel { std::uint64_t id = 0U; };
struct KillConnection { std::uint64_t id = 0U; };
struct EnableFeature { std::string name; };
// Loads the TLS certificate and key again from the configured files.
struct ReloadTls {};
// Answers +PONG: for health checks.
struct Ping {};
struct Watch {
    // WATCH CATALOG [AFTER epoch revision] sets `catalog` and optionally `after`.
    // WATCH AREA ...: `table` is empty and only `areas` is given; it replaces
    // the areas of the watch open on the connection.
    bool catalog = false;
    std::string table;
    std::optional<std::vector<std::string>> columns{};
    bool no_before = false;
    bool chunks = false;
    std::optional<std::string> slot{};
    // Empty for the whole table; AREA ..., AREA ... gives several.
    std::vector<FeedArea> areas{};
    std::optional<FeedPosition> after{};
    std::optional<std::uint64_t> ack_timeout_ms{};
    bool takeover = false;
    // PARTITION p, ...: manually claimed partitions; empty for the whole slot.
    std::vector<std::uint16_t> partitions{};
    bool replication = false;
    std::vector<std::string> channels{};
    std::optional<std::string> member{};
    // RANGE n: a range of a sharded table.
    std::optional<std::uint64_t> range{};
};
struct Unwatch {};
struct Ack {
    std::uint64_t revision = 0;
    std::string generation{};
};
// User statements (docs/design/USERS_DESIGN.md). A verifier is a parameter or a
// text literal; never a password.
struct CreateUser {
    std::string user;
    Literal verifier;
    bool manages_users = false;
    bool requires_channel_binding = false;
    bool if_not_exists = false;
};
// Exactly one change is set: the verifier, the added verifier,
// drop_old_verifier, manages_users, the limits or requires_channel_binding.
struct AlterUser {
    std::string user;
    std::optional<Literal> verifier;
    // ADD VERIFIER: a second verifier the user logs in with besides its own.
    std::optional<Literal> added_verifier;
    // DROP OLD VERIFIER: the added verifier becomes the only one.
    bool drop_old_verifier = false;
    std::optional<bool> manages_users;
    std::optional<std::uint64_t> max_connections{};
    std::optional<std::uint64_t> statements_per_sec{};
    std::optional<bool> requires_channel_binding;
};
struct DropUser {
    std::string user;
    bool if_exists = false;
};
// GRANT, or REVOKE when `revoke`.
struct GrantRight {
    bool revoke = false;
    // Table rights are hierarchical. A list grants its highest right or
    // revokes its lowest right, so the registry publishes the whole list
    // once. Absent when the list names server rights only.
    std::optional<Right> right;
    // ServerRight bits; the parser accepts them ON * only.
    std::uint8_t server_rights = 0U;
    // A table name, a prefix grant `p*`, or kEveryTable.
    std::string table;
    std::string user;
};
struct ShowUsers {};
// Transactions (docs/design/TRANSACTIONS_DESIGN.md).
// BEGIN READ ONLY: reads only, without a read set (docs/reference/transactions/transaction-statements.md).
struct Begin {
    bool read_only = false;
    Parameter tag{};
    // ID $n; index 0 without it.
    Parameter id{};
};
struct Commit {};
struct Rollback {};
// SHOW COMMIT $1: the retained result of the session user's commit with that ID.
struct ShowCommit {
    Parameter id{};
};
// Inclusive BLOCKS endpoints in block coordinates.
struct ScanBlockRange {
    ChunkCoord first{};
    ChunkCoord last{};
    std::uint8_t dims = 2;
};
// The populated chunks of table, ordered by every active coordinate axis.
struct ScanChunks {
    std::string table;
    std::optional<std::pair<std::int64_t, std::int64_t>> after;
    std::optional<std::uint64_t> limit;
    std::int64_t after_z = 0;
    std::uint8_t dims = 2;
    std::optional<std::uint64_t> since;
    bool with_data = false;
    std::vector<std::string> columns;
    // WHERE (expr.hpp): only the present blocks for which it is TRUE.
    std::shared_ptr<const expr::Expression> where;
    // AREA a TO b or AREA AROUND c RADIUS r [WITHIN a TO b]: only the chunks inside it.
    bool has_area = false;
    ChunkAreaSelector area{};
    // BLOCKS a TO b: clip the blocks in each intersecting chunk.
    std::optional<ScanBlockRange> blocks{};
    // RANGE n: a range of a sharded table.
    std::optional<std::uint64_t> range{};
};

struct PromoteTable {
    std::string table;
};

using MigrationStatement = std::variant<CreateTable, AlterTable, DropTable, GrantRight, CreateSlot, DropSlot>;
// A migration of several steps is one unit (docs/reference/migrations/migrate.md#steps):
// `statement` is its first step and `then` the steps after it, in order.
inline constexpr std::size_t kMaxMigrationSteps = 64U;
struct Migrate { std::string name; std::string text; MigrationStatement statement; std::vector<MigrationStatement> then; };
struct ShowMigrations {};
struct CompactTombstones {
    std::string table;
    std::uint64_t before = 0U;
    // RANGE n: a range of a sharded table.
    std::optional<std::uint64_t> range{};
};
struct ShowTableStats {
    std::string table;
    // RANGE n: a range of a sharded table.
    std::optional<std::uint64_t> range{};
};
// APPLY $1: one WATCH t REPLICATION push (docs/design/REPLICATION_APPLY.md).
struct Apply {
    enum class Kind { kTable, kCatalog, kGroup };
    Parameter push;
    Kind kind = Kind::kTable;
};
// Checks the files of every chunk of `table`, or of those `area` selects, as
// chunkdb_verify does, while the table serves.
struct CheckTable {
    std::string table;
    std::optional<ChunkAreaSelector> area;
    // RANGE n: a range of a sharded table.
    std::optional<std::uint64_t> range{};
};

using Statement = std::variant<
    GetBlock,
    SetBlock,
    DeleteBlock,
    GetChunk,
    SetChunk,
    SetChunks,
    WriteArea,
    CopyArea,
    GetArea,
    Aggregate,
    CreateTable,
    AlterTable,
    DropTable,
    ShowTables,
    RecoverTable,
    Describe,
    FlushWal,
    Backup,
    RestoreTable,
    SwapTables,
    ShowMetrics,
    ShowStatus,
    ShowReplicationGroup,
    CreateCluster,
    CreateRangeMap,
    ShowCluster,
    ClusterProbe,
    ShowRangeMap,
    AlterReplicationGroup,
    ReplicationRpc,
    ReplicationHello,
    ReplicationProbe,
    ReplicationJoin,
    ReplicationPrepare,
    ReplicationFetch,
    ShowConnections,
    Cancel,
    KillConnection,
    EnableFeature,
    ReloadTls,
    Ping,
    ScanChunks,
    CreateUser,
    AlterUser,
    DropUser,
    GrantRight,
    ShowUsers,
    Begin,
    Commit,
    Rollback,
    Watch,
    Unwatch,
    CreateSlot,
    DropSlot,
    ShowSlots,
    Ack,
    Migrate,
    ShowMigrations,
    CompactTombstones,
    ShowTableStats,
    Apply,
    CheckTable,
    GetBlockPoints,
    GetBlockValues,
    CreateIndex,
    DropIndex,
    PromoteTable,
    ShowAppliedCatalog,
    ShowCommit>;

struct Parsed {
    Statement statement;
    // The parameter frames that follow the line: $1 to $parameters, each used.
    std::size_t parameters = 0;
    // EXPLAIN: report how `statement`, a read of an area or by value, will run
    // instead of running it. A flag, so every rule for the read also holds here.
    bool explain = false;
};

// Whether `line` has a `$` outside quotes, so frames may follow it; a line
// that does not parse still tells the server whether to expect them.
[[nodiscard]] bool MayHaveParameters(std::string_view line) noexcept;
// Counts token occurrences, not their indices, even in invalid statements.
[[nodiscard]] std::size_t CountParameterTokens(std::string_view line) noexcept;

// Parses one statement (docs/CQL.md). Throws ParseError naming the
// first token that does not fit, with its 1-based column.
[[nodiscard]] Parsed Parse(std::string_view line);
[[nodiscard]] ColumnType ParseColumnType(std::string_view text);
// The steps of a recorded MIGRATE statement: one statement, or several
// separated by `;`. On success, step_texts receives the source text of each
// step without its surrounding spaces and tabs. Throws ParseError as MIGRATE does.
[[nodiscard]] std::vector<Statement> ParseMigrationSteps(std::string_view text,
                                                         std::vector<std::string>* step_texts = nullptr);
// How AGGREGATE names `function` in its reply and errors: `count(*)`,
// `count(a)`, `sum(a)`, `min(a)`, `max(a)` or `avg(a)`.
[[nodiscard]] std::string AggregateFunctionName(const AggregateFunction& function);
// The USER field of a member of the server's replication group. The dot keeps it
// apart from every user, whose name is one word.
inline constexpr std::string_view kPeerLogin = "chunkdb.peer";
// The same for another group of the server's cluster.
inline constexpr std::string_view kClusterLogin = "chunkdb.cluster";
// If supplied, parsed_user receives the complete USER field for audit
// validation, even if that field or a later part of HELLO fails to parse.
[[nodiscard]] HelloRequest ParseHello(std::string_view line, std::string* parsed_user = nullptr);

}  // namespace chunkdb::cql
