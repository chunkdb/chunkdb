#include "migrations_records.hpp"

#include <algorithm>
#include <array>
#include <fstream>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>
#include <type_traits>

#include "checkpoint.hpp"
#include "statement_control.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "store_manifest.hpp"
#include "users.hpp"
#include "chunk_coordinate_index.hpp"

namespace chunkdb {
namespace {
using Bytes = std::vector<std::uint8_t>;
constexpr std::array<std::uint8_t, 4> kRecordsMagic{'C', 'K', 'M', 'L'};
constexpr std::array<std::uint8_t, 4> kJournalMagic{'C', 'K', 'M', 'J'};
constexpr std::size_t kMaxRecords = 16384U;
constexpr std::size_t kMaxStatement = 65536U;
constexpr std::size_t kMaxFiles = 5U;

[[noreturn]] void Bad(const std::string& why) { throw std::runtime_error("invalid migration metadata: " + why); }
bool Zero(const StoreId& id) { return std::all_of(id.begin(), id.end(), [](auto b) { return b == 0U; }); }

bool ValidName(std::string_view name) {
    if (name.empty() || name.size() > 63U) return false;
    for (std::size_t i = 0; i < name.size(); ++i) {
        const char c = name[i];
        if (c != '_' && !(c >= 'a' && c <= 'z') && !(i > 0U && c >= '0' && c <= '9')) return false;
    }
    return true;
}

void ValidateRecord(const MigrationRecord& record) {
    RequireValidMigrationName(record.name);
    if (!record.user.empty() && !ValidName(record.user)) Bad("applying user");
    if (record.applied_ms == 0U || record.applied_ms > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()))
        Bad("application time");
    if (record.statement.empty() || record.statement.size() > kMaxStatement ||
        record.statement.find_first_of(std::string("\r\n\0", 3)) != std::string::npos) Bad("statement size or line break");
    if (!IsUtf8({reinterpret_cast<const std::uint8_t*>(record.statement.data()), record.statement.size()}))
        Bad("statement is not UTF-8");
}

void PutBytes(Bytes& out, const Bytes& bytes) {
    if (bytes.size() > kMaxMigrationRecordsBytes) Bad("participant size");
    WriteLe32(out, static_cast<std::uint32_t>(bytes.size()));
    out.insert(out.end(), bytes.begin(), bytes.end());
}
void PutString(Bytes& out, std::string_view text) {
    WriteLe32(out, static_cast<std::uint32_t>(text.size()));
    out.insert(out.end(), text.begin(), text.end());
}
void PutRecord(Bytes& out, const MigrationRecord& record) {
    PutString(out, record.name);
    WriteLe64(out, record.applied_ms);
    PutString(out, record.user);
    PutString(out, record.statement);
}

class Reader {
  public:
    Reader(const Bytes& bytes, const std::array<std::uint8_t, 4>& magic, std::size_t limit) : bytes_(bytes) {
        if (bytes.size() < 12U || bytes.size() > limit) Bad("file size");
        end_ = bytes.size() - 4U;
        if (!std::equal(magic.begin(), magic.end(), bytes.begin()) || ReadLe16(bytes, 4U) != 1U ||
            ReadLe16(bytes, 6U) != 0U) Bad("magic, version or reserved field");
        if (ReadLe32(bytes, end_) != Crc32(bytes.data(), end_)) Bad("checksum");
    }
    std::uint8_t Byte() { Need(1U); return bytes_[at_++]; }
    std::uint32_t U32() { Need(4U); const auto n = ReadLe32(bytes_, at_); at_ += 4U; return n; }
    std::uint64_t U64() { Need(8U); const auto n = ReadLe64(bytes_, at_); at_ += 8U; return n; }
    StoreId Id() {
        Need(16U); StoreId id{};
        std::copy_n(bytes_.begin() + static_cast<std::ptrdiff_t>(at_), 16U, id.begin()); at_ += 16U;
        return id;
    }
    Bytes Blob(std::size_t limit) {
        const auto size = U32();
        if (size > limit) Bad("field size");
        Need(size);
        Bytes result(bytes_.begin() + static_cast<std::ptrdiff_t>(at_),
                     bytes_.begin() + static_cast<std::ptrdiff_t>(at_ + size));
        at_ += size;
        return result;
    }
    std::string String(std::size_t limit) { const auto bytes = Blob(limit); return {bytes.begin(), bytes.end()}; }
    MigrationRecord Record() {
        MigrationRecord record;
        record.name = String(63U); record.applied_ms = U64();
        record.user = String(63U); record.statement = String(kMaxStatement);
        ValidateRecord(record); return record;
    }
    void End() const { if (at_ != end_) Bad("trailing bytes"); }
  private:
    void Need(std::size_t size) const { if (size > end_ - at_) Bad("truncated field"); }
    const Bytes& bytes_;
    std::size_t at_ = 8U;
    std::size_t end_ = 0;
};

Bytes Header(const std::array<std::uint8_t, 4>& magic) {
    Bytes bytes(magic.begin(), magic.end()); WriteLe16(bytes, 1U); WriteLe16(bytes, 0U); return bytes;
}
void Finish(Bytes& bytes, std::size_t limit) {
    if (bytes.size() > limit - 4U) Bad("file size");
    WriteLe32(bytes, Crc32(bytes));
}

std::optional<Bytes> ReadBytes(const std::filesystem::path& path, std::size_t limit) {
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error == std::errc::no_such_file_or_directory || (!error && status.type() == std::filesystem::file_type::not_found))
        return std::nullopt;
    if (error) throw std::filesystem::filesystem_error("cannot inspect migration metadata", path, error);
    if (status.type() != std::filesystem::file_type::regular) Bad("participant is not a regular file: " + path.string());
    const auto size = std::filesystem::file_size(path);
    if (size > limit) Bad("participant size: " + path.string());
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::runtime_error("cannot read " + path.string());
    Bytes bytes(static_cast<std::size_t>(size));
    if (size != 0U) input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(size));
    if (!input || input.peek() != std::char_traits<char>::eof()) Bad("participant changed while reading: " + path.string());
    if (input.bad()) throw std::runtime_error("cannot read " + path.string());
    return bytes;
}

void SafePath(const std::filesystem::path& root, const std::string& relative) {
    auto path = root;
    for (const auto& part : std::filesystem::path(relative)) {
        path /= part;
        std::error_code error;
        const auto status = std::filesystem::symlink_status(path, error);
        if (error && error != std::errc::no_such_file_or_directory)
            throw std::filesystem::filesystem_error("cannot inspect migration path", path, error);
        if (status.type() == std::filesystem::file_type::symlink) Bad("symlink participant: " + path.string());
    }
}

void ValidateImage(const MigrationJournal& journal, const std::string& path, const Bytes& image) {
    if (path == kMigrationsFileName) {
        (void)DecodeMigrationRecords(image, journal.data_dir_id);
    } else if (path == kDataDirManifestFileName) {
        const auto manifest = ParseDataDirManifest(image);
        if (manifest.data_dir_id != journal.data_dir_id || (manifest.features.incompat & kFeatureMigrations) == 0U)
            Bad("data-directory identity or migration feature");
        RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
    } else if (path == kUsersFileName) {
        (void)DecodeUsers(image);
    } else if (path == "tables/" + journal.table + "/" + std::string(kStoreManifestFileName)) {
        const auto manifest = ParseStoreManifest(image);
        if (manifest.store_id != journal.table_id) Bad("table participant identity");
        RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
    } else if (path == "tables/" + journal.table + "/" + std::string(kFeedSlotsFileName)) {
        const auto records = ParseFeedSlotRecords(image, journal.table_id);
        const auto manifest_path = "tables/" + journal.table + "/" + std::string(kStoreManifestFileName);
        const auto at = std::find_if(journal.files.begin(), journal.files.end(),
            [&](const auto& file) { return file.path == manifest_path; });
        if (at != journal.files.end()) {
            const auto manifest = ParseStoreManifest(at->after);
            if (manifest.store_id != journal.table_id || manifest.geometry.dims != records.dims)
                Bad("slot participant dimensionality differs from table");
        }
    } else if (path == "tables/" + journal.table + "/" + std::string(kChunkIndexFileName)) {
        if (journal.directory_action != MigrationDirectoryAction::kCreate) Bad("index participant outside table creation");
        const auto manifest_path = "tables/" + journal.table + "/" + std::string(kStoreManifestFileName);
        const auto at = std::find_if(journal.files.begin(), journal.files.end(),
            [&](const auto& file) { return file.path == manifest_path; });
        if (at == journal.files.end()) Bad("index participant has no table manifest");
        const auto manifest = ParseStoreManifest(at->after);
        if (manifest.store_id != journal.table_id) Bad("index participant table identity");
        const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
        std::istringstream input(std::string(image.begin(), image.end()), std::ios::binary);
        const auto inventory = ReadIndexInventory(input, image.size(), geometry, journal.table_id);
        if (inventory.count != 0U || inventory.generation != 1U || inventory.compaction_pending ||
            inventory.retained_deletion_floor != 0U || inventory.compaction_through != 0U)
            Bad("new table index is not an initial empty inventory");
    } else {
        Bad("participant path");
    }
}

bool LedgerOnly(const MigrationJournal& journal) {
    return journal.directory_action == MigrationDirectoryAction::kNone && journal.files.size() == 1U &&
           journal.files.front().path == kMigrationsFileName;
}

bool ConditionalNoOp(const cql::Statement& statement) {
    if (const auto* create = std::get_if<cql::CreateTable>(&statement)) return create->if_not_exists;
    if (const auto* drop = std::get_if<cql::DropTable>(&statement)) return drop->if_exists;
    if (const auto* create = std::get_if<cql::CreateSlot>(&statement)) return create->if_not_exists;
    if (const auto* drop = std::get_if<cql::DropSlot>(&statement)) return drop->if_exists;
    if (const auto* alter = std::get_if<cql::AlterTable>(&statement)) {
        if (const auto* add = std::get_if<cql::AddColumn>(&alter->change)) return add->if_not_exists;
        if (const auto* drop = std::get_if<cql::DropColumn>(&alter->change)) return drop->if_exists;
        if (const auto* drop = std::get_if<cql::DropCheck>(&alter->change)) return drop->if_exists;
    }
    return false;
}

// The participants one recorded statement needs and may have.
void ValidateStatement(const MigrationJournal& journal, bool no_op, std::set<std::string>* required,
                       std::set<std::string>* allowed, bool* new_slots) {
    const auto parsed = cql::Parse(journal.record.statement);
    if (parsed.parameters != 0U ||
        !(std::holds_alternative<cql::CreateTable>(parsed.statement) ||
          std::holds_alternative<cql::AlterTable>(parsed.statement) ||
          std::holds_alternative<cql::DropTable>(parsed.statement) ||
          std::holds_alternative<cql::GrantRight>(parsed.statement) ||
          std::holds_alternative<cql::CreateSlot>(parsed.statement) ||
          std::holds_alternative<cql::DropSlot>(parsed.statement))) Bad("unsupported pending statement or parameters");
    const auto& statement = parsed.statement;
    if (no_op) {
        if (!ConditionalNoOp(statement)) Bad("ledger-only statement is not conditional DDL");
        const auto table = std::visit([](const auto& inner) -> std::string {
            using T = std::decay_t<decltype(inner)>;
            if constexpr (std::is_same_v<T, cql::CreateTable> || std::is_same_v<T, cql::DropTable> ||
                          std::is_same_v<T, cql::AlterTable> || std::is_same_v<T, cql::CreateSlot> || std::is_same_v<T, cql::DropSlot>)
                return inner.table;
            return {};
        }, statement);
        if (!IsValidTableName(table)) Bad("conditional statement table name");
        if (std::holds_alternative<cql::DropTable>(statement)) {
            if (!journal.table.empty() || !Zero(journal.table_id)) Bad("absent table no-op identity");
        } else if (journal.table != table) Bad("conditional statement table identity");
    } else if (const auto* create = std::get_if<cql::CreateTable>(&statement)) {
        if (journal.directory_action != MigrationDirectoryAction::kCreate || journal.table != create->table)
            Bad("CREATE TABLE participants");
    } else if (const auto* drop = std::get_if<cql::DropTable>(&statement)) {
        if (journal.directory_action != MigrationDirectoryAction::kDrop || journal.table != drop->table)
            Bad("DROP TABLE participants");
    } else {
        if (journal.directory_action != MigrationDirectoryAction::kNone) Bad("unexpected directory action");
        const auto table = std::visit([](const auto& inner) -> std::string {
            using T = std::decay_t<decltype(inner)>;
            if constexpr (std::is_same_v<T, cql::AlterTable> || std::is_same_v<T, cql::CreateSlot> || std::is_same_v<T, cql::DropSlot>)
                return inner.table;
            return {};
        }, statement);
        if (journal.table != table) Bad("statement table differs from participants");
    }
    const std::string manifest_path = "tables/" + journal.table + "/" + std::string(kStoreManifestFileName);
    const std::string slots_path = "tables/" + journal.table + "/" + std::string(kFeedSlotsFileName);
    const std::string index_path = "tables/" + journal.table + "/" + std::string(kChunkIndexFileName);
    if (no_op) {
        // Existing objects are validation-only: completion writes the ledger,
        // never the manifest, slot records or an unchanged table directory.
    } else if (std::holds_alternative<cql::CreateTable>(statement) || std::holds_alternative<cql::AlterTable>(statement)) {
        required->insert(manifest_path);
        if (std::holds_alternative<cql::CreateTable>(statement)) required->insert(index_path);
    } else if (std::holds_alternative<cql::DropTable>(statement)) {
        required->insert(std::string(kDataDirManifestFileName));
        allowed->insert(kUsersFileName);
    } else if (std::holds_alternative<cql::GrantRight>(statement)) {
        required->insert(kUsersFileName);
    } else if (std::holds_alternative<cql::CreateSlot>(statement)) {
        required->insert(manifest_path); required->insert(slots_path);
    } else if (std::holds_alternative<cql::DropSlot>(statement)) {
        required->insert(slots_path);
    }
    *new_slots = std::holds_alternative<cql::CreateSlot>(statement);
}

// The table a step of a migration names; a grant's table for GRANT and REVOKE.
std::string StepTable(const cql::Statement& step) {
    return std::visit([](const auto& inner) -> std::string {
        using T = std::decay_t<decltype(inner)>;
        if constexpr (std::is_same_v<T, cql::CreateTable> || std::is_same_v<T, cql::AlterTable> || std::is_same_v<T, cql::GrantRight> ||
                      std::is_same_v<T, cql::CreateSlot> || std::is_same_v<T, cql::DropSlot>)
            return inner.table;
        return {};
    }, step);
}

// The participants a migration of several steps needs and may have: the
// files of its one table and the users file, each changed by any step.
void ValidateUnit(const MigrationJournal& journal, const std::vector<cql::Statement>& steps, bool no_op,
                  std::set<std::string>* required, std::set<std::string>* allowed, bool* new_slots) {
    const auto any = [&](auto predicate) { return std::any_of(steps.begin(), steps.end(), predicate); };
    for (std::size_t i = 0; i < steps.size(); ++i) {
        const auto& step = steps[i];
        if (!(std::holds_alternative<cql::CreateTable>(step) || std::holds_alternative<cql::AlterTable>(step) ||
              std::holds_alternative<cql::GrantRight>(step) || std::holds_alternative<cql::CreateSlot>(step) ||
              std::holds_alternative<cql::DropSlot>(step))) Bad("unsupported pending migration step");
        if (std::holds_alternative<cql::CreateTable>(step) && i != 0U) Bad("CREATE TABLE after the first migration step");
        if (StepTable(step) != StepTable(steps.front())) Bad("migration steps name different tables");
    }
    const bool grants_only = !any([](const auto& step) { return !std::holds_alternative<cql::GrantRight>(step); });
    if (grants_only) {
        if (!journal.table.empty()) Bad("grant steps with a table participant");
    } else if (journal.table != StepTable(steps.front()) || !IsValidTableName(journal.table)) {
        Bad("migration steps table differs from participants");
    }
    const auto* create = std::get_if<cql::CreateTable>(&steps.front());
    const bool creates_table = journal.directory_action == MigrationDirectoryAction::kCreate;
    if (journal.directory_action == MigrationDirectoryAction::kDrop ||
        (creates_table && !create) || (!creates_table && create && !create->if_not_exists))
        Bad("unexpected directory action");
    if (no_op) {
        if (!std::all_of(steps.begin(), steps.end(), [](const auto& step) { return ConditionalNoOp(step); }))
            Bad("ledger-only steps are not all conditional DDL");
        return;
    }
    const std::string manifest_path = "tables/" + journal.table + "/" + std::string(kStoreManifestFileName);
    const std::string slots_path = "tables/" + journal.table + "/" + std::string(kFeedSlotsFileName);
    const std::string index_path = "tables/" + journal.table + "/" + std::string(kChunkIndexFileName);
    if (creates_table) {
        required->insert(manifest_path);
        required->insert(index_path);
    }
    for (const auto& step : steps) {
        if (std::holds_alternative<cql::GrantRight>(step)) {
            required->insert(kUsersFileName);
        } else if (std::holds_alternative<cql::AlterTable>(step)) {
            allowed->insert(manifest_path);
            if (!ConditionalNoOp(step)) required->insert(manifest_path);
        } else if (std::holds_alternative<cql::CreateSlot>(step) || std::holds_alternative<cql::DropSlot>(step)) {
            if (creates_table) Bad("slot step on a table created by the migration");
            allowed->insert(slots_path);
            if (!ConditionalNoOp(step)) required->insert(slots_path);
            *new_slots |= std::holds_alternative<cql::CreateSlot>(step);
        }
    }
    // A slot after-image carries the manifest to bind redo to the table.
    if (std::any_of(journal.files.begin(), journal.files.end(), [&](const auto& file) { return file.path == slots_path; }))
        required->insert(manifest_path);
}

std::vector<cql::Statement> ValidateStructure(const MigrationJournal& journal) {
    if (Zero(journal.data_dir_id)) Bad("zero data-directory identity");
    ValidateRecord(journal.record);
    if (journal.directory_action != MigrationDirectoryAction::kNone &&
        journal.directory_action != MigrationDirectoryAction::kCreate &&
        journal.directory_action != MigrationDirectoryAction::kDrop) Bad("directory action");
    if (journal.table.empty()) {
        if (!Zero(journal.table_id) || journal.directory_action != MigrationDirectoryAction::kNone) Bad("missing table identity");
    } else if (!IsValidTableName(journal.table) || Zero(journal.table_id)) {
        Bad("table name or identity");
    }
    const bool no_op = LedgerOnly(journal);
    std::set<std::string> allowed{std::string(kMigrationsFileName)};
    std::set<std::string> required = allowed;
    // Whether the slot records may be new: CREATE SLOT may write the first.
    bool new_slots = false;
    std::vector<cql::Statement> steps;
    try {
        steps = cql::ParseMigrationSteps(journal.record.statement);
    } catch (const cql::ParseError&) {
        // Read as one statement below, which refuses it.
    }
    if (steps.size() > 1U) ValidateUnit(journal, steps, no_op, &required, &allowed, &new_slots);
    else ValidateStatement(journal, no_op, &required, &allowed, &new_slots);
    if (journal.directory_action == MigrationDirectoryAction::kNone) {
        if (!journal.operation_name.empty()) Bad("unexpected operation name");
    } else {
        const auto prefix = journal.table + ".";
        if (journal.operation_name.size() != prefix.size() + 16U || journal.operation_name.rfind(prefix, 0) != 0U ||
            !std::all_of(journal.operation_name.begin() + static_cast<std::ptrdiff_t>(prefix.size()),
                         journal.operation_name.end(), [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); }))
            Bad("operation name");
    }
    if (journal.files.empty() || journal.files.size() > kMaxFiles || journal.files.back().path != kMigrationsFileName)
        Bad("participant count or ledger order");
    std::set<std::string> paths;
    for (std::size_t i = 0; i < journal.files.size(); ++i) {
        const auto& file = journal.files[i];
        if (!paths.insert(file.path).second || file.after.size() > kMaxMigrationRecordsBytes ||
            (file.before && file.before->size() > kMaxMigrationRecordsBytes)) Bad("duplicate or oversized participant");
        if (file.path == kDataDirManifestFileName && i != 0U) Bad("version floor must precede directory publication");
        if (file.before) ValidateImage(journal, file.path, *file.before);
        ValidateImage(journal, file.path, file.after);
    }
    const std::string manifest_path = "tables/" + journal.table + "/" + std::string(kStoreManifestFileName);
    const std::string slots_path = "tables/" + journal.table + "/" + std::string(kFeedSlotsFileName);
    const std::string index_path = "tables/" + journal.table + "/" + std::string(kChunkIndexFileName);
    allowed.insert(required.begin(), required.end());
    if (!std::includes(paths.begin(), paths.end(), required.begin(), required.end()) ||
        !std::includes(allowed.begin(), allowed.end(), paths.begin(), paths.end())) Bad("missing or unrelated operation participant");
    for (const auto& file : journal.files) {
        if (file.path == kMigrationsFileName) continue;
        const bool created_file = journal.directory_action == MigrationDirectoryAction::kCreate &&
                                  (file.path == manifest_path || file.path == index_path);
        const bool newly_created = created_file || (new_slots && file.path == slots_path);
        if (created_file && file.before) Bad("new table has a before-image");
        if (!newly_created && !file.before) Bad("existing participant has no before-image");
    }
    const auto& ledger = journal.files.back();
    const auto before = ledger.before ? DecodeMigrationRecords(*ledger.before, journal.data_dir_id) : std::vector<MigrationRecord>{};
    const auto after = DecodeMigrationRecords(ledger.after, journal.data_dir_id);
    if (after.size() != before.size() + 1U || !std::equal(before.begin(), before.end(), after.begin()) || after.back() != journal.record)
        Bad("ledger is not the exact next append");
    return steps;
}

StoreManifest CheckDirectory(const std::filesystem::path& path, const StoreId& id, const std::optional<CommitOwnerScope>& scope) {
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error || status.type() != std::filesystem::file_type::directory) Bad("missing or invalid table directory: " + path.string());
    const auto image = ReadBytes(path / kStoreManifestFileName, kStoreManifestMaxSize);
    if (!image) Bad("directory table manifest: " + path.string());
    auto manifest = ParseStoreManifest(*image);
    if (manifest.store_id != id || manifest.commit_owner != scope) Bad("directory table identity or owner: " + path.string());
    return manifest;
}
bool Present(const std::filesystem::path& path) {
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error == std::errc::no_such_file_or_directory) return false;
    if (error) throw std::filesystem::filesystem_error("cannot inspect migration directory", path, error);
    return status.type() != std::filesystem::file_type::not_found;
}
}  // namespace

void RequireValidMigrationName(std::string_view name) {
    if (!ValidName(name)) throw std::invalid_argument("migration names are 1 to 63 bytes: [a-z_][a-z0-9_]*");
}

Bytes EncodeMigrationRecords(const StoreId& data_dir_id, const std::vector<MigrationRecord>& records) {
    if (Zero(data_dir_id)) Bad("ledger identity");
    if (records.size() > kMaxRecords)
        throw std::out_of_range("migration ledger record limit is " + std::to_string(kMaxRecords));
    auto bytes = Header(kRecordsMagic);
    bytes.insert(bytes.end(), data_dir_id.begin(), data_dir_id.end());
    WriteLe32(bytes, static_cast<std::uint32_t>(records.size()));
    std::set<std::string> names;
    for (const auto& record : records) {
        ValidateRecord(record);
        if (!names.insert(record.name).second) Bad("duplicate migration name");
        PutRecord(bytes, record);
        if (bytes.size() > kMaxMigrationRecordsBytes - 4U)
            throw std::out_of_range("migration ledger byte limit is " + std::to_string(kMaxMigrationRecordsBytes) + " bytes (16 MiB)");
    }
    Finish(bytes, kMaxMigrationRecordsBytes); return bytes;
}

std::vector<MigrationRecord> DecodeMigrationRecords(const Bytes& bytes, const StoreId& data_dir_id) {
    Reader reader(bytes, kRecordsMagic, kMaxMigrationRecordsBytes);
    const auto id = reader.Id();
    if (Zero(id) || id != data_dir_id) Bad("ledger data-directory identity");
    const auto count = reader.U32();
    if (count > kMaxRecords) Bad("ledger count");
    std::vector<MigrationRecord> records;
    std::set<std::string> names;
    for (std::uint32_t i = 0; i < count; ++i) {
        auto record = reader.Record();
        if (!names.insert(record.name).second) Bad("duplicate migration name");
        records.push_back(std::move(record));
    }
    reader.End(); return records;
}

std::vector<MigrationRecord> ReadMigrationRecords(const std::filesystem::path& root) {
    const auto bytes = ReadBytes(root / kMigrationsFileName, kMaxMigrationRecordsBytes);
    if (!bytes) return {};
    SafePath(root, std::string(kDataDirManifestFileName));
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest || (manifest->features.incompat & kFeatureMigrations) == 0U) Bad("ledger without migration feature");
    return DecodeMigrationRecords(*bytes, manifest->data_dir_id);
}

Bytes EncodeMigrationJournal(const MigrationJournal& journal) {
    ValidateStructure(journal);
    auto bytes = Header(kJournalMagic);
    bytes.insert(bytes.end(), journal.data_dir_id.begin(), journal.data_dir_id.end());
    PutRecord(bytes, journal.record);
    bytes.push_back(static_cast<std::uint8_t>(journal.directory_action));
    PutString(bytes, journal.table);
    bytes.insert(bytes.end(), journal.table_id.begin(), journal.table_id.end());
    PutString(bytes, journal.operation_name);
    WriteLe32(bytes, static_cast<std::uint32_t>(journal.files.size()));
    for (const auto& file : journal.files) {
        PutString(bytes, file.path); bytes.push_back(file.before ? 1U : 0U);
        if (file.before) PutBytes(bytes, *file.before);
        PutBytes(bytes, file.after);
        if (bytes.size() > kMaxMigrationJournalBytes - 4U) Bad("journal size");
    }
    Finish(bytes, kMaxMigrationJournalBytes); return bytes;
}

MigrationJournal DecodeMigrationJournal(const Bytes& bytes) {
    Reader reader(bytes, kJournalMagic, kMaxMigrationJournalBytes);
    MigrationJournal journal;
    journal.data_dir_id = reader.Id(); journal.record = reader.Record();
    journal.directory_action = static_cast<MigrationDirectoryAction>(reader.Byte());
    journal.table = reader.String(kMaxTableNameLength); journal.table_id = reader.Id();
    journal.operation_name = reader.String(kMaxTableNameLength + 17U);
    const auto count = reader.U32();
    if (count == 0U || count > kMaxFiles) Bad("participant count");
    for (std::uint32_t i = 0; i < count; ++i) {
        MigrationFileChange file;
        file.path = reader.String(128U);
        const auto present = reader.Byte();
        if (present > 1U) Bad("before-image presence");
        if (present != 0U) file.before = reader.Blob(kMaxMigrationRecordsBytes);
        file.after = reader.Blob(kMaxMigrationRecordsBytes);
        journal.files.push_back(std::move(file));
    }
    reader.End(); ValidateStructure(journal); return journal;
}

std::optional<MigrationJournal> ReadMigrationJournal(const std::filesystem::path& root) {
    const auto bytes = ReadBytes(root / kMigrationPendingFileName, kMaxMigrationJournalBytes);
    return bytes ? std::optional<MigrationJournal>(DecodeMigrationJournal(*bytes)) : std::nullopt;
}

void WriteMigrationJournal(const std::filesystem::path& root, const MigrationJournal& journal, bool* published) {
    AtomicWrite(root / kMigrationPendingFileName, EncodeMigrationJournal(journal), true, true, published,
                "CHUNKDB_FAILPOINT_MIGRATION_DECISION_SYNC_FAIL_ONCE", false, EnterStatementDecision);
}

void ValidateMigrationJournal(const std::filesystem::path& root, const MigrationJournal& journal) {
    auto steps = ValidateStructure(journal);
    SafePath(root, std::string(kDataDirManifestFileName));
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest || manifest->data_dir_id != journal.data_dir_id ||
        (manifest->features.incompat & kFeatureMigrations) == 0U) Bad("source data-directory identity or feature");
    RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite);
    if (journal.directory_action == MigrationDirectoryAction::kCreate) {
        for (const auto& entry : std::filesystem::directory_iterator(root / "tables")) {
            const auto name = entry.path().filename().string();
            if (!IsValidTableName(name) || name == journal.table ||
                entry.symlink_status().type() != std::filesystem::file_type::directory) continue;
            const auto other = ReadStoreManifest(entry.path());
            if (!other || other->store_id == journal.table_id) Bad("created table epoch collides with the existing inventory");
        }
    }
    if (journal.directory_action == MigrationDirectoryAction::kDrop && Present(root / kUsersFileName) &&
        std::none_of(journal.files.begin(), journal.files.end(), [](const auto& file) { return file.path == kUsersFileName; }))
        Bad("dropped table users participant is missing");
    const std::string table_path = "tables/" + journal.table;
    const std::string manifest_path = table_path + "/" + std::string(kStoreManifestFileName);
    const std::string slots_path = table_path + "/" + std::string(kFeedSlotsFileName);
    bool has_manifest = false;
    bool has_slots = false;
    for (const auto& file : journal.files) {
        SafePath(root, file.path);
        const bool is_manifest = file.path == manifest_path;
        has_manifest |= is_manifest;
        const auto validate_scope = [&](const Bytes& bytes) {
            if (file.path == kDataDirManifestFileName && ParseDataDirManifest(bytes).commit_owner != manifest->commit_owner)
                Bad("directory participant changes owner scope");
            if (is_manifest && ParseStoreManifest(bytes).commit_owner != manifest->commit_owner)
                Bad("table participant changes owner scope");
        };
        if (file.before) validate_scope(*file.before);
        validate_scope(file.after);
        if (file.path == slots_path) {
            has_slots = true;
            SafePath(root, manifest_path);
            const auto table = ReadStoreManifest(root / table_path);
            if (!table || table->store_id != journal.table_id) Bad("slot participant table identity");
            const auto manifest_file = std::find_if(journal.files.begin(), journal.files.end(),
                [&](const auto& participant) { return participant.path == manifest_path; });
            const auto check_slots = [&](const Bytes& image, const StoreManifest& owner) {
                const auto records = ParseFeedSlotRecords(image, journal.table_id, owner.geometry.dims);
                if (records.partition_format && (owner.features.incompat & kFeatureSlotPartitions) == 0U)
                    Bad("slot participant requires the slot_partitions feature");
            };
            if (manifest_file == journal.files.end()) {
                // DROP SLOT can leave the table manifest unchanged.
                if (file.before) check_slots(*file.before, *table);
                check_slots(file.after, *table);
            } else {
                if (file.before) {
                    if (!manifest_file->before) Bad("slot before-image has no table manifest before-image");
                    check_slots(*file.before, ParseStoreManifest(*manifest_file->before));
                }
                check_slots(file.after, ParseStoreManifest(manifest_file->after));
            }
        }
        const auto current = ReadBytes(root / file.path, kMaxMigrationRecordsBytes);
        if (current != file.before && (!current || *current != file.after)) Bad("participant differs from before and after: " + file.path);
        if (!current && journal.directory_action == MigrationDirectoryAction::kCreate &&
            (is_manifest || file.path == table_path + "/" + std::string(kChunkIndexFileName))) {
            const auto staged = ".chunkdb.staging/" + journal.operation_name + "/" + std::filesystem::path(file.path).filename().string();
            SafePath(root, staged);
            if (ReadBytes(root / staged, kMaxMigrationRecordsBytes) != std::optional<Bytes>(file.after))
                Bad("staged table participant differs from prepared image");
        }
    }
    std::optional<StoreManifest> table;
    if (!journal.table.empty()) {
        SafePath(root, table_path);
        if (journal.directory_action == MigrationDirectoryAction::kNone) {
            table = CheckDirectory(root / table_path, journal.table_id, manifest->commit_owner);
        } else {
            const auto operation = std::string(journal.directory_action == MigrationDirectoryAction::kCreate ?
                                               ".chunkdb.staging/" : ".chunkdb.dropped/") + journal.operation_name;
            SafePath(root, operation);
            const bool table_present = Present(root / table_path);
            const bool operation_present = Present(root / operation);
            if (table_present == operation_present) Bad("ambiguous directory operation");
            CheckDirectory(root / (table_present ? table_path : operation), journal.table_id, manifest->commit_owner);
        }
    }
    if (journal.directory_action != MigrationDirectoryAction::kNone ||
        (steps.size() <= 1U && !LedgerOnly(journal))) return;
    if (steps.empty()) steps.push_back(cql::Parse(journal.record.statement).statement);
    // An omitted participant means all steps that change it were no-ops.
    // Check those conditions against the unchanged participant on disk.
    const bool slot_steps = std::any_of(steps.begin(), steps.end(), [](const auto& step) {
        return std::holds_alternative<cql::CreateSlot>(step) || std::holds_alternative<cql::DropSlot>(step);
    });
    if (!table && (slot_steps || std::any_of(steps.begin(), steps.end(), [](const auto& step) {
            return std::holds_alternative<cql::AlterTable>(step);
        }))) Bad("migration step needs a table");
    std::optional<FeedSlotRecords> slots;
    if (!has_slots && slot_steps) {
        SafePath(root, slots_path);
        const auto image = ReadBytes(root / slots_path, kMaxMigrationRecordsBytes);
        if (image) slots = ParseFeedSlotRecords(*image, journal.table_id, table->geometry.dims);
    }
    for (const auto& step : steps) {
        if (const auto* drop = std::get_if<cql::DropTable>(&step)) {
            const auto target = "tables/" + drop->table;
            SafePath(root, target);
            if (Present(root / target)) Bad("conditional drop no-op table is present");
        } else if (const auto* alter = std::get_if<cql::AlterTable>(&step); alter && !has_manifest) {
            const auto exists = [&](std::string_view name, bool chunks) {
                const auto& schema = chunks ? *table->chunk_schema : table->schema;
                return std::any_of(schema.columns.begin(), schema.columns.end(),
                    [&](const auto& column) { return column.name == name; });
            };
            if (const auto* add = std::get_if<cql::AddColumn>(&alter->change)) {
                if (!exists(add->column.name, add->chunk_column)) Bad("conditional add no-op column is absent");
            } else if (const auto* drop = std::get_if<cql::DropColumn>(&alter->change)) {
                if (exists(drop->column, drop->chunk_column)) Bad("conditional drop no-op column is present");
            } else if (const auto* drop = std::get_if<cql::DropCheck>(&alter->change)) {
                if (HasCheck(table->schema, drop->name)) Bad("conditional drop no-op check is present");
            }
        } else if (!has_slots && (std::holds_alternative<cql::CreateSlot>(step) || std::holds_alternative<cql::DropSlot>(step))) {
            const bool create = std::holds_alternative<cql::CreateSlot>(step);
            const auto& name = create ? std::get<cql::CreateSlot>(step).name : std::get<cql::DropSlot>(step).name;
            const bool exists = slots && std::any_of(slots->slots.begin(), slots->slots.end(),
                [&](const auto& slot) { return slot.name == name; });
            if (create != exists) Bad("conditional slot no-op existence differs");
        }
    }
}

}  // namespace chunkdb
