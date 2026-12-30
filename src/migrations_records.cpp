#include "migrations_records.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <set>
#include <span>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <type_traits>

#include "shared_file_input.hpp"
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
#include "populated_index_format.hpp"

namespace chunkdb {
namespace {
using Bytes = std::vector<std::uint8_t>;
constexpr std::array<std::uint8_t, 4> kRecordsMagic{'C', 'K', 'M', 'L'};
constexpr std::array<std::uint8_t, 4> kJournalMagic{'C', 'K', 'M', 'J'};
constexpr std::size_t kMaxRecords = 16384U;
constexpr std::size_t kMaxStatement = 65536U;
constexpr std::size_t kMaxMigrationParticipants = 4U;
// The largest version-1 set is a unit on an existing table: ledger, users,
// table manifest and slots. CREATE has an empty inventory instead of slots
// and no old table manifest. DROP has the smaller data-directory manifest.
constexpr std::size_t kMaxMigrationJournalBytes =
    2U * (kMaxMigrationRecordsBytes + kMaxUsersFileBytes + kStoreManifestMaxSize + kMaxFeedSlotRecordsBytes) +
    1024U * 1024U; // Room for the envelope, including the statement and paths.
constexpr std::uint16_t kCatalogOperationJournalVersion = 2U;
constexpr std::uint16_t kCrossTableJournalVersion = 3U;
constexpr std::size_t kMaxCrossTableJournalBytes = kMaxMigrationJournalBytes +
    2U * (cql::kMaxMigrationSteps - 1U) * (kStoreManifestMaxSize + kMaxFeedSlotRecordsBytes);
constexpr std::size_t kHeaderBytes = 8U;
constexpr std::size_t kChecksumBytes = 4U;
constexpr std::size_t kLengthBytes = 4U;
constexpr std::size_t kDropNameSuffixBytes = 17U;
constexpr std::size_t kCatalogOperationMetadataBytes =
    kHeaderBytes + 2U * StoreId{}.size() + 1U + // identities and action
    2U * (kLengthBytes + kMaxTableNameLength) + kDropNameSuffixBytes +
    kLengthBytes + // participant count
    kLengthBytes + std::string_view(kUsersFileName).size() + 1U + // path and before-image marker
    2U * kLengthBytes + kChecksumBytes;
constexpr std::size_t kMaxCatalogOperationImageBytes = static_cast<std::size_t>(kMaxUsersFileBytes);
static_assert(kMaxUsersFileBytes <= std::numeric_limits<std::uint32_t>::max());
static_assert(kMaxUsersFileBytes <= (std::numeric_limits<std::size_t>::max() - kCatalogOperationMetadataBytes) / 2U);
constexpr std::size_t kMaxCatalogOperationJournalBytes = 2U * kMaxCatalogOperationImageBytes + kCatalogOperationMetadataBytes;

[[noreturn]] void Bad(const std::string& why) { throw std::runtime_error("invalid migration metadata: " + why); }
bool Zero(const StoreId& id) { return std::all_of(id.begin(), id.end(), [](auto b) { return b == 0U; }); }

std::uint16_t JournalVersion(const MigrationJournal& journal) {
    if (journal.catalog_operation) return kCatalogOperationJournalVersion;
    return journal.cross_table() ? kCrossTableJournalVersion : 1U;
}

std::size_t JournalLimit(std::uint16_t version) {
    switch (version) {
        case 1U: return kMaxMigrationJournalBytes;
        case kCatalogOperationJournalVersion: return kMaxCatalogOperationJournalBytes;
        case kCrossTableJournalVersion: return kMaxCrossTableJournalBytes;
        default: Bad("journal version");
    }
}

std::size_t ParticipantLimit(const MigrationJournal& journal) {
    // At most a manifest and one inventory or slot image per table, users and the ledger.
    return kMaxMigrationParticipants + 2U * journal.additional_tables.size();
}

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

template <typename UInt>
UInt LittleEndian(std::span<const std::uint8_t> bytes) {
    std::uint64_t result = 0U;
    for (std::size_t i = 0; i < bytes.size(); ++i) result |= std::uint64_t{bytes[i]} << (8U * i);
    return static_cast<UInt>(result);
}

void CheckHeader(std::span<const std::uint8_t> header, const std::array<std::uint8_t, 4>& magic, std::uint16_t version) {
    if (!std::equal(magic.begin(), magic.end(), header.begin()) ||
        LittleEndian<std::uint16_t>(header.subspan(4U, 2U)) != version || header[6] != 0U || header[7] != 0U)
        Bad("magic, version or reserved field");
}

void ReadExact(std::istream& input, std::span<std::uint8_t> output) {
    if (!output.empty() && !input.read(reinterpret_cast<char*>(output.data()), static_cast<std::streamsize>(output.size())))
        Bad("truncated field");
}

class Reader {
  public:
    Reader(const Bytes& bytes, const std::array<std::uint8_t, 4>& magic, std::size_t limit, std::uint16_t version = 1U)
        : bytes_(bytes) {
        if (bytes.size() < kHeaderBytes + kChecksumBytes || bytes.size() > limit) Bad("file size");
        end_ = bytes.size() - kChecksumBytes;
        CheckHeader(bytes_, magic, version);
        if (ReadLe32(bytes, end_) != Crc32(bytes.data(), end_)) Bad("checksum");
    }
    // The caller sized the file and read and checked its header.
    Reader(std::istream& input, std::size_t size, const std::array<std::uint8_t, kHeaderBytes>& header)
        : input_(&input), end_(size - kChecksumBytes), crc_(Crc32(header.data(), header.size())) {}

    void RewindMemory() { at_ = kHeaderBytes; }

    std::uint8_t Byte() { return Number<std::uint8_t>(); }
    std::uint32_t U32() { return Number<std::uint32_t>(); }
    std::uint64_t U64() { return Number<std::uint64_t>(); }
    StoreId Id() {
        StoreId id{};
        Take(id);
        return id;
    }
    Bytes Blob(std::size_t limit) {
        Bytes result(BlobSize(limit));
        Take(result);
        return result;
    }
    void SkipBlob(std::size_t limit) {
        const auto size = BlobSize(limit);
        if (input_ && !input_->seekg(static_cast<std::streamoff>(at_ + size), std::ios::beg)) Bad("truncated field");
        at_ += size;
    }
    std::string String(std::size_t limit) { const auto bytes = Blob(limit); return {bytes.begin(), bytes.end()}; }
    MigrationRecord Record() {
        MigrationRecord record;
        record.name = String(63U); record.applied_ms = U64();
        record.user = String(63U); record.statement = String(kMaxStatement);
        ValidateRecord(record); return record;
    }
    void End(bool verify_checksum = true) const {
        if (at_ != end_) Bad("trailing bytes");
        if (!input_ || !verify_checksum) return;
        std::array<std::uint8_t, kChecksumBytes> checksum{};
        ReadExact(*input_, checksum);
        if (LittleEndian<std::uint32_t>(checksum) != crc_) Bad("checksum");
        if (input_->peek() != std::char_traits<char>::eof() || input_->bad()) Bad("journal changed while reading");
    }
  private:
    std::size_t BlobSize(std::size_t limit) {
        const auto size = U32();
        if (size > limit) Bad("field size");
        Need(size);
        return size;
    }
    void Need(std::size_t size) const { if (size > end_ - at_) Bad("truncated field"); }
    void Take(std::span<std::uint8_t> output) {
        if (output.empty()) return;
        Need(output.size());
        if (input_) {
            ReadExact(*input_, output);
            crc_ = Crc32Extend(crc_, output.data(), output.size());
        } else {
            std::copy_n(bytes_.data() + at_, output.size(), output.data());
        }
        at_ += output.size();
    }
    template <typename UInt>
    UInt Number() {
        std::array<std::uint8_t, sizeof(UInt)> bytes{};
        Take(bytes);
        return LittleEndian<UInt>(bytes);
    }
    std::span<const std::uint8_t> bytes_;
    std::istream* input_ = nullptr;
    std::size_t at_ = kHeaderBytes;
    std::size_t end_ = 0;
    std::uint32_t crc_ = 0U;
};

Bytes Header(const std::array<std::uint8_t, 4>& magic, std::uint16_t version = 1U) {
    Bytes bytes(magic.begin(), magic.end()); WriteLe16(bytes, version); WriteLe16(bytes, 0U); return bytes;
}
void Finish(Bytes& bytes, std::size_t limit) {
    if (bytes.size() > limit - 4U) Bad("file size");
    WriteLe32(bytes, Crc32(bytes));
}

// ValidateParticipants has already matched each path to a step of the unit.
std::string ParticipantTable(const std::string& path) {
    constexpr std::string_view prefix = "tables/";
    if (!path.starts_with(prefix)) return {};
    return path.substr(prefix.size(), path.find('/', prefix.size()) - prefix.size());
}

const StoreId& ParticipantId(const MigrationJournal& journal, const std::string& table) {
    if (table == journal.table) return journal.table_id;
    const auto at = journal.additional_tables.find(table);
    if (at == journal.additional_tables.end()) Bad("unbound table participant");
    return at->second;
}

void ValidateImage(const MigrationJournal& journal, const std::string& path, const Bytes& image) {
    const auto table = ParticipantTable(path);
    if (path == kMigrationsFileName) {
        (void)DecodeMigrationRecords(image, journal.data_dir_id);
    } else if (path == kDataDirManifestFileName) {
        const auto manifest = ParseDataDirManifest(image);
        if (manifest.data_dir_id != journal.data_dir_id || (manifest.features.incompat & kFeatureMigrations) == 0U)
            Bad("data-directory identity or migration feature");
        RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
    } else if (path == kUsersFileName) {
        ValidateUsersImage(image);
    } else if (path == "tables/" + table + "/" + std::string(kStoreManifestFileName)) {
        const auto manifest = ParseStoreManifest(image);
        if (manifest.store_id != ParticipantId(journal, table)) Bad("table participant identity");
        RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite, kKnownFeatures);
    } else if (path == "tables/" + table + "/" + std::string(kFeedSlotsFileName)) {
        const auto& id = ParticipantId(journal, table);
        const auto records = ParseFeedSlotRecords(image, id);
        const auto manifest_path = "tables/" + table + "/" + std::string(kStoreManifestFileName);
        const auto at = std::find_if(journal.files.begin(), journal.files.end(),
            [&](const auto& file) { return file.path == manifest_path; });
        if (at != journal.files.end()) {
            const auto manifest = ParseStoreManifest(at->after);
            if (manifest.store_id != id || manifest.geometry.dims != records.dims)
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

bool IsOperationName(const std::string& table, const std::string& name) {
    const auto prefix = table + ".";
    return name.size() == table.size() + kDropNameSuffixBytes && name.rfind(prefix, 0) == 0U &&
           std::all_of(name.begin() + static_cast<std::ptrdiff_t>(prefix.size()), name.end(),
               [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); });
}

// A DROP TABLE or RENAME TO outside MIGRATE: one table, its directory move,
// and at most the users file, which a recovery writes once the move happened.
void ValidateCatalogOperationParticipants(const MigrationJournal& journal) {
    if (journal.cross_table()) Bad("catalog operation with additional tables");
    if (Zero(journal.data_dir_id)) Bad("zero data-directory identity");
    if (journal.directory_action != MigrationDirectoryAction::kDrop &&
        journal.directory_action != MigrationDirectoryAction::kRename) Bad("catalog operation directory action");
    if (!IsValidTableName(journal.table) || Zero(journal.table_id)) Bad("table name or identity");
    if (journal.directory_action == MigrationDirectoryAction::kDrop
            ? !IsOperationName(journal.table, journal.operation_name)
            : !IsValidTableName(journal.operation_name) || journal.operation_name == journal.table)
        Bad("operation name");
    if (journal.files.size() > 1U) Bad("participant count");
    for (const auto& file : journal.files) {
        if (file.path != kUsersFileName) Bad("unrelated operation participant");
        if (!file.before) Bad("users participant before-image");
    }
}

// The participants one recorded statement needs and may have.
void ValidateStatement(const MigrationJournal& journal, bool no_op, std::set<std::string>* required,
                       std::set<std::string>* allowed, std::set<std::string>* new_slots) {
    if (journal.cross_table()) Bad("single statement with additional tables");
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
    if (std::holds_alternative<cql::CreateSlot>(statement)) new_slots->insert(slots_path);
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

// Match the complete set of table epochs even when some steps are no-ops.
// Grants change only the users image and cannot introduce a table participant.
void ValidateUnit(const MigrationJournal& journal, const std::vector<cql::Statement>& steps, bool no_op,
                  std::set<std::string>* required, std::set<std::string>* allowed, std::set<std::string>* new_slots) {
    std::set<std::string> tables;
    for (std::size_t i = 0; i < steps.size(); ++i) {
        const auto& step = steps[i];
        if (std::holds_alternative<cql::GrantRight>(step)) continue;
        if (!(std::holds_alternative<cql::CreateTable>(step) || std::holds_alternative<cql::AlterTable>(step) ||
              std::holds_alternative<cql::CreateSlot>(step) || std::holds_alternative<cql::DropSlot>(step)))
            Bad("unsupported pending migration step");
        if (std::holds_alternative<cql::CreateTable>(step) && i != 0U) Bad("CREATE TABLE after the first migration step");
        const auto name = StepTable(step);
        if (tables.empty() && name != journal.table) Bad("migration steps table differs from participants");
        tables.insert(name);
    }
    if (tables.empty()) {
        if (!journal.table.empty() || journal.cross_table()) Bad("grant steps with a table participant");
    } else {
        if (tables.size() != journal.additional_tables.size() + 1U) Bad("migration table count");
        std::set<StoreId> epochs{journal.table_id};
        for (const auto& [name, id] : journal.additional_tables)
            if (!IsValidTableName(name) || name == journal.table || !tables.contains(name) ||
                Zero(id) || !epochs.insert(id).second) Bad("migration table name or identity");
    }
    const auto* create = std::get_if<cql::CreateTable>(&steps.front());
    const bool creates_table = journal.directory_action == MigrationDirectoryAction::kCreate;
    if (journal.directory_action == MigrationDirectoryAction::kDrop ||
        (creates_table && !create) || (!creates_table && create && !create->if_not_exists))
        Bad("unexpected directory action");
    if (no_op && !std::all_of(steps.begin(), steps.end(), ConditionalNoOp))
        Bad("ledger-only steps are not all conditional DDL");
    for (const auto& step : steps) {
        const auto name = StepTable(step);
        if (std::holds_alternative<cql::GrantRight>(step)) {
            if (tables.empty() ? name != StepTable(steps.front()) : !tables.contains(name))
                Bad("migration grant target differs from participants");
            required->insert(kUsersFileName);
            continue;
        }
        const auto prefix = "tables/" + name + "/";
        const auto manifest_path = prefix + std::string(kStoreManifestFileName);
        if (std::holds_alternative<cql::CreateTable>(step)) {
            if (creates_table) {
                required->insert(manifest_path);
                required->insert(prefix + std::string(kChunkIndexFileName));
            }
        } else if (std::holds_alternative<cql::AlterTable>(step)) {
            allowed->insert(manifest_path);
            if (!ConditionalNoOp(step)) required->insert(manifest_path);
        } else {
            if (creates_table && name == journal.table) Bad("slot step on a table created by the migration");
            const auto slots_path = prefix + std::string(kFeedSlotsFileName);
            allowed->insert(slots_path);
            if (!ConditionalNoOp(step)) required->insert(slots_path);
            if (std::holds_alternative<cql::CreateSlot>(step)) new_slots->insert(slots_path);
            // A slot after-image carries the manifest of its own table.
            if (std::any_of(journal.files.begin(), journal.files.end(), [&](const auto& file) { return file.path == slots_path; }))
                required->insert(manifest_path);
        }
    }
}

std::vector<cql::Statement> ValidateParticipants(const MigrationJournal& journal) {
    if (journal.catalog_operation) {
        ValidateCatalogOperationParticipants(journal);
        return {};
    }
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
    std::set<std::string> new_slots;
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
    if (journal.files.empty() || journal.files.size() > ParticipantLimit(journal) || journal.files.back().path != kMigrationsFileName)
        Bad("participant count or ledger order");
    std::set<std::string> paths;
    for (std::size_t i = 0; i < journal.files.size(); ++i) {
        const auto& file = journal.files[i];
        if (!paths.insert(file.path).second) Bad("duplicate participant");
        if (file.path == kDataDirManifestFileName && i != 0U) Bad("version floor must precede directory publication");
    }
    const std::string manifest_path = "tables/" + journal.table + "/" + std::string(kStoreManifestFileName);
    const std::string index_path = "tables/" + journal.table + "/" + std::string(kChunkIndexFileName);
    allowed.insert(required.begin(), required.end());
    if (!std::includes(paths.begin(), paths.end(), required.begin(), required.end()) ||
        !std::includes(allowed.begin(), allowed.end(), paths.begin(), paths.end())) Bad("missing or unrelated operation participant");
    for (const auto& file : journal.files) {
        if (file.path == kMigrationsFileName) continue;
        const bool created_file = journal.directory_action == MigrationDirectoryAction::kCreate &&
                                  (file.path == manifest_path || file.path == index_path);
        const bool newly_created = created_file || new_slots.contains(file.path);
        if (created_file && file.before) Bad("new table has a before-image");
        if (!newly_created && !file.before) Bad("existing participant has no before-image");
    }
    return steps;
}

void ValidateImages(const MigrationJournal& journal) {
    for (const auto& file : journal.files) {
        const auto limit = MigrationParticipantLimit(file.path);
        if (file.after.size() > limit || (file.before && file.before->size() > limit))
            Bad("participant " + file.path + " exceeds " + std::to_string(limit) + " bytes");
        if (file.before) ValidateImage(journal, file.path, *file.before);
        ValidateImage(journal, file.path, file.after);
    }
    if (journal.catalog_operation) return;
    const auto& ledger = journal.files.back();
    const auto before = ledger.before ? DecodeMigrationRecords(*ledger.before, journal.data_dir_id) : std::vector<MigrationRecord>{};
    const auto after = DecodeMigrationRecords(ledger.after, journal.data_dir_id);
    if (after.size() != before.size() + 1U || !std::equal(before.begin(), before.end(), after.begin()) || after.back() != journal.record)
        Bad("ledger is not the exact next append");
}

std::vector<cql::Statement> ValidateStructure(const MigrationJournal& journal) {
    auto steps = ValidateParticipants(journal);
    ValidateImages(journal);
    return steps;
}

StoreManifest CheckDirectory(const std::filesystem::path& path, const StoreId& id, const std::optional<CommitOwnerScope>& scope) {
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error || status.type() != std::filesystem::file_type::directory) Bad("missing or invalid table directory: " + path.string());
    const auto image = ReadOptionalRegularFile(path / kStoreManifestFileName, kStoreManifestMaxSize, "migration table manifest");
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

std::size_t MigrationParticipantLimit(std::string_view path) noexcept {
    if (path == kUsersFileName) return kMaxUsersFileBytes;
    if (path == kDataDirManifestFileName) return kDataDirManifestMaxSize;
    if (const auto slash = path.find_last_of('/'); slash != std::string_view::npos)
        path.remove_prefix(slash + 1U);
    if (path == kStoreManifestFileName) return kStoreManifestMaxSize;
    if (path == kFeedSlotsFileName) return kMaxFeedSlotRecordsBytes;
    if (path == kChunkIndexFileName) return kEmptyIndexInventoryBytes;
    return kMaxMigrationRecordsBytes;
}

std::vector<MigrationRecord> ReadMigrationRecords(const std::filesystem::path& root) {
    const auto bytes = ReadOptionalRegularFile(root / kMigrationsFileName, kMaxMigrationRecordsBytes, "migration ledger");
    if (!bytes) return {};
    RequireNoPathLinks(root, std::string(kDataDirManifestFileName));
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest || (manifest->features.incompat & kFeatureMigrations) == 0U) Bad("ledger without migration feature");
    return DecodeMigrationRecords(*bytes, manifest->data_dir_id);
}

void CheckMigrationRecord(const MigrationRecord& record) { ValidateRecord(record); }

bool HasReplicatedMigration(const std::vector<MigrationRecord>& ledger, std::size_t count, const MigrationRecord& record) {
    if (ledger.size() == count + 1U && ledger.back() == record) return true;
    if (ledger.size() != count || std::ranges::any_of(ledger, [&](const auto& held) { return held.name == record.name; }))
        throw std::runtime_error("the migration ledger of this member differs from that of its group at migration '" +
            record.name + "'");
    return false;
}

void RecordReplicatedMigration(const std::filesystem::path& root, std::size_t count, const MigrationRecord& record) {
    const auto path = root / kMigrationsFileName;
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_LEDGER_BEFORE_REPLACE_ONCE");
    auto ledger = ReadMigrationRecords(root);
    if (HasReplicatedMigration(ledger, count, record)) {
        SyncFilePath(path);
        SyncDirectoryPath(root);
        return;
    }
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest) throw std::runtime_error("data directory manifest disappeared");
    ledger.push_back(record);
    AtomicWrite(path, EncodeMigrationRecords(manifest->data_dir_id, ledger), true, true, nullptr, nullptr, false, {},
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_LEDGER_AFTER_REPLACE_ONCE");
}

MigrationJournal MakeMigrationJournal(
    const std::filesystem::path& root, const StoreId& data_dir_id, const MigrationImages& images) {
    MigrationJournal journal;
    journal.data_dir_id = data_dir_id;
    journal.record = images.ledger.back();
    if (!images.staged.empty()) {
        journal.directory_action = MigrationDirectoryAction::kCreate;
        journal.operation_name = images.staged;
    }
    const auto replace = [&](std::string path, Bytes after) {
        auto before = ReadOptionalRegularFile(root / path, MigrationParticipantLimit(path), "migration participant");
        journal.files.push_back({std::move(path), std::move(before), std::move(after)});
    };
    const auto prefix = [](const std::string& table) { return "tables/" + table + "/"; };
    for (const auto& [name, table] : images.tables) {
        if (name == images.first_table) {
            journal.table = name;
            journal.table_id = table.epoch;
        } else {
            journal.additional_tables.emplace(name, table.epoch);
        }
        if (!table.created_index) continue;
        // The files of the created table precede those of the other tables.
        journal.files.push_back({prefix(name) + std::string(kStoreManifestFileName), std::nullopt,
            SerializeStoreManifest(*table.manifest)});
        journal.files.push_back({prefix(name) + std::string(kChunkIndexFileName), std::nullopt, *table.created_index});
    }
    for (const auto& [name, table] : images.tables) {
        if (table.slots && (table.created_index || !table.manifest))
            throw std::logic_error("migration slots without the manifest of an existing table");
        if (table.created_index || !table.manifest) continue;
        replace(prefix(name) + std::string(kStoreManifestFileName), SerializeStoreManifest(*table.manifest));
        if (table.slots) replace(prefix(name) + std::string(kFeedSlotsFileName), SerializeFeedSlotRecords(*table.slots));
    }
    if (images.users) replace(std::string(kUsersFileName), EncodeUsers(*images.users));
    // The ledger is last: a unit of several tables is decided by its append.
    replace(std::string(kMigrationsFileName), EncodeMigrationRecords(data_dir_id, images.ledger));
    return journal;
}

namespace {

// Emit the same encoding to memory or to the atomic temporary file.
void EmitJournal(const MigrationJournal& journal, const AtomicFileSink& sink) {
    const auto version = JournalVersion(journal);
    const auto body_limit = JournalLimit(version) - kChecksumBytes;
    std::size_t size = 0U;
    std::uint32_t crc = 0U;
    const auto emit = [&](std::span<const std::uint8_t> bytes) {
        if (bytes.size() > body_limit - size) Bad("journal size");
        sink(bytes);
        size += bytes.size();
        crc = Crc32Extend(crc, bytes.data(), bytes.size());
    };
    auto bytes = Header(kJournalMagic, version);
    bytes.insert(bytes.end(), journal.data_dir_id.begin(), journal.data_dir_id.end());
    if (!journal.catalog_operation) PutRecord(bytes, journal.record);
    bytes.push_back(static_cast<std::uint8_t>(journal.directory_action));
    PutString(bytes, journal.table);
    bytes.insert(bytes.end(), journal.table_id.begin(), journal.table_id.end());
    PutString(bytes, journal.operation_name);
    if (journal.cross_table()) {
        WriteLe32(bytes, static_cast<std::uint32_t>(journal.additional_tables.size()));
        for (const auto& [name, id] : journal.additional_tables) {
            PutString(bytes, name);
            bytes.insert(bytes.end(), id.begin(), id.end());
        }
    }
    WriteLe32(bytes, static_cast<std::uint32_t>(journal.files.size()));
    emit(bytes);
    const auto emit_image = [&](const Bytes& image) {
        bytes.clear();
        WriteLe32(bytes, static_cast<std::uint32_t>(image.size()));
        emit(bytes);
        emit(image);
    };
    for (const auto& file : journal.files) {
        bytes.clear();
        PutString(bytes, file.path); bytes.push_back(file.before ? 1U : 0U);
        emit(bytes);
        if (file.before) emit_image(*file.before);
        emit_image(file.after);
    }
    bytes.clear();
    WriteLe32(bytes, crc);
    sink(bytes);
}

// Admit the whole participant layout before loading any image. A streamed
// reader seeks over the images in the first pass. Its second pass checks
// that the same layout is still present and verifies the checksum and EOF.
MigrationJournal ReadJournal(Reader& reader, std::uint16_t version, const MigrationJournal* admitted = nullptr) {
    MigrationJournal journal;
    const bool catalog_operation = version == kCatalogOperationJournalVersion;
    journal.catalog_operation = catalog_operation;
    journal.data_dir_id = reader.Id();
    if (!catalog_operation) journal.record = reader.Record();
    journal.directory_action = static_cast<MigrationDirectoryAction>(reader.Byte());
    journal.table = reader.String(kMaxTableNameLength); journal.table_id = reader.Id();
    journal.operation_name = reader.String(kMaxTableNameLength + kDropNameSuffixBytes);
    if (version == kCrossTableJournalVersion) {
        const auto extra = reader.U32();
        if (extra == 0U || extra >= cql::kMaxMigrationSteps) Bad("migration table count");
        for (std::uint32_t i = 0; i < extra; ++i) {
            auto name = reader.String(kMaxTableNameLength);
            if (!journal.additional_tables.empty() && name <= journal.additional_tables.rbegin()->first)
                Bad("migration table order");
            journal.additional_tables.emplace(std::move(name), reader.Id());
        }
    }
    const auto count = reader.U32();
    if (catalog_operation ? count > 1U : count == 0U || count > ParticipantLimit(journal)) Bad("participant count");
    if (admitted && (catalog_operation != admitted->catalog_operation || journal.data_dir_id != admitted->data_dir_id ||
        journal.record != admitted->record || journal.directory_action != admitted->directory_action ||
        journal.table != admitted->table || journal.table_id != admitted->table_id ||
        journal.operation_name != admitted->operation_name || journal.additional_tables != admitted->additional_tables ||
        count != admitted->files.size()))
        Bad("journal changed while reading");
    journal.files.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        MigrationFileChange file;
        file.path = reader.String(128U);
        const auto present = reader.Byte();
        if (present > 1U || (catalog_operation && present == 0U)) Bad("before-image presence");
        if (admitted && (file.path != admitted->files[i].path || (present != 0U) != admitted->files[i].before.has_value()))
            Bad("journal changed while reading");
        const auto limit = MigrationParticipantLimit(file.path);
        if (admitted) {
            if (present != 0U) file.before = reader.Blob(limit);
            file.after = reader.Blob(limit);
        } else {
            if (present != 0U) {
                file.before.emplace();
                reader.SkipBlob(limit);
            }
            reader.SkipBlob(limit);
        }
        journal.files.push_back(std::move(file));
    }
    reader.End(admitted != nullptr);
    if (admitted) ValidateImages(journal);
    else (void)ValidateParticipants(journal);
    return journal;
}

}  // namespace

Bytes EncodeMigrationJournal(const MigrationJournal& journal) {
    ValidateStructure(journal);
    Bytes bytes;
    EmitJournal(journal, [&](std::span<const std::uint8_t> part) { bytes.insert(bytes.end(), part.begin(), part.end()); });
    return bytes;
}

MigrationJournal DecodeMigrationJournal(const Bytes& bytes) {
    if (bytes.size() < kHeaderBytes) Bad("journal size");
    const auto version = ReadLe16(bytes, 4U);
    Reader reader(bytes, kJournalMagic, JournalLimit(version), version);
    const auto admitted = ReadJournal(reader, version);
    reader.RewindMemory();
    return ReadJournal(reader, version, &admitted);
}

std::optional<MigrationJournal> ReadMigrationJournal(const std::filesystem::path& root) {
    const auto path = root / kMigrationPendingFileName;
    std::optional<SharedFileInput> input;
    try {
        input.emplace(path);
    } catch (const std::system_error& error) {
        if (error.code() == std::errc::no_such_file_or_directory) return std::nullopt;
        throw;
    }
    const auto size = input->Size();
    if (size < kHeaderBytes + kChecksumBytes) Bad("journal size");
    std::array<std::uint8_t, kHeaderBytes> header{};
    ReadExact(*input, header);
    const auto version = LittleEndian<std::uint16_t>(std::span(header).subspan(4U, 2U));
    CheckHeader(header, kJournalMagic, version);
    if (size > JournalLimit(version)) Bad("journal size");
    Reader layout(*input, static_cast<std::size_t>(size), header);
    const auto admitted = ReadJournal(layout, version);
    if (!input->seekg(0, std::ios::beg)) Bad("journal changed while reading");
    ReadExact(*input, header);
    CheckHeader(header, kJournalMagic, version);
    Reader reader(*input, static_cast<std::size_t>(size), header);
    return ReadJournal(reader, version, &admitted);
}

void WriteMigrationJournal(const std::filesystem::path& root, const MigrationJournal& journal, bool* published) {
    if (journal.cross_table()) {
        ValidateStructure(journal);
        AtomicWriteStream(root / kMigrationPendingFileName, [&](const AtomicFileSink& sink) { EmitJournal(journal, sink); },
            true, true, published, "CHUNKDB_FAILPOINT_MIGRATION_PREPARE_SYNC_FAIL_ONCE", false, {},
            "CHUNKDB_FAILPOINT_CRASH_MIGRATION_PREPARE_AFTER_RENAME_ONCE");
        return;
    }
    if (!journal.catalog_operation) {
        AtomicWrite(root / kMigrationPendingFileName, EncodeMigrationJournal(journal), true, true, published,
                    "CHUNKDB_FAILPOINT_MIGRATION_DECISION_SYNC_FAIL_ONCE", false, EnterStatementDecision);
        return;
    }
    ValidateStructure(journal);
    AtomicWriteStream(root / kMigrationPendingFileName, [&](const AtomicFileSink& sink) { EmitJournal(journal, sink); },
                true, true, published,
                "CHUNKDB_FAILPOINT_MIGRATION_DECISION_SYNC_FAIL_ONCE", false, EnterStatementDecision);
}

namespace {
// Whether `tables/<table>` still holds the journal's table: a table created
// under the name since is another identity.
bool SourceHoldsTable(const std::filesystem::path& root, const MigrationJournal& journal) {
    const auto source = root / "tables" / journal.table;
    if (!Present(source)) return false;
    RequireNoPathLinks(root, std::filesystem::path("tables") / journal.table / kStoreManifestFileName);
    const auto image = ReadOptionalRegularFile(source / kStoreManifestFileName, kStoreManifestMaxSize, "migration table manifest");
    return image && ParseStoreManifest(*image).store_id == journal.table_id;
}

// The directory `tables/<table>` moves to when a catalog operation commits.
std::string CatalogOperationTarget(const MigrationJournal& journal) {
    return journal.directory_action == MigrationDirectoryAction::kDrop
        ? ".chunkdb.dropped/" + journal.operation_name : "tables/" + journal.operation_name;
}

void ValidateCatalogOperationJournal(const std::filesystem::path& root, const MigrationJournal& journal) {
    RequireNoPathLinks(root, std::string(kDataDirManifestFileName));
    const auto manifest = ReadDataDirManifest(root);
    if (!manifest || manifest->data_dir_id != journal.data_dir_id) Bad("source data-directory identity");
    RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite);
    if (Present(root / kUsersFileName) && journal.files.empty()) Bad("catalog operation users participant is missing");
    for (const auto& file : journal.files) {
        RequireNoPathLinks(root, file.path);
        const auto current = ReadOptionalRegularFile(root / file.path, kMaxCatalogOperationImageBytes, "migration participant");
        if (current != file.before && (!current || *current != file.after)) Bad("participant differs from before and after: " + file.path);
    }
    const auto source = "tables/" + journal.table;
    const auto target = CatalogOperationTarget(journal);
    RequireNoPathLinks(root, source);
    RequireNoPathLinks(root, target);
    const bool at_source = SourceHoldsTable(root, journal);
    if (at_source == Present(root / target)) Bad("ambiguous directory operation");
    CheckDirectory(root / (at_source ? source : target), journal.table_id, manifest->commit_owner);
}
}  // namespace

bool CatalogOperationMoved(const std::filesystem::path& root, const MigrationJournal& journal) {
    return !SourceHoldsTable(root, journal);
}

namespace {

void ValidateOmittedParticipants(const std::filesystem::path& root, const MigrationJournal& journal,
                                 const std::vector<cql::Statement>& steps, const std::string& member,
                                 const StoreId& id, const StoreManifest& table) {
    const auto prefix = "tables/" + member + "/";
    const auto manifest_path = prefix + std::string(kStoreManifestFileName);
    const auto slots_path = prefix + std::string(kFeedSlotsFileName);
    const auto has_file = [&](const std::string& path) {
        return std::any_of(journal.files.begin(), journal.files.end(), [&](const auto& file) { return file.path == path; });
    };
    const bool has_manifest = has_file(manifest_path);
    const bool has_slots = has_file(slots_path);
    // An omitted participant means all steps that change it were no-ops.
    // Check those conditions against the unchanged participant on disk.
    const bool slot_steps = std::any_of(steps.begin(), steps.end(), [&](const auto& step) {
        return StepTable(step) == member && (std::holds_alternative<cql::CreateSlot>(step) || std::holds_alternative<cql::DropSlot>(step));
    });
    std::optional<FeedSlotRecords> slots;
    if (!has_slots && slot_steps) {
        RequireNoPathLinks(root, slots_path);
        const auto image = ReadOptionalRegularFile(root / slots_path, kMaxFeedSlotRecordsBytes, "migration slots");
        if (image) slots = ParseFeedSlotRecords(*image, id, table.geometry.dims);
    }
    for (const auto& step : steps) {
        if (StepTable(step) != member) continue;
        if (const auto* alter = std::get_if<cql::AlterTable>(&step); alter && !has_manifest) {
            const auto exists = [&](std::string_view name, bool chunks) {
                const auto& schema = chunks ? *table.chunk_schema : table.schema;
                return std::any_of(schema.columns.begin(), schema.columns.end(),
                    [&](const auto& column) { return column.name == name; });
            };
            if (const auto* add = std::get_if<cql::AddColumn>(&alter->change)) {
                if (!exists(add->column.name, add->chunk_column)) Bad("conditional add no-op column is absent");
            } else if (const auto* drop = std::get_if<cql::DropColumn>(&alter->change)) {
                if (exists(drop->column, drop->chunk_column)) Bad("conditional drop no-op column is present");
            } else if (const auto* drop = std::get_if<cql::DropCheck>(&alter->change)) {
                if (HasCheck(table.schema, drop->name)) Bad("conditional drop no-op check is present");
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

}  // namespace

MigrationJournalState ValidateMigrationJournal(const std::filesystem::path& root, const MigrationJournal& journal) {
    auto steps = ValidateStructure(journal);
    if (journal.catalog_operation) {
        ValidateCatalogOperationJournal(root, journal);
        return MigrationJournalState::kCatalogOperation;
    }
    RequireNoPathLinks(root, std::string(kDataDirManifestFileName));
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
    auto state = MigrationJournalState::kDecided;
    bool all_before = true;
    for (const auto& file : journal.files) {
        RequireNoPathLinks(root, file.path);
        const auto member = ParticipantTable(file.path);
        const auto table_path = "tables/" + member;
        const auto manifest_path = table_path + "/" + std::string(kStoreManifestFileName);
        const bool is_manifest = file.path == manifest_path;
        const auto validate_scope = [&](const Bytes& bytes) {
            if (file.path == kDataDirManifestFileName && ParseDataDirManifest(bytes).commit_owner != manifest->commit_owner)
                Bad("directory participant changes owner scope");
            if (is_manifest && ParseStoreManifest(bytes).commit_owner != manifest->commit_owner)
                Bad("table participant changes owner scope");
        };
        if (file.before) validate_scope(*file.before);
        validate_scope(file.after);
        if (file.path == table_path + "/" + std::string(kFeedSlotsFileName)) {
            const auto& id = ParticipantId(journal, member);
            RequireNoPathLinks(root, manifest_path);
            const auto table = ReadStoreManifest(root / table_path);
            if (!table || table->store_id != id) Bad("slot participant table identity");
            const auto manifest_file = std::find_if(journal.files.begin(), journal.files.end(),
                [&](const auto& participant) { return participant.path == manifest_path; });
            const auto check_slots = [&](const Bytes& image, const StoreManifest& owner) {
                const auto records = ParseFeedSlotRecords(image, id, owner.geometry.dims);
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
        const auto current = ReadOptionalRegularFile(root / file.path, MigrationParticipantLimit(file.path),
            "migration participant");
        const bool before = current == file.before;
        if (!before && (!current || *current != file.after)) Bad("participant differs from before and after: " + file.path);
        all_before &= before;
        if (journal.cross_table() && file.path == kMigrationsFileName && before) {
            // The ledger is last. Without the append no participant could have been published.
            if (!all_before) Bad("migration participant published before its ledger decision");
            state = MigrationJournalState::kPrepared;
        }
        if (!current && member == journal.table && journal.directory_action == MigrationDirectoryAction::kCreate &&
            (is_manifest || file.path == table_path + "/" + std::string(kChunkIndexFileName))) {
            const auto staged = ".chunkdb.staging/" + journal.operation_name + "/" + std::filesystem::path(file.path).filename().string();
            RequireNoPathLinks(root, staged);
            if (ReadOptionalRegularFile(root / staged, MigrationParticipantLimit(file.path), "staged migration participant") != std::optional<Bytes>(file.after))
                Bad("staged table participant differs from prepared image");
        }
    }
    if (steps.empty()) steps.push_back(cql::Parse(journal.record.statement).statement);
    const auto check_existing = [&](const std::string& name, const StoreId& id) {
        const auto path = "tables/" + name;
        RequireNoPathLinks(root, path);
        const auto table = CheckDirectory(root / path, id, manifest->commit_owner);
        if (steps.size() > 1U || LedgerOnly(journal))
            ValidateOmittedParticipants(root, journal, steps, name, id, table);
    };
    if (journal.directory_action != MigrationDirectoryAction::kNone) {
        const auto table_path = "tables/" + journal.table;
        const auto operation = std::string(journal.directory_action == MigrationDirectoryAction::kCreate ?
                                           ".chunkdb.staging/" : ".chunkdb.dropped/") + journal.operation_name;
        RequireNoPathLinks(root, table_path);
        RequireNoPathLinks(root, operation);
        const bool table_present = Present(root / table_path);
        if (table_present == Present(root / operation)) Bad("ambiguous directory operation");
        CheckDirectory(root / (table_present ? table_path : operation), journal.table_id, manifest->commit_owner);
    } else if (!journal.table.empty()) {
        check_existing(journal.table, journal.table_id);
    } else if (const auto* drop = std::get_if<cql::DropTable>(&steps.front())) {
        const auto target = "tables/" + drop->table;
        RequireNoPathLinks(root, target);
        if (Present(root / target)) Bad("conditional drop no-op table is present");
    }
    for (const auto& [name, id] : journal.additional_tables) check_existing(name, id);
    return state;
}

}  // namespace chunkdb
