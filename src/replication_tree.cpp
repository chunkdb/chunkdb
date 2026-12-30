#include "replication_tree.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <fstream>
#include <iterator>
#include <system_error>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "durability_io.hpp"
#include "replication_genesis.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
using View = std::span<const std::uint8_t>;
using Digest = crypto::Sha256Digest;
using Path = std::filesystem::path;

constexpr std::size_t kRecordTail = 41U;  // Type, length and SHA-256.
constexpr std::size_t kMaxNameBytes = 4096U;
constexpr std::size_t kReadBytes = 65536U;
constexpr std::size_t kMaxRunFiles = 4096U;
constexpr std::string_view kUnfinished = "incoming";
constexpr std::string_view kRecordsName = "records";

[[noreturn]] void BadTree(const std::string& reason) {
    throw ReplicationTreeError("replication tables: " + reason);
}

bool Present(const Path& path) {
    return std::filesystem::symlink_status(path).type() != std::filesystem::file_type::not_found;
}

Path Trees(const Path& root) {
    const auto lock = root / ".chunkdb.lock";
    RequirePlainPath(lock, true);
    return lock / "replication.trees";
}

Path TreeDirectory(const Path& root, const Digest& digest) {
    // Half of the digest names the directory. The records prove the rest.
    constexpr std::string_view digits = "0123456789abcdef";
    std::string name;
    for (const auto byte : std::span(digest).first(16U)) {
        name.push_back(digits[byte >> 4U]);
        name.push_back(digits[byte & 15U]);
    }
    return Trees(root) / name;
}

bool LocalOnly(std::string_view name) {
    return name == ".chunkdb.lock" || name == "chunkdb.snapshot.live" || name == "chunkdb.snapshot.changes";
}

void CheckName(std::string_view name) {
    if (!name.starts_with(kReplicationTreePrefix)) BadTree("unsafe table artifact path");
    name.remove_prefix(kReplicationTreePrefix.size());
    bool first = true;
    for (;;) {
        const auto slash = name.find('/');
        const auto component = name.substr(0U, slash);
        if (component.empty() || component.size() > 255U || component.back() == '.' || LocalOnly(component) ||
            component == ".chunkdb.durability" || component == kNativeWalConversionFileName ||
            (first && !IsTableDirectoryName(component)) ||
            !std::ranges::all_of(component, [](char c) {
                return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
                    c == '_' || c == '-' || c == '.';
            })) BadTree("unsafe table artifact path");
        if (slash == std::string_view::npos) return;
        name.remove_prefix(slash + 1U);
        first = false;
    }
}

Path TreeFile(const Path& tables, std::string_view name) {
    return tables / Path(name.substr(kReplicationTreePrefix.size()));
}

struct TreeName {
    std::string name;
    bool directory = false;
};

std::vector<TreeName> TreeNames(const Path& tables) {
    RequirePlainPath(tables, true);
    std::vector<TreeName> names;
    for (auto it = std::filesystem::recursive_directory_iterator(tables);
            it != std::filesystem::recursive_directory_iterator(); ++it) {
        if (LocalOnly(it->path().filename().string())) {
            it.disable_recursion_pending();
            continue;
        }
        auto name = std::string(kReplicationTreePrefix) + it->path().lexically_relative(tables).generic_string();
        if (name.size() > kMaxNameBytes) BadTree("invalid table artifact path length");
        CheckName(name);
        const bool directory = it->symlink_status().type() == std::filesystem::file_type::directory;
        RequirePlainPath(it->path(), directory);
        names.push_back({std::move(name), directory});
    }
    std::ranges::sort(names, {}, &TreeName::name);
    return names;
}

// Hash exactly `size` bytes from the start of a file into `hash`.
void HashFile(const Path& path, std::uint64_t size, crypto::Sha256& hash, const AtomicFileSink& sink = {}) {
    SharedFileHandle file(path, true);
    Bytes buffer(static_cast<std::size_t>(std::min<std::uint64_t>(size, kReadBytes)));
    while (size != 0U) {
        const auto got = file.Read(std::span(buffer).first(
            static_cast<std::size_t>(std::min<std::uint64_t>(size, buffer.size()))));
        if (got == 0U) BadTree("table file shortened: " + path.string());
        const auto part = std::span(buffer).first(got);
        hash.Update(part);
        if (sink) sink(part);
        size -= got;
    }
}

bool RecordsMatch(const ReplicationTreeRecords& records) {
    if (!Present(records.file) || std::filesystem::file_size(records.file) != records.tree.record_bytes) return false;
    try {
        ReplicationTreeReader reader(records);
        while (reader.Next()) {}
        return true;
    } catch (const ReplicationTreeError&) {
        return false;
    }
}

void RequireSpace(const Path& directory, std::uint64_t bytes) {
    std::error_code error;
    const auto space = std::filesystem::space(directory, error);
    if (!error && space.available < bytes)
        throw std::system_error(std::make_error_code(std::errc::no_space_on_device),
            "replication tables need " + std::to_string(bytes) + " more bytes in " + directory.string());
}

void MoveTree(const Path& from, const Path& to) {
    if (const auto error = MoveDirectoryNoReplace(from, to))
        throw std::system_error(error, "publish staged replication tables");
    SyncParentDirectory(to);
}

// Remove what the wanted tree lacks and return the bytes already staged. `files` gets
// the number of files in the tree.
std::uint64_t KeepWantedNames(const ReplicationTreeRecords& records, const Path& tables, std::uint64_t* files) {
    const auto names = TreeNames(tables);
    std::vector<Path> extra;
    std::uint64_t staged = 0U;
    auto next = names.begin();
    const auto drop = [&] {
        extra.push_back(TreeFile(tables, next->name));
        ++next;
    };
    ReplicationTreeReader reader(records);
    while (const auto record = reader.Next()) {
        if (!record->directory) ++*files;
        while (next != names.end() && next->name < record->name) drop();
        if (next == names.end() || next->name != record->name) continue;
        if (next->directory != record->directory) {
            drop();
            continue;
        }
        if (!record->directory)
            staged += std::min<std::uint64_t>(std::filesystem::file_size(TreeFile(tables, record->name)), record->size);
        ++next;
    }
    while (next != names.end()) drop();
    for (const auto& path : extra) std::filesystem::remove_all(path);
    return staged;
}

// A file whose bytes from `start` on must come from the source.
struct WantedFile {
    Path path{};
    std::uint64_t position = 0;
    std::uint64_t start = 0;
    std::uint64_t size = 0;
    Digest digest{};
    crypto::Sha256 hash{};
};

class TreeStage {
  public:
    TreeStage(ReplicationTreeRecords records, Path tables, const ReplicationTreeSource& source,
        const std::function<Path(std::string_view)>& local, std::uint64_t files)
        : records_(std::move(records)), tables_(std::move(tables)), source_(source), local_(local) {
        progress_.total_files = files;
    }

    void Fill() {
        Report();
        ReplicationTreeReader reader(records_);
        while (const auto record = reader.Next()) {
            const auto path = TreeFile(tables_, record->name);
            if (record->directory) {
                if (!Present(path) && !std::filesystem::create_directory(path))
                    BadTree("failed to create staged directory: " + path.string());
                continue;
            }
            if (!Resume(*record, path)) Want(*record, path);
        }
        Fetch();
    }

  private:
    void Report() const {
        if (source_.report) source_.report(progress_);
    }
    void Finished(std::uint64_t bytes) {
        progress_.bytes += bytes;
        ++progress_.files;
        Report();
    }

    static void Create(const Path& path) {
        const Bytes empty;
        WriteAtomicTempFile(path, empty, /*durable_sync=*/false, /*enable_generic_failpoints=*/false);
    }

    // Finish a file from checked bytes at hand, or queue its missing tail.
    bool Resume(const ReplicationTreeRecord& record, const Path& path) {
        if (Present(path)) {
            const auto held = std::filesystem::file_size(path);
            if (held <= record.size) {
                WantedFile file{.path = path, .position = record.position, .start = held, .size = record.size,
                    .digest = record.digest};
                HashFile(path, held, file.hash);
                if (held != record.size) {
                    if (held == 0U) return CopyLocal(record, path);
                    // The held bytes can belong to an earlier tree, and only
                    // the complete file proves them. It therefore gets a run
                    // of its own and starts again if they do not fit.
                    Fetch();
                    run_bytes_ = file.size - file.start;
                    progress_.bytes += held;
                    run_.push_back(std::move(file));
                    return Fetch(/*resumed=*/true) || CopyLocal(record, path);
                }
                if (file.hash.Finish() == record.digest) {
                    // An earlier attempt may have stopped before its sync.
                    SyncFilePath(path);
                    Fetch();
                    Finished(record.size);
                    return true;
                }
            }
            std::filesystem::remove(path);
        }
        return CopyLocal(record, path);
    }

    bool CopyLocal(const ReplicationTreeRecord& record, const Path& path) {
        const auto candidate = local_ ? local_(record.name) : Path{};
        if (candidate.empty() ||
            std::filesystem::symlink_status(candidate).type() != std::filesystem::file_type::regular ||
            std::filesystem::file_size(candidate) != record.size) return false;
        crypto::Sha256 hash;
        AtomicWriteStream(path, [&](const AtomicFileSink& sink) { HashFile(candidate, record.size, hash, sink); },
            true, false, nullptr, nullptr, false);
        if (hash.Finish() != record.digest) {
            std::filesystem::remove(path);
            return false;
        }
        Fetch();
        Finished(record.size);
        return true;
    }

    void Want(const ReplicationTreeRecord& record, const Path& path) {
        if (!Present(path)) Create(path);
        if (record.size == 0U) {
            if (record.digest != crypto::Sha256Of({})) BadTree("table artifact checksum mismatch: " + record.name);
            SyncFilePath(path);
            Finished(0U);
            return;
        }
        Queue(WantedFile{.path = path, .position = record.position, .size = record.size, .digest = record.digest});
    }

    void Queue(WantedFile file) {
        run_bytes_ += file.size - file.start;
        run_.push_back(std::move(file));
        if (run_bytes_ >= kReplicationPieceBytes || run_.size() == kMaxRunFiles) Fetch();
    }

    // The queued files are neighbors in the tree, so one piece can carry the
    // end of one file and the start of the next. A checksum mismatch is an
    // error of the source, except in a resumed file, which is then removed.
    bool Fetch(bool resumed = false) {
        Bytes piece;
        std::size_t at = 0U;
        for (auto& file : run_) {
            {
                std::ofstream output(file.path, std::ios::binary | std::ios::app);
                while (file.start < file.size) {
                    if (at == piece.size()) {
                        const auto limit = static_cast<std::size_t>(
                            std::min<std::uint64_t>(run_bytes_, kReplicationPieceBytes));
                        piece = source_.content(file.position, file.start, limit);
                        if (piece.size() != limit) BadTree("invalid table piece length");
                        at = 0U;
                    }
                    const auto count = static_cast<std::size_t>(
                        std::min<std::uint64_t>(file.size - file.start, piece.size() - at));
                    const auto part = std::span(piece).subspan(at, count);
                    file.hash.Update(part);
                    output.write(reinterpret_cast<const char*>(part.data()), static_cast<std::streamsize>(count));
                    output.flush();
                    if (!output) BadTree("cannot write staged table file: " + file.path.string());
                    file.start += count;
                    at += count;
                    run_bytes_ -= count;
                    progress_.bytes += count;
                    if (at == piece.size()) Report();
                    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_PIECE_ONCE");
                }
            }
            if (file.hash.Finish() != file.digest) {
                std::filesystem::remove(file.path);
                if (!resumed) BadTree("table artifact checksum mismatch: " + file.path.string());
                progress_.bytes -= file.size;
                run_.clear();
                return false;
            }
            SyncFilePath(file.path);
            ++progress_.files;
        }
        if (!run_.empty()) Report();
        run_.clear();
        run_bytes_ = 0U;
        return true;
    }

    const ReplicationTreeRecords records_;
    const Path tables_;
    const ReplicationTreeSource& source_;
    const std::function<Path(std::string_view)>& local_;
    std::vector<WantedFile> run_{};
    std::uint64_t run_bytes_ = 0;
    ReplicationTreeProgress progress_{};
};

}  // namespace

void AppendTreeRecord(Bytes& bytes, const ReplicationTreeRecord& record) {
    WriteLe32(bytes, static_cast<std::uint32_t>(record.name.size()));
    bytes.insert(bytes.end(), record.name.begin(), record.name.end());
    bytes.push_back(record.directory ? 'D' : 'F');
    WriteLe64(bytes, record.size);
    bytes.insert(bytes.end(), record.digest.begin(), record.digest.end());
}

ReplicationTreeDigest::ReplicationTreeDigest() { hash_.Update("chunkdb replication tables v1"); }

void ReplicationTreeDigest::Add(View encoded, std::uint64_t content) {
    hash_.Update(encoded);
    tree_.record_bytes += encoded.size();
    tree_.content_bytes += content;
}

ReplicationTree ReplicationTreeDigest::Finish() {
    tree_.digest = hash_.Finish();
    return tree_;
}

ReplicationTreeReader::ReplicationTreeReader(ReplicationTreeRecords records)
    : records_(std::move(records)), file_(records_.file, true) {
    const auto size = file_.Size();
    if (records_.offset > size || records_.tree.record_bytes > size - records_.offset)
        BadTree("truncated table records");
}

void ReplicationTreeReader::Take(std::size_t count) {
    if (count > records_.tree.record_bytes - position_) BadTree("truncated table record");
    while (count != 0U) {
        if (buffer_at_ == buffer_.size()) {
            buffer_ = file_.ReadAt(records_.offset + position_, static_cast<std::size_t>(
                std::min<std::uint64_t>(records_.tree.record_bytes - position_, kReadBytes)));
            buffer_at_ = 0U;
            if (buffer_.empty()) BadTree("table records shortened");
        }
        const auto part = std::span(buffer_).subspan(buffer_at_, std::min(count, buffer_.size() - buffer_at_));
        encoded_.insert(encoded_.end(), part.begin(), part.end());
        buffer_at_ += part.size();
        position_ += part.size();
        count -= part.size();
    }
}

std::optional<ReplicationTreeRecord> ReplicationTreeReader::Next() {
    if (position_ == records_.tree.record_bytes) {
        if (std::exchange(whole_, false) && digest_.Finish() != records_.tree)
            BadTree("table records differ from their digest");
        return std::nullopt;
    }
    ReplicationTreeRecord record{.position = position_};
    encoded_.clear();
    Take(4U);
    const auto length = ReadLe32(encoded_, 0U);
    if (length <= kReplicationTreePrefix.size() || length > kMaxNameBytes) BadTree("invalid table artifact path length");
    Take(length + kRecordTail);
    const auto name = std::span(encoded_).subspan(4U, length);
    record.name.assign(name.begin(), name.end());
    CheckName(record.name);
    if (!previous_.empty() && record.name <= previous_) BadTree("duplicate or unordered table artifact");
    previous_ = record.name;
    const auto type = encoded_[4U + length];
    record.directory = type == 'D';
    record.size = ReadLe64(encoded_, 5U + length);
    std::ranges::copy(std::span(encoded_).subspan(13U + length, record.digest.size()), record.digest.begin());
    if ((!record.directory && type != 'F') || (record.directory && (record.size != 0U || record.digest != Digest{})))
        BadTree("invalid table artifact type");
    if (whole_) {
        if (record.size > records_.tree.content_bytes - content_) BadTree("table contents exceed their declared size");
        content_ += record.size;
        digest_.Add(encoded_, record.size);
    }
    return record;
}

void ReplicationTreeReader::Seek(std::uint64_t position) {
    if (position >= records_.tree.record_bytes) throw std::invalid_argument("table record is outside the tree");
    whole_ = false;
    position_ = position;
    previous_.clear();
    buffer_.clear();
    buffer_at_ = 0U;
}

Bytes ReadTreeRecords(const ReplicationTreeRecords& records, std::uint64_t offset, std::size_t limit) {
    if (offset >= records.tree.record_bytes) throw std::invalid_argument("offset is outside the table records");
    const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(
        std::min(limit, kReplicationPieceBytes), records.tree.record_bytes - offset));
    SharedFileHandle file(records.file);
    auto bytes = file.ReadAt(records.offset + offset, count);
    if (bytes.size() != count) BadTree("table records shortened");
    return bytes;
}

Bytes ReadTreeContent(const ReplicationTreeRecords& records, const Path& tables, std::uint64_t position,
    std::uint64_t offset, std::size_t limit) {
    ReplicationTreeReader reader(records);
    reader.Seek(position);
    auto record = reader.Next();
    if (!record || record->directory || offset >= record->size)
        throw std::invalid_argument("offset is outside the table file");
    limit = std::min(limit, kReplicationPieceBytes);
    Bytes bytes;
    bytes.reserve(limit);
    while (record && bytes.size() != limit) {
        if (!record->directory && record->size != 0U) {
            const auto path = TreeFile(tables, record->name);
            RequireNoPathLinks(tables, path.lexically_relative(tables));
            SharedFileHandle file(path, true);
            if (file.Size() != record->size) BadTree("table file size differs from its record: " + path.string());
            const auto count = static_cast<std::size_t>(
                std::min<std::uint64_t>(record->size - offset, limit - bytes.size()));
            const auto part = file.ReadAt(offset, count);
            if (part.size() != count) BadTree("table file shortened: " + path.string());
            bytes.insert(bytes.end(), part.begin(), part.end());
            offset = 0U;
        }
        record = reader.Next();
    }
    return bytes;
}

void CheckReplicationTree(const ReplicationTreeRecords& records, const Path& tables, ReplicationTreeCheck check) {
    const auto names = TreeNames(tables);
    auto next = names.begin();
    ReplicationTreeReader reader(records);
    while (const auto record = reader.Next()) {
        if (next == names.end() || next->name != record->name || next->directory != record->directory)
            BadTree("table names differ from their records at " + record->name);
        ++next;
        if (record->directory) continue;
        const auto path = TreeFile(tables, record->name);
        if (std::filesystem::file_size(path) != record->size)
            BadTree("table file size differs from its record: " + path.string());
        if (check == ReplicationTreeCheck::kMetadata && DeferredReplicationPayload(record->name)) continue;
        crypto::Sha256 hash;
        HashFile(path, record->size, hash);
        if (hash.Finish() != record->digest) BadTree("table artifact checksum mismatch: " + path.string());
    }
    if (next != names.end()) BadTree("unexpected table artifact " + next->name);
}

Path StagedReplicationTables(const Path& root, const Digest& digest) {
    return TreeDirectory(root, digest) / "tables";
}

ReplicationTreeRecords StagedReplicationRecords(const Path& root, const ReplicationTree& tree) {
    return {.file = TreeDirectory(root, tree.digest) / kRecordsName, .tree = tree};
}

void StageReplicationTree(const Path& root, const ReplicationTree& tree, const ReplicationTreeSource& source,
    const std::function<Path(std::string_view)>& local) {
    const auto target = TreeDirectory(root, tree.digest);
    if (Present(target / "tables") && Present(target / kRecordsName)) {
        try {
            CheckReplicationTree(StagedReplicationRecords(root, tree), target / "tables", ReplicationTreeCheck::kMetadata);
            // An earlier attempt may have stopped between the rename and its
            // sync. The log can commit to this tree next.
            SyncParentDirectory(target);
            if (source.report) {
                ReplicationTreeProgress complete{.bytes = tree.content_bytes};
                ReplicationTreeReader reader(StagedReplicationRecords(root, tree));
                while (const auto record = reader.Next()) complete.total_files += record->directory ? 0U : 1U;
                complete.files = complete.total_files;
                source.report(complete);
            }
            return;
        } catch (const ReplicationTreeError& error) {
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "staged replication tables are damaged; staging them again",
                {{"path", target.string()}, {"error", error.what()}});
        }
    }
    if (Present(target)) {
        std::filesystem::remove_all(target);
        SyncParentDirectory(target);
    }
    const auto unfinished = Trees(root) / kUnfinished;
    const auto tables = unfinished / "tables";
    EnsureDirectoryPathExists(tables, true);
    const ReplicationTreeRecords records{.file = unfinished / kRecordsName, .tree = tree};
    if (!RecordsMatch(records)) {
        if (!source.records) BadTree("the table payload is missing");
        RequireSpace(unfinished, tree.record_bytes);
        AtomicWriteStream(records.file, [&](const AtomicFileSink& sink) {
            for (std::uint64_t at = 0U; at < tree.record_bytes;) {
                const auto limit = static_cast<std::size_t>(
                    std::min<std::uint64_t>(tree.record_bytes - at, kReplicationPieceBytes));
                const auto piece = source.records(at, limit);
                if (piece.size() != limit) BadTree("invalid table record piece length");
                sink(piece);
                at += limit;
            }
        }, true, true, nullptr, nullptr, false);
        if (!RecordsMatch(records)) BadTree("received table records differ from their digest");
    }
    std::uint64_t files = 0U;
    const auto staged = KeepWantedNames(records, tables, &files);
    // The next inventory repeats the records on the same filesystem.
    const auto missing = tree.content_bytes - staged;
    RequireSpace(unfinished, std::max(missing, missing + tree.record_bytes));
    TreeStage(records, tables, source, local, files).Fill();
    CheckReplicationTree(records, tables, ReplicationTreeCheck::kMetadata);
    const auto names = TreeNames(tables);
    for (auto it = names.rbegin(); it != names.rend(); ++it)
        if (it->directory) SyncDirectoryPath(TreeFile(tables, it->name));
    SyncDirectoryPath(tables);
    SyncDirectoryPath(unfinished);
    MoveTree(unfinished, target);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_STAGED_ONCE");
}

ReplicationTree DescribeReplicationTree(const Path& tables, const AtomicFileSink& sink) {
    ReplicationTreeDigest digest;
    for (auto& name : TreeNames(tables)) {
        const auto path = TreeFile(tables, name.name);
        ReplicationTreeRecord record{.name = std::move(name.name), .directory = name.directory};
        if (!record.directory) {
            record.size = std::filesystem::file_size(path);
            crypto::Sha256 hash;
            HashFile(path, record.size, hash);
            record.digest = hash.Finish();
        }
        Bytes encoded;
        AppendTreeRecord(encoded, record);
        digest.Add(encoded, record.size);
        if (sink) sink(encoded);
    }
    return digest.Finish();
}

void PruneReplicationTrees(const Path& root, std::span<const Digest> keep, bool reuse) {
    const auto trees = Trees(root);
    if (!Present(trees)) return;
    RequirePlainPath(trees, true);
    std::vector<Path> retained{trees / kUnfinished};
    for (const auto& digest : keep) retained.push_back(TreeDirectory(root, digest));
    std::vector<Path> unused;
    for (const auto& entry : std::filesystem::directory_iterator(trees)) {
        // An installed tree leaves its records behind without the tables.
        if (std::ranges::find(retained, entry.path()) == retained.end() || !Present(entry.path() / "tables"))
            unused.push_back(entry.path());
    }
    if (unused.empty()) return;
    for (const auto& path : unused) {
        if (reuse && Present(path / "tables") && !Present(trees / kUnfinished)) MoveTree(path, trees / kUnfinished);
        else std::filesystem::remove_all(path);
    }
    SyncDirectoryPath(trees);
}

void DiscardUnfinishedReplicationTree(const Path& root) {
    const auto unfinished = Trees(root) / kUnfinished;
    if (!Present(unfinished)) return;
    RequirePlainPath(unfinished, true);
    std::filesystem::remove_all(unfinished);
    SyncParentDirectory(unfinished);
}

}  // namespace chunkdb
