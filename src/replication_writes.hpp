#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <filesystem>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "commit_group_format.hpp"
#include "crypto.hpp"
#include "range_store.hpp"
#include "replication_election.hpp"
#include "replication_log_entry.hpp"
#include "replication_reads.hpp"
#include "replication_snapshot.hpp"
#include "replication_tree.hpp"
#include "replication_write_entry.hpp"
#include "txn_group.hpp"

namespace chunkdb {

class BackupCut;
class ReplicationIndexes;
class Table;
class TableCatalog;
struct IndexOffer;
struct IndexReport;
struct PreparedIndex;
struct TablePart;

struct ReplicationWriteOptions {
    // The longest wait for a claim, and then for the quorum.
    std::chrono::milliseconds quorum_timeout{5000};
    // Payload of log entries kept for members that are away.
    std::uint64_t retain_bytes = 256ULL * 1024ULL * 1024ULL;
    // How long a member keeps an index that the leader does not ask for.
    std::chrono::milliseconds index_idle{10000};
    // The longest handover that a statement asks for.
    std::chrono::milliseconds handover_time{5000};
    // How long new writes wait in a handover until another member is asked to lead.
    // Then they wait for its answer too, or for the end of the connection to it.
    std::chrono::milliseconds handover_pause{2000};
};

// How a member takes part in its replication group.
struct ReplicationOptions {
    ReplicationElectionOptions election{};
    ReplicationWriteOptions writes{};
};

struct HandoverRequest {
    // The term of the caller, in which this member has to lead.
    std::uint64_t term = 0U;
    // The next leader, or absent for the best one.
    std::optional<std::string> target{};
    // Replaces ReplicationWriteOptions::handover_time.
    std::optional<std::chrono::milliseconds> time{};
    // This leader loses its vote with the change of the members that is under way.
    bool leaves = false;
    // This server stops at the end of the time, so nothing may take longer.
    bool stops = false;
};

struct HandoverResult {
    enum class State {
        // The member below leads. That is this one if the caller named it, and it can be
        // another one than the target if that lost the election.
        kMoved,
        // Nothing changed for good, and this member leads.
        kFailed,
        // A member was asked to lead, and nobody is known to have been elected.
        kUnknown
    };
    State state = State::kFailed;
    // Of a failure, for a program and for people: string literals.
    std::string_view reason{};
    std::string_view detail{};
    // After a move.
    std::string leader{};
    std::string endpoint{};
    std::uint64_t term = 0U;
};

// A staged write whose decision this statement did not see.
class ReplicationOutcomeUnknownError : public WriteOutcomeUnknownError {
  public:
    ReplicationOutcomeUnknownError(std::string message, std::string_view reason)
        : WriteOutcomeUnknownError(std::move(message), Stage::kReplicationQuorum), reason_(reason) {}
    // quorum_timeout, leader_changed or storage: string literals.
    [[nodiscard]] std::string_view reason() const noexcept { return reason_; }

  private:
    std::string_view reason_;
};

// A write that was not applied: the group refuses it here and now.
class ReplicationWriteRefused : public std::runtime_error {
  public:
    ReplicationWriteRefused(std::string_view reason, std::string leader, std::string endpoint);
    [[nodiscard]] const std::string& reason() const noexcept { return reason_; }
    [[nodiscard]] const std::string& leader() const noexcept { return leader_; }
    [[nodiscard]] const std::string& endpoint() const noexcept { return endpoint_; }

  private:
    std::string reason_;
    std::string leader_;
    std::string endpoint_;
};

// Who may write or read-validate a chunk, from planning until the entry is
// applied or cut. A chunk mutex cannot say that: a waiting thread would block
// readers, and could not hand the lock over after a timeout. A request enters
// all its queues at once, so requests are served in one order and never wait
// in a circle. The owner's mutex guards every call.
class WriteClaims {
  public:
    using Key = std::pair<StoreId, ChunkCoord>;
    struct Request {
        // Whether the chunk is written; one that is only read shares it.
        std::map<Key, bool> chunks{};
        // Notified when an earlier request of a shared queue left.
        std::condition_variable_any changed{};
        bool discarded = false;
    };
    void Enter(const std::shared_ptr<Request>& request);
    [[nodiscard]] bool Granted(const Request& request) const;
    // Leaves every queue, or only those of chunks that are read.
    void Leave(const Request& request, bool reads_only = false) noexcept;
    // The leadership the claims belong to is over.
    void Discard() noexcept;

  private:
    friend struct ReplicationWritesTestAccess;
    std::map<Key, std::deque<std::shared_ptr<Request>>> queues_{};
};

// One owner at a time, in the order of arrival, for work that can take long.
// Unlike a mutex, a wait ends with a stop or at a deadline.
class WriteGate {
  public:
    [[nodiscard]] bool Enter(std::stop_token stop = {},
        std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    void Leave() noexcept;

    class Hold {
      public:
        Hold() = default;
        // Of a gate that the caller entered.
        explicit Hold(WriteGate& gate) noexcept : gate_(&gate) {}
        Hold(Hold&& other) noexcept : gate_(std::exchange(other.gate_, nullptr)) {}
        Hold& operator=(Hold&& other) noexcept {
            Release();
            gate_ = std::exchange(other.gate_, nullptr);
            return *this;
        }
        Hold(const Hold&) = delete;
        Hold& operator=(const Hold&) = delete;
        ~Hold() { Release(); }
        void Release() noexcept {
            if (auto* const gate = std::exchange(gate_, nullptr)) gate->Leave();
        }
        [[nodiscard]] explicit operator bool() const noexcept { return gate_ != nullptr; }

      private:
        WriteGate* gate_ = nullptr;
    };

  private:
    friend struct ReplicationWritesTestAccess;
    std::mutex mutex_;
    std::condition_variable_any changed_;
    // The owner first, then who waits.
    std::deque<std::uint64_t> queue_{};
    std::uint64_t next_ = 0U;
};

// One staged entry and the statement that waits for it. It owns its claims,
// so they outlive a statement that stopped waiting.
struct PendingWrite {
    // kTurn: the entry is next, and its statement applies it here on the table
    // that it holds closed.
    enum class State { kWaiting, kTurn, kApplied, kUnknown };
    DirectoryLogPosition position{};
    std::shared_ptr<WriteClaims::Request> claims{};
    std::optional<std::pair<std::string, std::string>> request{};
    std::size_t bytes = 0U;
    bool exclusive = false;
    // Tables that the applying thread needs open for an entry without claims.
    std::set<StoreId> tables{};
    State state = State::kWaiting;
    std::string_view reason{};
    std::condition_variable done{};
};

// The input and the outcome of planning one write.
struct ManagedCommit {
    std::vector<TxnGroupTable> tables{};
    std::chrono::steady_clock::time_point deadline{};
    const CommitRequestBinding* request = nullptr;
    std::uint64_t session_term = 0U;
    std::shared_ptr<WriteClaims::Request> claims{};
    // Unset when an edit refused the write or nothing changed.
    std::shared_ptr<PendingWrite> pending{};
    CommitGroupDecision decision{};
};

// A private copy of the leader's tables at one applied entry, for a member
// that the retained log cannot bring up to date. The files go with the last
// reader.
struct DirectoryCopy {
    explicit DirectoryCopy(std::filesystem::path path) : directory(std::move(path)) {}
    ~DirectoryCopy();
    DirectoryCopy(const DirectoryCopy&) = delete;
    DirectoryCopy& operator=(const DirectoryCopy&) = delete;

    const std::filesystem::path directory;
    DirectoryLogPosition position{};
    ReplicationTreeRecords records{};
    // The encoded snapshot that names them.
    std::vector<std::uint8_t> snapshot{};
    crypto::Sha256Digest digest{};
};

// What the statement of this thread still needs when it stages an entry or ends
// without one, above all the rights of its user. It can have waited for chunks,
// for a table or for its turn since it checked them, and a change of users can
// have been acknowledged meanwhile. The check throws the answer. It runs under
// the order mutex, so it takes no lock of a writer.
class StageCheck {
  public:
    // `check` outlives this object.
    explicit StageCheck(const std::function<void()>& check) noexcept;
    ~StageCheck();
    StageCheck(const StageCheck&) = delete;
    StageCheck& operator=(const StageCheck&) = delete;

  private:
    const std::function<void()>* previous_;
};

// The definitions that one entry changes, for those who watch them. Users can
// change with every entry, also without a table.
struct ChangedDefinitions {
    // Every name that a table of the entry had or gets.
    std::vector<std::string> tables{};
    // Every table, as after an installation.
    bool all = false;
};

// Synchronous writes of a replication group (docs/design/SYNCHRONOUS_WRITES.md). The
// leader's statements plan, stage an entry and wait. One thread on every
// member applies committed entries in log order. A change of a whole table
// runs beside it, one at a time, while entries of other tables go on.
//
// Lock order: the catalog's gate for captures, the exclusive gate, the pins of
// a copy, the catalog's lock for operations, the lock of the user registry, the
// durable mutex, the apply gate, the maintenance gates of tables,
// table leases, claims, chunk locks, the order mutex, this object's mutex, that
// of the index builds, the election's mutex. No disk or network wait holds one of
// the last five. The mutex of the slot acknowledgements comes after the records of
// a table's slots, and no other lock follows it. The
// applying thread waits under its gate for a change of a table, and that change
// for the pins, so nobody waits for the apply gate with pins while such a
// change runs. An installation and Stop first stop a change that only scans. An
// installation reads the users under the apply gate, because no statement and no
// change is left then.
class ReplicationWrites {
  public:
    ReplicationWrites(TableCatalog& catalog, std::shared_ptr<ReplicationElection> election,
        ReplicationWriteOptions options, DirectoryLogPosition applied);
    ~ReplicationWrites();
    ReplicationWrites(const ReplicationWrites&) = delete;
    ReplicationWrites& operator=(const ReplicationWrites&) = delete;

    // The threads that write the log, apply entries and make tables durable.
    // Tests leave them out and call SyncLog on the election and Step here.
    void Start();
    void Stop() noexcept;

    // Throws unless this session may write here now.
    void RequireLeader(std::uint64_t session_term) const;
    // The committed and applied result, or nothing when the write changed
    // nothing. An edit has its own outcome. Throws ReplicationWriteRefused
    // for a write that is not applied and WriteOutcomeUnknownError after a
    // wait without a decision.
    [[nodiscard]] std::optional<CommitGroupDecision> Commit(std::vector<TxnGroupTable> tables,
        std::chrono::milliseconds remaining, const CommitRequestBinding* request, std::uint64_t session_term);
    // For a statement that found nothing to do and answers without an entry. A
    // member that lost the leadership without knowing it can have found that in
    // an old state. Returns once a quorum has answered this leader in a round
    // that began after the call, whatever the clocks say, and throws
    // ReplicationWriteRefused otherwise. Every way of a statement through this
    // class calls it when nothing was staged.
    void ConfirmLeadership(std::uint64_t session_term);
    // Waits for the decision of a staged commit with this ID.
    void AwaitRequest(const std::pair<std::string, std::string>& key, std::chrono::steady_clock::time_point deadline);

    // A statement on the leader that changes definitions. `change` runs it and
    // calls DecideDefinition at the last point where it can still fail without
    // a change. `cancelled` ends the wait for the changes before this one, which
    // then has no other limit: an index is too much work to give up for one.
    void ChangeDefinition(std::uint64_t session_term, const std::function<void()>& change,
        std::stop_token cancelled = {});
    // Whether this thread runs such a statement.
    [[nodiscard]] static bool DecidingChange() noexcept;
    // CREATE INDEX on the leader. `prepare` checks the statement and offers the change
    // to the other members, who capture the writes and scan meanwhile as it does here,
    // for one table or for each part of a sharded one. It tells of each own build once
    // its table captures writes, and appends it. False if there is nothing to publish.
    // The log takes the index once this member, a quorum and every member that follows
    // are ready, and no change before that waits for a scan. Then `publish` decides it
    // among the other changes. If a build ends, `renew` can begin some of them again and
    // says whether the statement goes on. Builds that are left at the end are discarded.
    struct IndexOffering {
        std::function<void(ChangeEntry)> offer{};
        std::function<void(const PreparedIndex&)> add{};
    };
    void CreateIndex(std::uint64_t session_term,
        const std::function<bool(const IndexOffering& offering, std::vector<PreparedIndex>& builds)>& prepare,
        const std::function<void(std::span<const PreparedIndex> builds)>& publish,
        const std::function<bool(const IndexOffering& offering, std::vector<PreparedIndex>& builds)>& renew = {});
    [[nodiscard]] ReplicationIndexes& Indexes() const noexcept { return *indexes_; }
    // An index that the leader offers to this member. See
    // ReplicationIndexes::Answer.
    [[nodiscard]] IndexReport AnswerIndexOffer(const IndexOffer& offer);
    // Ends the builds for an offer that nobody repeats and that this member's
    // log does not need. Returns when to look again. The background thread's work.
    std::optional<std::chrono::steady_clock::time_point> ExpireIndexBuilds();
    // The last step before the first effect of a change, on every member. The
    // tables of the entry are closed and their writes durable, except those
    // that it creates or drops. On the statement's thread this stages the entry
    // and waits until every member may apply it and this one has applied
    // everything before it. On an applying thread the entry is decided already.
    // Then the directory durably names the entry, so that a restart finishes
    // exactly this change. The decided entry, in which every altered table and
    // every new slot has the next revisions of its store in `stores`. An entry
    // that changes ranges comes with the records that it was made from. After an
    // exception nothing may change here.
    [[nodiscard]] static ChangeEntry DecideDefinition(std::span<const ChunkStore* const> stores, ChangeEntry entry,
        std::shared_ptr<const RangeRecords> ranges = {});
    // The same for new definitions of sharded tables. `step` makes the records after
    // the entry from those before it, under the order mutex, so a change of a range
    // meanwhile either comes first and `step` refuses it, or finds the definition.
    using RangeStep = std::function<std::optional<RangeRecords>(const RangeRecords&)>;
    [[nodiscard]] static ChangeEntry DecideSharedDefinition(std::span<const ChunkStore* const> stores, ChangeEntry entry,
        const RangeStep& step);
    // The position of the definition that this thread makes, once it is decided.
    // On an applying thread also before that.
    [[nodiscard]] static DirectoryLogPosition DecidedPosition();
    // A change of range records that leaves every part and every sharded table in
    // place, as one entry of the log (docs/storage-format/ranges.md). `step` gets
    // the records after the last entry of the log, applied here or not, and
    // returns the next ones, or nothing if there is nothing to do. It runs under
    // the order mutex, so nothing else enters the log meanwhile, and it must not
    // wait. Like a write, the change waits for a handover and for room in the log. Returns once this member applied the entry, false without one. Throws
    // ReplicationWriteRefused, the unknown outcome after a wait, or what `step`
    // throws, and then nothing changed.
    [[nodiscard]] bool ChangeRanges(std::uint64_t session_term, const RangeStep& step);
    // On the leader: the records after the last entry of its log.
    [[nodiscard]] FollowedRanges StagedRanges();
    // Whether this member leads and gives the table new revisions. A part gets
    // them only while this group serves its range.
    [[nodiscard]] bool GivesRevisions(const ChunkStore& store) const;
    // Under the order mutex, for a change of these stores that is no write. While a
    // range of a map is split or moved, its tables and slots stay as they are.
    // Throws TableArgumentError with range_busy.
    void RequireQuietParts(std::span<const ChunkStore* const> stores) const;
    // Ends a long scan of a statement that would decide a definition: throws the
    // refusal once the term of that statement is over. Does nothing elsewhere.
    static void RequireDecidingLeader();
    // This thread applies a definition that the leader checked.
    [[nodiscard]] static bool ApplyingDefinition() noexcept;
    // `observer` runs once before (true) and once after (false) the applying
    // thread makes an entry that changes definitions or users. An empty
    // function removes it and waits for a running call.
    using DefinitionObserver = std::function<void(const ChangedDefinitions& changed, bool before)>;
    void ObserveDefinitions(const void* owner, DefinitionObserver observer);
    void NotifyDefinitions(const ChangedDefinitions& changed, bool before);

    // Applies what is ready and follows leadership. Whether it did anything.
    bool Step();
    // Whether this member accepts writes in this term. Cheap enough for every
    // step of a slot watch, which ends with the term.
    [[nodiscard]] bool Serves(std::uint64_t term) const noexcept {
        return term != 0U && serving_now_.load(std::memory_order_acquire) == term;
    }
    // Throws the refusal of a watch whose term is over. The caller has no lease.
    [[noreturn]] void RefuseSlotWatch() const { Refuse("not_leader"); }
    // A slot has an acknowledgement for the log. The caller can hold the lock of
    // its records.
    void NoteSlotAck() noexcept;
    // The slots thread's work: puts the acknowledged positions of all tables, and
    // with `check_limits` the slots over their size limit, into one entry and waits
    // until it is decided. Whether it staged one. A statement that needs a table
    // for itself waits for that entry as for a write. Does nothing while a handover
    // does the same.
    bool StageSlotProgress(bool check_limits);
    // Lets another voter lead. No change of a whole table and no cut of a copy runs
    // then. New writes wait for a moment, those on their way end with their result, and
    // the positions of the slots go into the log. Then the next leader gets the end of
    // the log and is asked to campaign. A write that waited goes on here if that fails.
    // Otherwise it is refused, like every one after it, and was not applied. Returns once
    // the start of the next term is committed here, or at the end of the time. `stop`
    // ends every wait. Throws ReplicationWriteRefused if this member does not lead in
    // that term.
    [[nodiscard]] HandoverResult HandOver(const HandoverRequest& request, std::stop_token stop = {});
    // Before a planned stop of the server. A leader hands over, and nobody elects this
    // member any more. Returns after `limit` at the latest, or after `stop`, and the
    // server can stop then whatever came of it. The log says what that was.
    void LeaveLeadership(std::chrono::milliseconds limit, std::stop_token stop = {}) noexcept;
    // The slots thread's work too: a leader whose vote goes to another member hands over
    // first. Whether it did.
    bool YieldLeadership(std::stop_token stop = {});
    // Returns once `reached` is true after an entry with slot positions. `reached`
    // can lease a table. Throws the refusal when this term is over, the wait limit
    // has passed or the server stops. A takeover has ended the old watch by then, so
    // the stop of its statement alone would come too late.
    void AwaitSlotProgress(std::uint64_t term, const std::function<bool()>& reached, std::stop_token server_stop = {});
    // Waits until no change of a whole table runs beside the applying thread.
    // False if `stop` ended the wait.
    bool AwaitTableChange(std::stop_token stop = {});
    // Runs in the thread that makes such a change, before its first step. The
    // name is that of its first table, if it has one.
    void SetTableChangeHookForTests(std::function<void(const std::string& table)> hook);
    // Runs in that thread after its last step or its failure, before anyone else
    // hears of the end.
    void SetTableChangeEndHookForTests(std::function<void()> hook);
    // Runs in the applying thread once it has applied an entry of a table or handed such
    // a change on, before it passes the entry.
    void SetTableChangeBegunHookForTests(std::function<void()> hook);
    // Runs in the applying thread between taking an entry and applying it.
    void SetEntryHookForTests(std::function<void(DirectoryLogPosition)> hook);
    // COMPACT TOMBSTONES on the leader: collects the empty chunks of the
    // table, then compacts on every member at one revision. The new floor.
    [[nodiscard]] std::uint64_t CompactTombstones(const std::shared_ptr<Table>& table, std::uint64_t before,
        std::uint64_t session_term);
    // Turns chunks that stayed empty since their deletion into tombstones on
    // every member: what the leader noted, and once in its term every table.
    // The number of collected chunks. The background thread's work.
    std::size_t CollectEmptyChunks();

    // The current copy, if it belongs to this term, reaches `index` and the
    // log still continues from it. Otherwise nothing, and the background
    // thread makes one.
    [[nodiscard]] std::shared_ptr<const DirectoryCopy> RequestCopy(std::uint64_t term, std::uint64_t index);
    [[nodiscard]] std::shared_ptr<const DirectoryCopy> CurrentCopy();
    // Makes the requested copy. Application only pauses for its cut.
    void MakeCopy(std::stop_token stop = {});
    // The cut of one copy of this member's tables, on a leader or a follower,
    // with or without a quorum: the state after one applied entry, which every
    // later leader keeps. `sample` runs at the cut, while nothing is applied.
    // A failed member refuses with ReplicationWriteRefused.
    [[nodiscard]] std::unique_ptr<BackupCut> CutForCopy(std::function<void(DirectoryLogPosition)> sample = {});
    static void DiscardCopies(const std::filesystem::path& root);

    // Around writes of a thread that runs no statement.
    class BackgroundScope {
      public:
        BackgroundScope() noexcept;
        ~BackgroundScope();
        BackgroundScope(const BackgroundScope&) = delete;
        BackgroundScope& operator=(const BackgroundScope&) = delete;

      private:
        bool previous_;
    };

    // Holds application and its bookkeeping while the directory is replaced.
    // Without Resume, a change that stopped for it starts again at the end.
    struct Pause {
        struct RepeatChange {
            void operator()(ReplicationWrites* owner) const noexcept { owner->RepeatStoppedChange(); }
        };
        std::unique_lock<std::mutex> durable;
        WriteGate::Hold apply;
        std::unique_ptr<ReplicationWrites, RepeatChange> change;
    };
    // Only on a member that follows and cannot start an election meanwhile.
    [[nodiscard]] Pause PauseApplication();
    // The tables are those of an installed directory at `applied`.
    void Resume(const Pause& pause, DirectoryLogPosition applied);
    // Makes every applied entry durable in the tables and lets the log drop
    // what it no longer needs.
    void MakeAppliedDurable();
    // The tables have every entry through this one.
    [[nodiscard]] std::uint64_t Applied() const noexcept { return applied_.load(std::memory_order_acquire); }
    // The last committed entry whose effect a statement that ended here can
    // have shown or made. Beside a change of a table that is after Applied().
    [[nodiscard]] DirectoryLogPosition Reached() const;
    // Begins the wait of a statement behind AFTER. `notify` runs at most once,
    // after the ticket is done. Throws ReadRefused if this member cannot meet
    // the requirement. The caller has checked the group of a position.
    [[nodiscard]] std::shared_ptr<ReadTicket> StartRead(const ReadRequirement& requirement,
        std::function<void()> notify);
    // Of a ticket that is done or past its deadline. Throws ReadRefused unless
    // the tables have what it requires.
    void FinishRead(const ReadTicket& ticket);
    // Lets reads of the latest state go on whose round a quorum has answered.
    // Whoever brings the election an answer calls this, because the applying
    // thread can wait for a disk or for a change of a table.
    void ConfirmReads();
    // This member could not apply or store an entry and needs a restart.
    [[nodiscard]] bool Failed() const noexcept { return failed_.load(std::memory_order_acquire); }
    // The entries that are staged here and not applied yet.
    [[nodiscard]] std::size_t Pending() const;
    // Those of them that lie above this committed index: no quorum has decided
    // them.
    [[nodiscard]] std::size_t Undecided(std::uint64_t committed) const;
    // The statements that wait for a quorum to confirm that this member leads,
    // in ConfirmLeadership or behind AFTER LATEST.
    [[nodiscard]] std::size_t Confirming() const { return reads_->Confirming(); }
    // The term this member accepts writes in, 0 while it does not.
    [[nodiscard]] std::uint64_t ServingTerm() const;

    // Startup, before the election exists. Cuts native WAL tails that a power
    // loss can leave in chunks of entries after the applied position.
    // A chunk whose WAL lost bytes there, with the first entry after the
    // applied position that writes it and the revision that entry follows.
    struct RepairedChunk {
        StoreId epoch{};
        ChunkCoord coord{};
        std::uint64_t entry = 0U;
        std::uint64_t before_revision = 0U;
    };
    [[nodiscard]] static std::vector<RepairedChunk> RepairTables(const std::filesystem::path& root,
        const ReplicationDirectoryLog& log);
    // Startup, with open tables: finishes the change that the directory names,
    // applies the committed entries the tables miss, makes them durable and
    // records the new applied position. Throws StartupStoppedError after `stop`,
    // and the next start does the same again.
    static void Recover(TableCatalog& catalog, ReplicationDirectoryLog& log,
        std::span<const RepairedChunk> repaired, std::stop_token stop);

  private:
    friend class ChunkStore;
    friend struct ReplicationWritesTestAccess;
    // The identity of the next commit. The order mutex is held from the first
    // of these until Stage, so log order is revision order in each table.
    [[nodiscard]] std::uint64_t NextTxn() noexcept { return next_txn_++; }
    // The first of `count` consecutive revisions. Refuses a part whose range does
    // not serve here: a copy has only the revisions of its source, and a range
    // that ends has its last one in the log.
    [[nodiscard]] std::uint64_t NextRevision(const ChunkStore& store, std::uint64_t count = 1U);
    void Stage(ManagedCommit& commit, const WriteEntry& entry);
    [[noreturn]] void RefuseRange(const RangeRecords& records, const TablePart& part) const;
    // Whether the group of these records takes writes in the range.
    [[nodiscard]] bool TakesWrites(const RangeRecords& records, const TablePart& part) const;
    // Puts a payload into the log, under the order mutex.
    [[nodiscard]] std::shared_ptr<PendingWrite> StagePayload(std::vector<std::uint8_t> payload,
        std::shared_ptr<WriteClaims::Request> claims, const std::optional<CommitRequestBinding>& request,
        std::uint64_t session_term, bool exclusive = false, std::set<StoreId> tables = {},
        std::shared_ptr<const RangeRecords> ranges = {});
    // Returns once this member applied the entry. Throws the unknown outcome.
    void Await(PendingWrite& pending);
    [[noreturn]] static void ThrowUnknown(bool waiting, std::string_view reason);
    // A statement of the leader that applies its own entry, on a table that
    // it holds closed.
    class Turn {
      public:
        Turn(ReplicationWrites& owner, std::uint64_t session_term) noexcept
            : owner_(owner), session_term_(session_term) {}
        ~Turn();
        Turn(const Turn&) = delete;
        Turn& operator=(const Turn&) = delete;
        // Throws the refusal once the term of the statement is over.
        void RequireTerm() const;
        // Stages the entry that `encode` makes under the order mutex, waits
        // for its turn and marks it as begun. `scope` has the tables that the
        // statement holds closed. After an exception nothing may change here. If
        // the entry is committed by then, this member has failed already.
        // `encode` sets `ranges` to the range records after an entry that changes them.
        void Take(const ChangeScope& scope, const std::function<std::vector<std::uint8_t>()>& encode,
            FollowedRanges* ranges = nullptr);
        // Of its entry, once it was taken.
        [[nodiscard]] DirectoryLogPosition position() const noexcept { return pending_->position; }
        [[nodiscard]] ReplicationWrites& owner() const noexcept { return owner_; }
        [[nodiscard]] bool taken() const noexcept { return pending_ != nullptr; }
        // The change is made, or this member failed as the statement did.
        void Finish(std::exception_ptr failure) noexcept;

      private:
        ReplicationWrites& owner_;
        const std::uint64_t session_term_;
        bool counted_ = false;
        std::shared_ptr<PendingWrite> pending_{};
    };
    class DefinitionScope;
    // Follows the range records under the order mutex, before the entry gets its
    // revisions. Returns the records after an entry that changes them.
    using RangeFollower = std::function<FollowedRanges(ReplicationWrites& owner, ChangeEntry& entry)>;
    [[nodiscard]] static ChangeEntry Decide(std::span<const ChunkStore* const> stores, ChangeEntry entry,
        const RangeFollower& follow);
    class CopyCut;
    // Owns claims until an entry takes them over.
    struct ClaimHold {
        ReplicationWrites& owner;
        std::shared_ptr<WriteClaims::Request> request;
        bool active = false;
        ~ClaimHold() { Release(); }
        void Release() noexcept;
        // The entry has the claims now.
        void Pass() noexcept;
    };
    // Gives the parts of a commit the name of their table, by which its frames, its
    // results and its feed know them. All of them have to be in one range, so the
    // names stay unique, and no table without a map may be among them.
    static void NameOneRange(std::vector<TxnGroupTable>& tables);
    void Claim(ClaimHold& hold, std::uint64_t session_term, std::chrono::steady_clock::time_point deadline);
    // A request with claims was staged or given up.
    void EndPlanning() noexcept;
    // Keeps new writes waiting. It ends with the term too.
    class WritePause {
      public:
        // Nothing if the term is over.
        WritePause(ReplicationWrites& owner, std::uint64_t term);
        ~WritePause() { End(); }
        WritePause(const WritePause&) = delete;
        WritePause& operator=(const WritePause&) = delete;
        void End() noexcept;
        // Nobody writes here any more, and the applying thread is about to notice that.
        // The writers wait for it, because it tells them who leads.
        void LeaveToTerm() noexcept { active_ = false; }

      private:
        ReplicationWrites& owner_;
        bool active_ = false;
    };
    // Waits until no write is on its way and no entry is undecided. False after the
    // term, the deadline or the stop.
    [[nodiscard]] bool AwaitQuiet(std::uint64_t term, std::chrono::steady_clock::time_point deadline, std::stop_token stop);
    // StageSlotProgress for the owner of slot_stage_. It stops waiting for the entry at
    // the deadline.
    [[nodiscard]] bool StageSlots(bool check_limits,
        std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    // One successor, which has to be ready at `part`. Nothing if this member leads on
    // and another one can be asked; `detail` then has the reason.
    [[nodiscard]] std::optional<HandoverResult> TrySuccessor(const HandoverRequest& request, std::uint64_t settled,
        std::chrono::steady_clock::time_point part, std::chrono::steady_clock::time_point deadline,
        const std::stop_token& ended, const std::stop_token& stop, std::string_view& detail);
    // Whether a later term than this one has begun under another member.
    [[nodiscard]] bool LeadershipMoved(std::uint64_t term) const;
    [[nodiscard]] std::size_t CollectChunks(const std::shared_ptr<Table>& table, std::vector<ChunkCoord> chunks,
        std::uint64_t term);
    [[nodiscard]] std::size_t SweepTable(const std::shared_ptr<Table>& table, std::uint64_t term);

    [[noreturn]] void Refuse(std::string_view reason) const;
    [[noreturn]] void RefuseRead(std::string_view reason) const;
    // The wait of a statement for an entry, or for a quorum.
    [[nodiscard]] std::shared_ptr<ReadTicket> EnterWait(const std::shared_ptr<ReadWaits::Wait>& wait,
        const ReadRequirement& requirement);
    // Whether the group committed this position, of an index that the tables
    // have, as far as this process still knows.
    [[nodiscard]] bool InHistory(DirectoryLogPosition position) const;
    // The exclusive gate for a statement, or a refusal after the wait limit. With
    // `cancelled` there is no limit, and the gate is empty if that ended the wait.
    [[nodiscard]] WriteGate::Hold EnterExclusive(std::stop_token cancelled = {});
    // Under mutex_. Whether the change beside the applying thread has one of these
    // tables. Its statement opens them before its end is known here. A write that
    // follows a change which this member could not make would fit no member.
    [[nodiscard]] bool ChangingLocked(const WriteClaims::Request& claims, const std::set<StoreId>& tables) const;
    // The tables of this member are further than before.
    void NoteTables();
    // The applying thread's part of one entry. False, and nothing is applied,
    // if the entry waits for a change that stopped.
    [[nodiscard]] bool Apply(const DirectoryLogEntry& entry);
    // These tables hold the entry, durably or not.
    void NoteDirty(std::span<const StoreId> tables, std::size_t bytes);
    // Under mutex_: completes the waiter of an applied entry.
    void CompleteLocked(DirectoryLogPosition position) noexcept;
    // Names a change as begun, after the last step that may fail without it.
    using Mark = std::function<void()>;
    // Makes a change. False if the stop ended it before its first effect.
    using ChangeWork = std::function<bool(const Mark&, std::stop_token)>;
    // Replaces chunkdb.replication.apply, durably.
    static void MarkChange(const TableCatalog& catalog, DirectoryLogPosition position, const crypto::Sha256Digest& payload);
    // The same for the change that this thread makes, unless this member failed.
    void MarkOwnChange() const;
    // Makes a change of whole tables beside the applying thread: its statement
    // here, or a thread that does the same work. `name` is for messages.
    // `ranges` says that the entry also changes range records.
    void BeginTableChange(const DirectoryLogEntry& entry, ChangeScope scope, std::string name, ChangeWork work,
        bool ranges = false);
    void EndTableChange(std::exception_ptr failure) noexcept;
    // An installation and Stop need the threads that wait for a change, and a
    // change can scan a whole table before its first effect. From here on such
    // a change stops there, also one that begins later.
    void StopTableChange() noexcept;
    // Waits until the change is over or stopped. Whether it is over.
    bool AwaitTableChangeOrStop();
    // The thread of a stopped change waits here. Whether to make it again.
    bool AwaitRepeat();
    void RepeatStoppedChange() noexcept;
    // Under mutex_. Its entry stays unapplied here.
    void DropStoppedChangeLocked() noexcept;
    static void ApplyEntry(TableCatalog& catalog, const WriteEntry& entry, bool redo,
        std::vector<WriteClaims::Key>* emptied = nullptr);
    static void ApplyCollection(TableCatalog& catalog, const MaintenanceEntry& entry);
    static void ApplySlotProgress(TableCatalog& catalog, const SlotProgressEntry& entry);
    // Also after a restart: they change nothing where their effect is there.
    static void ApplyCompaction(TableCatalog& catalog, const MaintenanceEntry& entry, const Mark& mark);
    [[nodiscard]] static bool ApplyDefinition(TableCatalog& catalog, const ChangeEntry& entry,
        DirectoryLogPosition position, const Mark& mark, std::stop_token stop = {});
    // Replaces the range records, durably. A restart leaves them alone where they
    // are further already.
    static void ApplyRanges(TableCatalog& catalog, const DirectoryLogEntry& entry);
    // So much is applied and not durable that the applying thread waits.
    [[nodiscard]] bool TablesFallBehind();
    static void MakeTablesDurable(TableCatalog& catalog, const std::set<StoreId>& tables);
    // Does nothing once Stop has begun, and returns false then.
    [[nodiscard]] bool OpenSequence(std::uint64_t term);
    void LoseLeadership(std::string_view reason) noexcept;
    void Fail(const std::exception& error) noexcept;
    void Finish(PendingWrite& pending, PendingWrite::State state, std::string_view reason) noexcept;
    void RunLog(std::stop_token stop);
    void RunApply(std::stop_token stop);
    void RunDurable(std::stop_token stop);
    void RunBackground(std::stop_token stop);
    void RunSlots(std::stop_token stop);

    TableCatalog& catalog_;
    const std::shared_ptr<ReplicationElection> election_;
    const ReplicationWriteOptions options_;

    // A statement that closes a table for its own entry, or a copy until its
    // cut. Each would wait for the other's part of the applying thread.
    WriteGate exclusive_;
    // Held while an entry is applied.
    WriteGate apply_;

    // Chooses transaction IDs and revisions; nothing waits under it.
    std::mutex order_mutex_;
    std::uint64_t next_txn_ = 1U;
    std::map<StoreId, std::uint64_t> next_revision_{};
    // The range records after the last entry of this leader's log.
    FollowedRanges ranges_ = WithDigest({});

    mutable std::mutex mutex_;
    WriteClaims claims_{};
    // See WritePause.
    bool paused_ = false;
    // The same for a thread that ends its planning without the mutex.
    std::atomic<bool> pausing_{false};
    // Requests that entered the claims and have no entry yet, also those for no chunk.
    std::atomic<std::size_t> planning_{0U};
    std::map<std::uint64_t, std::shared_ptr<PendingWrite>> pending_{};
    std::set<std::pair<std::string, std::string>> pending_requests_{};
    std::condition_variable_any requests_changed_{};
    // An entry was decided or a change of a table ended, so another can be staged.
    std::condition_variable_any room_{};
    std::size_t pending_bytes_ = 0U;
    // The term this member accepts writes in, 0 while it does not.
    std::uint64_t serving_term_ = 0U;
    // The same for readers without the mutex.
    std::atomic<std::uint64_t> serving_now_{0U};
    // Chunks that entries of this term emptied, by table epoch.
    std::set<WriteClaims::Key> emptied_{};
    // More of them than the set holds, or none seen yet: read every table.
    bool sweep_ = false;
    // Parts whose range took no writes when their empty chunks were due. They are
    // read as a whole once it does.
    std::set<StoreId> unswept_{};

    // The change that runs beside the applying thread, which has passed its
    // entry, and the last index that it passed.
    struct TableChange {
        DirectoryLogPosition position{};
        crypto::Sha256Digest payload{};
        ChangeScope scope{};
        std::string name{};
        std::size_t bytes = 0U;
        // A later change of the range records waits for it.
        bool ranges = false;
        std::stop_source stop{};
        // It has no effect yet, and its thread waits to repeat or drop it.
        bool stopped = false;
    };
    std::optional<TableChange> change_{};
    // Between StopTableChange and RepeatStoppedChange.
    bool stop_changes_ = false;
    std::condition_variable_any change_done_{};
    // Ends the wait of a copy for the apply gate when a change begins.
    std::stop_source cut_abort_{std::nostopstate};
    std::uint64_t passed_ = 0U;
    std::uint64_t passed_term_ = 0U;
    // The last entry that began to change tables here.
    DirectoryLogPosition reached_{};
    // The applied position at the start or an installation, then the first
    // passed entry of each later term.
    std::vector<DirectoryLogPosition> terms_{};
    std::function<void(const std::string&)> change_hook_{};
    std::function<void()> change_end_hook_{};
    std::function<void()> change_begun_hook_{};
    std::function<void(DirectoryLogPosition)> entry_hook_{};
    // The work of an entry that no statement here waits for.
    std::jthread change_thread_{};

    // The last entry the applying thread passed, under the apply gate.
    DirectoryLogPosition cursor_{};
    std::atomic<std::uint64_t> applied_{0U};
    std::atomic<bool> failed_{false};


    std::mutex durable_mutex_;
    std::mutex dirty_mutex_;
    std::condition_variable_any dirty_changed_{};
    // The applying thread waits for this one when too much would need a redo.
    std::condition_variable_any durable_changed_{};
    std::size_t undurable_bytes_ = 0U;
    // Statements whose turn the applying thread has to reach.
    std::atomic<std::size_t> turns_{0U};
    std::set<StoreId> dirty_{};
    std::size_t dirty_bytes_ = 0U;
    std::size_t dirty_entries_ = 0U;
    std::chrono::steady_clock::time_point dirty_since_{};

    std::mutex background_mutex_;
    std::condition_variable_any background_changed_{};
    bool collect_ = false;
    bool copy_wanted_ = false;
    bool index_offered_ = false;
    std::shared_ptr<DirectoryCopy> copy_{};
    std::chrono::steady_clock::time_point copy_used_{};
    std::stop_source copy_stop_{};
    // The log keeps what follows a copy for a while.
    std::atomic<std::uint64_t> hold_{std::numeric_limits<std::uint64_t>::max()};

    // One thread at a time stages slot positions.
    WriteGate slot_stage_;
    std::mutex slots_mutex_;
    std::condition_variable_any acks_arrived_{};
    std::atomic<bool> acks_waiting_{false};
    // Entries with slot positions that this member applied, and ends of a term.
    std::uint64_t slot_rounds_ = 0U;
    std::condition_variable_any slots_moved_{};
    // The last position of an entry that had no room for all of them, for the
    // thread that stages them. The next entry goes on after it.
    std::optional<std::tuple<StoreId, std::string, std::uint16_t>> slot_cursor_{};

    // Waits enter it under mutex_, which orders them with the applied position.
    const std::shared_ptr<ReadWaits> reads_ = std::make_shared<ReadWaits>();

    std::mutex observers_mutex_;
    std::map<const void*, DefinitionObserver> observers_{};

    const std::unique_ptr<ReplicationIndexes> indexes_;

    std::vector<std::jthread> threads_{};
    bool stopped_ = false;
    // Under mutex_. No term begins any more.
    bool stopping_ = false;
};

}  // namespace chunkdb
