#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunk_connection.hpp"
#include "chunkdb/table_catalog.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_write_entry.hpp"

namespace chunkdb {

// An index that the leader builds and that the other members shall build too
// (docs/design/INDEXES.md, Replication groups).
struct IndexOffer {
    std::uint64_t term = 0U;
    // A change entry with the ALTER that would publish the index, or for a sharded
    // table with one for each of its parts. The log never has it. No two offers of a
    // term have the same bytes.
    std::vector<std::uint8_t> payload{};
    friend bool operator==(const IndexOffer&, const IndexOffer&) = default;
};

// How far a member is with an offered index.
struct IndexReport {
    enum class State { kBuilding, kReady, kFailed };
    State state = State::kBuilding;
    std::uint64_t chunks_done = 0U;
    // 0 before the scan begins.
    std::uint64_t chunks_total = 0U;
    // Of a failure, for the log of the leader.
    std::string reason{};
};

[[nodiscard]] ReplicationStatement IndexOfferStatement(const std::string& instance, const IndexOffer& offer);
void AppendIndexReport(std::string& reply, const IndexReport& report);
// Throws std::runtime_error for a reply that AppendIndexReport does not write.
[[nodiscard]] IndexReport ReadIndexReport(const ChunkReplyMap& reply);
// What an error reply to an offer says about the build. Nothing for one that
// says nothing about it, such as BUSY. Another connection then asks again.
[[nodiscard]] std::optional<IndexReport> ReadIndexRefusal(std::string_view reply);

// A member could not build the index, so the group does not get it.
class IndexBuildFailedError : public std::runtime_error {
  public:
    explicit IndexBuildFailedError(std::string member);
    [[nodiscard]] const std::string& member() const noexcept { return member_; }

  private:
    std::string member_;
};

// The builds of indexes that the log has not published yet. The statement of
// the leader offers its index to the others and waits until they are ready. An index
// of a sharded table is one build for each part, all offered and awaited together.
// Another member builds an offered index beside the log and keeps it until the
// log publishes it or the leader stops asking. An offer only prepares derived
// data, so a crash forgets it, and a member without the build scans once the log
// has the index.
//
// Its mutex comes after chunk locks and before the mutex of the election. No
// call into the catalog is made under it.
class ReplicationIndexes {
  public:
    using Clock = std::chrono::steady_clock;

    ReplicationIndexes(TableCatalog& catalog, ReplicationElection* election, std::chrono::milliseconds idle);
    ~ReplicationIndexes();
    ReplicationIndexes(const ReplicationIndexes&) = delete;
    ReplicationIndexes& operator=(const ReplicationIndexes&) = delete;

    // The statement of the leader, from before its scan until the log has the
    // index or the statement gave up.
    class Statement {
      public:
        // Throws while another statement of this leader builds an index.
        Statement(ReplicationIndexes& owner, std::uint64_t term);
        ~Statement();
        Statement(const Statement&) = delete;
        Statement& operator=(const Statement&) = delete;
        // The tables of the entry have the revisions that they did not give by then.
        void Offer(ChangeEntry entry);
        // A build of this member, as soon as its table captures writes. The end of the
        // leadership stops it.
        void Add(const PreparedIndex& index);
        // kReady once this member, a quorum and every member that follows have
        // all builds, also while writes go on. kLost if the leadership ended, and
        // kEnded if an own build did. Throws IndexBuildFailedError for the
        // build of another member, and ends with the statement.
        enum class Outcome { kReady, kLost, kEnded };
        [[nodiscard]] Outcome Await(std::span<const PreparedIndex> indexes);

      private:
        ReplicationIndexes& owner_;
    };
    // What the connections to the other members ask them for, and their answers.
    [[nodiscard]] std::shared_ptr<const IndexOffer> Offered() const;
    void Observe(const MemberIdentity& member, const IndexOffer& offer, IndexReport report);
    // The connection to the member ended, and with it what it said.
    void Forget(const MemberIdentity& member);
    // Whether a statement of this leader waits for this build.
    [[nodiscard]] bool Leads(const TableIndexBuild& build) const;
    void LoseLeadership() noexcept;

    // An offer of the leader to this member, which begins the build or says how
    // it goes on. Does not wait for a table or a disk. Throws
    // std::invalid_argument for an offer that is none.
    [[nodiscard]] IndexReport Answer(const IndexOffer& offer);
    // This member applied the log through `index` or installed a directory.
    // `term` is that of the last entry, or 0 while a change of a table still
    // runs. Once a member applied the start of a term, no earlier leader can
    // publish an index.
    void Applied(std::uint64_t index, std::uint64_t term);
    // Ends the builds that the leader did not ask for during the idle time. The
    // log can hold the definition by then, so a build stays until this member has
    // applied all that its log has now, through `last`. Returns when to look
    // again, if a build is left that nobody waits for in the log.
    std::optional<Clock::time_point> Expire(std::uint64_t applied, std::uint64_t last);
    // For a statement of this member as the leader: ends every build that an
    // earlier leader asked for, and waits until its table is free.
    void EndPreparations();
    // The builds for a leader whose threads still run.
    [[nodiscard]] std::size_t Preparations() const;
    // Before the tables close for good.
    void Stop() noexcept;

  private:
    struct Preparation;
    struct Target;
    struct Led {
        std::uint64_t term = 0U;
        std::shared_ptr<const IndexOffer> offer{};
        std::vector<std::shared_ptr<TableIndexBuild>> builds{};
        std::map<MemberIdentity, IndexReport> reports{};
        bool lost = false;
    };
    // The table of an offer, as soon as it has everything that it had on the
    // leader. Without a table nobody wants the index any more.
    struct Place {
        std::shared_ptr<Table> table{};
        // The log has published the index already.
        bool published = false;
    };
    void Notify() noexcept;
    void Run(Preparation& own) noexcept;
    // Makes the missing builds and keeps all of them until one ends. Whether to look
    // at the tables again.
    [[nodiscard]] bool Prepare(Preparation& own);
    // One attempt for one table. It then has its build or is published already, or the
    // table has to be looked at again. False if nobody wants it any more or it failed.
    [[nodiscard]] bool Build(Preparation& own, Target& target);
    [[nodiscard]] Place AwaitTable(Preparation& own, const Target& target);
    // Another offer for the table took the place of these.
    void EndEarlier(Preparation& own, const StoreId& epoch);
    // Until nobody wants the builds, the log took one, or one failed.
    void Keep(Preparation& own);
    // Gives one build back. False if it failed, which ends the preparation.
    [[nodiscard]] bool Release(Preparation& own, Target& target);
    void Conclude(Preparation& own, IndexReport::State state, std::string reason);
    using PreparationList = std::vector<std::shared_ptr<Preparation>>;
    // Under the mutex: nobody wants these builds any more. Returns the ones that
    // still run, and the caller stops them without the mutex.
    [[nodiscard]] PreparationList Abandon(const std::function<bool(const Preparation&)>& unwanted);
    void End(const PreparationList& abandoned) noexcept;
    // Under the mutex: takes out what no question can concern any more. The
    // caller drops it without the mutex.
    [[nodiscard]] PreparationList TakeEnded();

    TableCatalog& catalog_;
    ReplicationElection* const election_;
    const std::chrono::milliseconds idle_;

    mutable std::mutex mutex_;
    std::condition_variable_any changed_;
    std::optional<Led> led_{};
    std::uint64_t last_offer_ms_ = 0U;
    // In the order of their offers. Only the last one is still offered.
    PreparationList preparations_;
    std::uint64_t offers_ = 0U;
    // Rises with each call of Applied.
    std::uint64_t applied_ = 0U;
    bool stopped_ = false;
};

}  // namespace chunkdb
