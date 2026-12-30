#include "replication_indexes.hpp"

#include <algorithm>
#include <exception>
#include <stop_token>
#include <system_error>
#include <thread>

#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "decimal.hpp"
#include "feature_flags.hpp"
#include "replication_write_entry.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"

namespace chunkdb {
namespace {

using ReportState = IndexReport::State;
using BuildState = TableIndexBuild::State;

// Builds that an earlier offer left behind. Each one goes away by itself, so
// this only bounds a leader that offers one index after the other in vain.
constexpr std::uint64_t kMaxPreparations = 4U;

std::string_view StateName(ReportState state) {
    switch (state) {
        case ReportState::kBuilding: return "building";
        case ReportState::kReady: return "ready";
        case ReportState::kFailed: return "failed";
    }
    throw std::logic_error("an index report has no such state");
}

std::string FailureOf(const TableIndexBuild& build) {
    std::exception_ptr failure;
    {
        const std::lock_guard lock(build.mutex);
        failure = build.failure;
    }
    if (failure) {
        try {
            std::rethrow_exception(failure);
        } catch (const std::exception& error) {
            return error.what();
        }
    }
    return "the capture of the writes beside the build reached its limit, or the table was closed";
}

// The definition was published, or the build was taken away from its owner.
bool Over(const TableIndexBuild& build) {
    const std::lock_guard lock(build.mutex);
    return build.finished;
}

}  // namespace

ReplicationStatement IndexOfferStatement(const std::string& instance, const IndexOffer& offer) {
    ReplicationStatement statement;
    statement.line = "REPLICATION PREPARE '" + instance + "' " + std::to_string(offer.term) + " $1";
    statement.parameter = offer.payload;
    return statement;
}

void AppendIndexReport(std::string& reply, const IndexReport& report) {
    Protocol::AppendMapHeader(reply, 4U);
    Protocol::AppendBulk(reply, "state");
    Protocol::AppendBulk(reply, StateName(report.state));
    Protocol::AppendBulk(reply, "done");
    Protocol::AppendInteger(reply, report.chunks_done);
    Protocol::AppendBulk(reply, "total");
    Protocol::AppendInteger(reply, report.chunks_total);
    Protocol::AppendBulk(reply, "reason");
    Protocol::AppendBulk(reply, report.reason);
}

IndexReport ReadIndexReport(const ChunkReplyMap& reply) {
    const auto invalid = [](std::string_view name) {
        return std::runtime_error("invalid index report field " + std::string(name));
    };
    const auto text = [&](std::string_view name) -> const std::string& {
        const auto field = reply.find(name);
        if (field == reply.end() || field->second.type != '$') throw invalid(name);
        return field->second.text;
    };
    const auto number = [&](std::string_view name) {
        const auto field = reply.find(name);
        if (field != reply.end() && (field->second.type == ':' || field->second.type == '(')) {
            if (const auto value = ParseDecimal<std::uint64_t>(field->second.text)) return *value;
        }
        throw invalid(name);
    };
    IndexReport report;
    const auto& state = text("state");
    if (state == StateName(ReportState::kReady)) report.state = ReportState::kReady;
    else if (state == StateName(ReportState::kFailed)) report.state = ReportState::kFailed;
    else if (state != StateName(ReportState::kBuilding)) throw invalid("state");
    report.chunks_done = number("done");
    report.chunks_total = number("total");
    report.reason = text("reason");
    return report;
}

std::optional<IndexReport> ReadIndexRefusal(std::string_view reply) {
    const auto begins = [&](std::string_view code) { return reply.starts_with("ERR " + std::string(code) + " "); };
    IndexReport report;
    // It has not heard of this leader yet or needs a restart. In both cases it
    // does not follow, or will be asked again.
    if (begins("INVALID_ARGUMENT reason=stale_term") || begins("INVALID_ARGUMENT reason=replication_fenced")) return report;
    // It cannot read the offer or does not know the statement.
    if (!begins("INVALID_ARGUMENT") && !begins("SYNTAX") && !begins("UNKNOWN_COMMAND")) return std::nullopt;
    report.state = ReportState::kFailed;
    report.reason = reply;
    return report;
}

IndexBuildFailedError::IndexBuildFailedError(std::string member)
    : std::runtime_error("member '" + member + "' could not build the index, so no member has it; the server log has "
          "the cause"),
      member_(std::move(member)) {}

// One index that a leader offered to this member. Its thread owns the build.
struct ReplicationIndexes::Preparation {
    explicit Preparation(IndexOffer offered) : offer(std::move(offered)) {
        const auto entry = DecodeChangeEntry(offer.payload);
        RequireApplicable(entry);
        if (entry.tables.size() != 1U || entry.tables.front().action != ChangeTable::Action::kAlter ||
                entry.tables.front().aspects != kChangeIndexes)
            throw std::runtime_error("the offered change is no index");
        const auto& table = entry.tables.front();
        const auto manifest = ParseStoreManifest(table.manifest);
        if (manifest.store_id != table.epoch || manifest.schema.version != table.schema_after || manifest.indexes.empty())
            throw std::runtime_error("the manifest of the offered index is another one");
        epoch = table.epoch;
        revision = table.revision;
        schema = table.schema_after;
        definition = manifest.indexes.back();
    }

    const IndexOffer offer;
    StoreId epoch{};
    std::uint64_t revision = 0U;
    std::uint64_t schema = 0U;
    TableIndexDefinition definition{};
    std::uint64_t number = 0U;
    // Ends every wait of the thread for a table, and its scan.
    StatementControl control{Clock::now(), 0U};

    // Under the mutex of the owner from here.
    Clock::time_point asked = Clock::now();
    IndexReport::State state = ReportState::kBuilding;
    std::string reason{};
    std::shared_ptr<TableIndexBuild> build{};
    bool unwanted = false;
    // Nobody asked for the idle time. The build goes once this member has
    // applied the log through here.
    std::optional<std::uint64_t> awaits{};
    // The thread is over and touches nothing any more.
    bool ended = false;

    // Destroyed first, which waits for it.
    std::jthread thread{};
};

ReplicationIndexes::ReplicationIndexes(TableCatalog& catalog, ReplicationElection* election,
    std::chrono::milliseconds idle)
    : catalog_(catalog), election_(election), idle_(idle) {}

ReplicationIndexes::~ReplicationIndexes() { Stop(); }

void ReplicationIndexes::Notify() noexcept {
    // Whoever is about to wait has looked by now, or looks after this.
    { const std::lock_guard lock(mutex_); }
    changed_.notify_all();
}

ReplicationIndexes::Statement::Statement(ReplicationIndexes& owner, std::uint64_t term) : owner_(owner) {
    const std::lock_guard lock(owner_.mutex_);
    if (owner_.led_)
        throw TableArgumentError("index_build_in_progress", "another index build is active in this replication group");
    owner_.led_.emplace().term = term;
}

ReplicationIndexes::Statement::~Statement() {
    const std::lock_guard lock(owner_.mutex_);
    owner_.led_.reset();
}

void ReplicationIndexes::Statement::Offer(const PreparedIndex& index, const ChangeTable& change) {
    ChangeEntry entry;
    entry.tables.push_back(change);
    const auto offer = std::make_shared<IndexOffer>();
    bool lost = false;
    {
        const std::lock_guard lock(owner_.mutex_);
        auto& led = owner_.led_.value();
        // Makes the bytes unique, so that a member never takes an old build,
        // or its failure, for this one.
        entry.created_ms = owner_.last_offer_ms_ = std::max(UnixMillisNow(), owner_.last_offer_ms_ + 1U);
        offer->term = led.term;
        offer->payload = EncodeChangeEntry(entry);
        led.offer = offer;
        led.build = index.build;
        lost = led.lost;
    }
    if (lost) index.build->stop.request_stop();
}

ReplicationIndexes::Statement::Outcome ReplicationIndexes::Statement::Await(const PreparedIndex& index) {
    auto& owner = owner_;
    const std::stop_callback ended(index.build->stop.get_token(), [&owner] { owner.Notify(); });
    std::optional<Outcome> outcome;
    std::string failed;
    std::string reason;
    const auto settled = [&] {
        const auto& led = owner.led_.value();
        const auto followers = owner.election_->Followers();
        if (led.lost || followers.term != led.term) {
            outcome = Outcome::kLost;
            return true;
        }
        if (index.build->state() != BuildState::kReady) {
            outcome = Outcome::kEnded;
            return true;
        }
        bool all = true;
        for (const auto& member : followers.following) {
            const auto report = led.reports.find(member);
            const auto state = report == led.reports.end() ? ReportState::kBuilding : report->second.state;
            if (state == ReportState::kFailed) {
                failed = followers.members->Find(member)->name;
                reason = report->second.reason;
                return true;
            }
            all = all && state == ReportState::kReady;
        }
        // The scan of a member that does not follow holds up nobody but itself.
        if (!all || !followers.members->Quorum([&](const MemberIdentity& member) {
                const auto report = led.reports.find(member);
                return member == followers.leader ||
                    (report != led.reports.end() && report->second.state == ReportState::kReady);
            })) return false;
        outcome = Outcome::kReady;
        return true;
    };
    {
        std::unique_lock lock(owner.mutex_);
        // Every answer of a member and every lost connection wakes this up, so it
        // also sees who has begun or ceased to follow.
        (void)owner.changed_.wait(lock, StatementStopToken(), settled);
    }
    if (!failed.empty()) {
        LogMessage(LogLevel::kWarn, LogComponent::kStore, "a member could not build an index of the replication group",
            {{"member", failed}, {"index", index.build->definition.name}, {"error", reason}});
        throw IndexBuildFailedError(failed);
    }
    if (outcome) return *outcome;
    CheckStatementCancellation();
    throw std::logic_error("the wait for an index ended without a reason");
}

std::shared_ptr<const IndexOffer> ReplicationIndexes::Offered() const {
    const std::lock_guard lock(mutex_);
    return led_ && !led_->lost ? led_->offer : nullptr;
}

void ReplicationIndexes::Observe(const MemberIdentity& member, const IndexOffer& offer, IndexReport report) {
    {
        const std::lock_guard lock(mutex_);
        if (!led_ || !led_->offer || *led_->offer != offer) return;
        led_->reports[member] = std::move(report);
    }
    changed_.notify_all();
}

void ReplicationIndexes::Forget(const MemberIdentity& member) {
    {
        const std::lock_guard lock(mutex_);
        if (!led_) return;
        led_->reports.erase(member);
    }
    changed_.notify_all();
}

bool ReplicationIndexes::Leads(const TableIndexBuild& build) const {
    const std::lock_guard lock(mutex_);
    return led_ && led_->build.get() == &build;
}

void ReplicationIndexes::LoseLeadership() noexcept {
    std::shared_ptr<TableIndexBuild> build;
    {
        const std::lock_guard lock(mutex_);
        if (!led_) return;
        led_->lost = true;
        build = led_->build;
    }
    changed_.notify_all();
    // Its scan can take long, and an installed directory waits for the statement.
    if (build) build->stop.request_stop();
}

ReplicationIndexes::PreparationList ReplicationIndexes::Abandon(const std::function<bool(const Preparation&)>& unwanted) {
    PreparationList running;
    for (const auto& preparation : preparations_) {
        if (preparation->ended || !unwanted(*preparation)) continue;
        preparation->unwanted = true;
        running.push_back(preparation);
    }
    return running;
}

void ReplicationIndexes::End(const PreparationList& abandoned) noexcept {
    if (abandoned.empty()) return;
    changed_.notify_all();
    // This runs the callbacks of the scan, which must not find the mutex held.
    for (const auto& preparation : abandoned) (void)preparation->control.RequestStop(StatementStopReason::kCancelled);
}

ReplicationIndexes::PreparationList ReplicationIndexes::TakeEnded() {
    const auto now = Clock::now();
    PreparationList ended;
    std::erase_if(preparations_, [&](const auto& preparation) {
        // The leader can still ask for the last one, whose result stays.
        const bool past = preparation->unwanted || preparation != preparations_.back() || now - preparation->asked >= idle_;
        if (!preparation->ended || !past) return false;
        ended.push_back(preparation);
        return true;
    });
    return ended;
}

IndexReport ReplicationIndexes::Answer(const IndexOffer& offer) {
    {
        const std::lock_guard lock(mutex_);
        if (!preparations_.empty() && !preparations_.back()->unwanted && preparations_.back()->offer == offer) {
            auto& own = *preparations_.back();
            own.asked = Clock::now();
            own.awaits.reset();
            IndexReport report;
            report.state = own.state;
            report.reason = own.reason;
            if (own.build) {
                report.chunks_done = own.build->chunks_done.load(std::memory_order_relaxed);
                report.chunks_total = own.build->chunks_total.load(std::memory_order_relaxed);
                // Its thread finds out what that means.
                if (own.build->state() == BuildState::kFailed) report.state = ReportState::kBuilding;
            }
            return report;
        }
    }
    std::shared_ptr<Preparation> next;
    try {
        next = std::make_shared<Preparation>(offer);
    } catch (const std::runtime_error& error) {
        // The same offer cannot be read later either.
        throw std::invalid_argument(error.what());
    }
    // Dropped after the lock.
    PreparationList ended;
    PreparationList abandoned;
    {
        const std::lock_guard lock(mutex_);
        if (stopped_) return {};
        ended = TakeEnded();
        next->number = ++offers_;
        // An earlier build stays until this one can begin. Its index can be in
        // the log already and wait for this member to apply that.
        abandoned = Abandon([&](const Preparation& earlier) {
            return !earlier.build || earlier.number + kMaxPreparations <= next->number;
        });
        preparations_.push_back(next);
        try {
            next->thread = std::jthread([this, own = next.get()] { Run(*own); });
        } catch (const std::system_error&) {
            preparations_.pop_back();
            throw;
        }
    }
    End(abandoned);
    return {};
}

void ReplicationIndexes::Applied(std::uint64_t index, std::uint64_t term) {
    PreparationList abandoned;
    {
        const std::lock_guard lock(mutex_);
        ++applied_;
        abandoned = Abandon([&](const Preparation& own) {
            return own.offer.term < term || (own.awaits && *own.awaits <= index);
        });
    }
    // Also without a build: the leader's statement waits here, and an entry can
    // have taken the last member away that it waits for.
    changed_.notify_all();
    End(abandoned);
}

std::optional<ReplicationIndexes::Clock::time_point> ReplicationIndexes::Expire(std::uint64_t applied, std::uint64_t last) {
    // Dropped after the lock.
    PreparationList ended;
    PreparationList abandoned;
    std::optional<Clock::time_point> next;
    {
        const std::lock_guard lock(mutex_);
        const auto now = Clock::now();
        ended = TakeEnded();
        for (const auto& own : preparations_)
            if (!own->awaits && now - own->asked >= idle_) own->awaits = last;
        abandoned = Abandon([&](const Preparation& own) { return own.awaits && *own.awaits <= applied; });
        for (const auto& own : preparations_) {
            // Applied ends the ones that wait for the log.
            if (own->unwanted || own->awaits) continue;
            const auto due = own->asked + idle_;
            next = next ? std::min(*next, due) : due;
        }
    }
    End(abandoned);
    return next;
}

void ReplicationIndexes::EndPreparations() {
    PreparationList abandoned;
    {
        const std::lock_guard lock(mutex_);
        abandoned = Abandon([](const Preparation&) { return true; });
    }
    if (abandoned.empty()) return;
    End(abandoned);
    {
        std::unique_lock lock(mutex_);
        if (changed_.wait(lock, StatementStopToken(), [&] {
                return std::ranges::all_of(abandoned, [](const auto& own) { return own->ended; });
            })) return;
    }
    CheckStatementCancellation();
}

std::size_t ReplicationIndexes::Preparations() const {
    const std::lock_guard lock(mutex_);
    return static_cast<std::size_t>(std::ranges::count_if(preparations_, [](const auto& own) { return !own->ended; }));
}

void ReplicationIndexes::Stop() noexcept {
    // Joined without the lock.
    PreparationList all;
    PreparationList abandoned;
    {
        const std::lock_guard lock(mutex_);
        stopped_ = true;
        abandoned = Abandon([](const Preparation&) { return true; });
        all.swap(preparations_);
    }
    End(abandoned);
}

void ReplicationIndexes::Conclude(Preparation& own, IndexReport::State state, std::string reason) {
    const std::lock_guard lock(mutex_);
    if (own.unwanted) return;
    // The heartbeats of a leader pass this lock, and a log that blocks must not
    // stop them.
    if (state == ReportState::kFailed)
        DeferLogMessage(LogLevel::kWarn, LogComponent::kStore, "an index for the replication group could not be built here",
            {{"index", own.definition.name}, {"error", reason}});
    own.state = state;
    own.reason = std::move(reason);
}

void ReplicationIndexes::Run(Preparation& own) noexcept {
    try {
        while (Prepare(own)) {}
    } catch (const std::exception& error) {
        Conclude(own, ReportState::kFailed, error.what());
    }
    const std::lock_guard lock(mutex_);
    own.build.reset();
    own.ended = true;
    changed_.notify_all();
}

ReplicationIndexes::Place ReplicationIndexes::AwaitTable(Preparation& own) {
    const ScopedStatementControl waits(&own.control);
    for (;;) {
        std::uint64_t seen = 0U;
        {
            const std::lock_guard lock(mutex_);
            if (own.unwanted) return {};
            seen = applied_;
        }
        if (const auto table = catalog_.FindByEpoch(own.epoch)) {
            const auto lease = table->Acquire();
            // Every change of the columns and the indexes has a revision. The
            // leader read its own when it had applied all before it, so from the
            // same one on this member has them too, and no later one comes before
            // the index. A new name or feature has none, and it can still
            // interrupt the build.
            if (lease && lease->store().CompletedRevision().value_or(0U) + 1U >= own.revision) {
                const auto info = table->Info();
                Place place;
                place.table = table;
                place.published = std::ranges::find(info.indexes, own.definition) != info.indexes.end();
                if (!place.published && info.schema.version != own.schema)
                    throw std::runtime_error("the columns of the table are not those of the leader");
                // The leader has the feature, so its entry is on the way here.
                const auto directory = ReadDataDirManifest(catalog_.data_dir());
                if (!directory) throw std::runtime_error("data directory manifest disappeared");
                if (place.published || (directory->features.incompat & kFeatureSecondaryIndexes) != 0U) return place;
            }
        }
        std::unique_lock lock(mutex_);
        changed_.wait(lock, [&] { return own.unwanted || applied_ != seen; });
    }
}

void ReplicationIndexes::EndEarlier(Preparation& own) {
    PreparationList earlier;
    {
        const std::lock_guard lock(mutex_);
        earlier = Abandon([&](const Preparation& other) {
            return other.number < own.number && other.epoch == own.epoch;
        });
    }
    if (earlier.empty()) return;
    End(earlier);
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [&] {
        return own.unwanted || std::ranges::all_of(earlier, [](const auto& other) { return other->ended; });
    });
}

std::optional<std::string> ReplicationIndexes::Keep(Preparation& own, const PreparedIndex& index) {
    const auto& build = *index.build;
    const std::stop_callback ended(build.stop.get_token(), [this] { Notify(); });
    {
        std::unique_lock lock(mutex_);
        if (build.state() == BuildState::kReady) own.state = ReportState::kReady;
        // The end of a change from the log comes through Applied.
        changed_.wait(lock, [&] { return own.unwanted || Over(build) || build.state() == BuildState::kFailed; });
        own.state = ReportState::kBuilding;
        if (own.unwanted || Over(build)) return std::nullopt;
    }
    return FailureOf(build);
}

bool ReplicationIndexes::Prepare(Preparation& own) {
    const auto place = AwaitTable(own);
    if (!place.table) return false;
    if (place.published) {
        Conclude(own, ReportState::kReady, {});
        return false;
    }
    EndEarlier(own);
    std::optional<std::string> failure;
    bool interrupted = false;
    PreparedIndex index;
    try {
        const ScopedStatementControl scan(&own.control);
        index = catalog_.PrepareIndex(place.table, own.definition, [&](const PreparedIndex& captured, const ChangeTable&) {
            const std::lock_guard lock(mutex_);
            own.build = captured.build;
        });
    } catch (const TableArgumentError& error) {
        if (error.reason() != "index_build_in_progress") {
            failure = error.what();
        } else if (const auto other = TableCatalog::CurrentIndexBuild(place.table)) {
            // The statement of this member as an earlier leader, which is about
            // to end, or a change from the log.
            std::unique_lock lock(other.build->mutex);
            (void)other.build->completed.wait(lock, own.control.StopToken(), [&] { return other.build->finished; });
            return true;
        } else {
            return true;
        }
    } catch (const std::exception& error) {
        failure = error.what();
    }
    if (index) {
        failure = Keep(own, index);
        // This waits for the change that stopped the build.
        catalog_.DiscardIndex(index);
        interrupted = index.build->interrupted.load();
    }
    {
        const std::lock_guard lock(mutex_);
        own.build.reset();
        if (own.unwanted) return false;
    }
    // After the publication the table has the index. An installed directory has
    // another table of this epoch.
    if (!failure || interrupted || catalog_.FindByEpoch(own.epoch) != place.table) return true;
    Conclude(own, ReportState::kFailed, std::move(*failure));
    return false;
}

}  // namespace chunkdb
