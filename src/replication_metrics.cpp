#include "replication_metrics.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/metrics.hpp"
#include "replication_writes.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

class MetricsText {
  public:
    void Family(std::string_view name, std::string_view help, std::string_view type = "gauge") {
        name_ = name;
        text_ += "# HELP ";
        text_ += name_;
        text_ += ' ';
        text_ += help;
        text_ += "\n# TYPE ";
        text_ += name_;
        text_ += ' ';
        text_ += type;
        text_ += '\n';
    }
    // Of the last family.
    void Sample(std::uint64_t value, std::string_view labels = {}) {
        text_ += name_;
        if (!labels.empty()) {
            text_ += '{';
            text_ += labels;
            text_ += '}';
        }
        text_ += ' ';
        text_ += std::to_string(value);
        text_ += '\n';
    }
    void Gauge(std::string_view name, std::string_view help, std::uint64_t value) {
        Family(name, help);
        Sample(value);
    }
    [[nodiscard]] std::string Take() { return std::move(text_); }

  private:
    std::string name_{};
    std::string text_{};
};

std::string Label(std::string_view name, std::string_view value) {
    return std::string(name) + "=\"" + MetricsRegistry::EscapeLabelValue(value) + '"';
}

// A voter and the member that replaces it have one name, so the identity
// keeps their samples apart.
std::string MemberLabels(std::string_view name, const MemberIdentity& identity) {
    return Label("member_id", name) + ',' + Label("identity", StoreIdHex(identity));
}

void AppendMembers(MetricsText& text, const GroupMembers& members) {
    const auto count = [&](const auto& selects) {
        return static_cast<std::uint64_t>(std::ranges::count_if(members.members, selects));
    };
    text.Family("chunkdb_group_members", "Members of the committed configuration, by kind.");
    text.Sample(count([](const MemberRecord& member) { return member.voter; }), "kind=\"voter\"");
    text.Sample(count([](const MemberRecord& member) { return member.incoming; }), "kind=\"incoming_voter\"");
    text.Sample(count([](const MemberRecord& member) { return !member.voter && !member.incoming; }), "kind=\"learner\"");
}

// The numbers of a copy: the end of the metric's name, what it counts, and the value.
struct CopyMetric {
    std::string_view name;
    std::string_view help;
    std::optional<std::uint64_t> (*value)(const ElectionCopy&);
};
constexpr std::array<CopyMetric, 6U> kCopyMetrics{{
    {"copy_bytes", "Table bytes of the leader's directory that the copy has.",
        [](const ElectionCopy& copy) { return std::optional(copy.bytes); }},
    {"copy_total_bytes", "Table bytes of the leader's directory in all, once the leader has said it.",
        [](const ElectionCopy& copy) { return copy.total_bytes; }},
    {"copy_files", "Table files of the leader's directory that the copy has.",
        [](const ElectionCopy& copy) { return std::optional(copy.files); }},
    {"copy_total_files", "Table files of the leader's directory in all, once the leader has said it.",
        [](const ElectionCopy& copy) { return copy.total_files; }},
    {"copy_failed_tries", "Tries of the copy that failed since the member needs it.",
        [](const ElectionCopy& copy) { return std::optional(copy.failed_tries); }},
    {"copy_idle_seconds", "Full seconds since the copy last got further than any try before.",
        [](const ElectionCopy& copy) {
            return std::optional(static_cast<std::uint64_t>(std::chrono::floor<std::chrono::seconds>(copy.idle).count()));
        }},
}};

// What the leader knows of the others.
void AppendPeers(MetricsText& text, const ElectionStatus& status) {
    const auto family = [&](std::string_view name, std::string_view help, const auto& value) {
        text.Family(name, help);
        for (const auto& peer : status.peers)
            if (const std::optional<std::uint64_t> sample = value(peer))
                text.Sample(*sample, MemberLabels(peer.member, peer.identity));
    };
    using Peer = ElectionPeerStatus;
    family("chunkdb_group_member_connected", "Whether the leader has a session at the endpoint of the member.",
        [](const Peer& peer) { return peer.connected ? 1U : 0U; });
    family("chunkdb_group_member_matched_index", "Last log entry that the member confirmed to this leader.",
        [](const Peer& peer) { return peer.matched; });
    family("chunkdb_group_member_applied_index", "Last log entry that the tables of the member had in its last answer.",
        [](const Peer& peer) { return peer.applied; });
    // Zero means that this leader has no answer yet, not a member that lacks
    // the whole log.
    family("chunkdb_group_member_lag_entries", "Committed entries that the tables of the member lacked in its last answer.",
        [&](const Peer& peer) -> std::optional<std::uint64_t> {
            if (peer.applied == 0U) return std::nullopt;
            return status.committed.index - std::min(peer.applied, status.committed.index);
        });
    family("chunkdb_group_member_needs_snapshot", "Whether the member needs a copy of the leader's directory.",
        [](const Peer& peer) { return peer.needs_snapshot ? 1U : 0U; });
    for (const auto& metric : kCopyMetrics)
        family("chunkdb_group_member_" + std::string(metric.name), metric.help,
            [&](const Peer& peer) { return peer.copy ? metric.value(*peer.copy) : std::nullopt; });
}

}  // namespace

ReplicationGroupView ViewReplicationGroup(const ReplicationGroup& group) {
    ReplicationGroupView view;
    // Before the election's position, which can only be ahead of it then.
    view.applied = group.writes->Applied();
    // A new leader first applies what its log inherited. Zero until then.
    const auto serving_term = group.writes->ServingTerm();
    view.status = group.election->Status();
    view.members = *view.status.members;
    view.writable = view.status.serving && serving_term == view.status.state.term;
    return view;
}

std::string RenderReplicationMetrics(const ReplicationGroup& group) {
    const auto view = ViewReplicationGroup(group);
    const auto& status = view.status;
    MetricsText text;
    text.Family("chunkdb_group_info", "The replication group and this member. Always 1.");
    text.Sample(1U, Label("group_id", StoreIdHex(group.membership.group)) + ',' +
        MemberLabels(group.membership.local_member, group.membership.identity));
    text.Gauge("chunkdb_group_writes_fenced", "Whether this member refuses writes. 0 only on a leader with a quorum.",
        view.writable ? 0U : 1U);
    text.Gauge("chunkdb_group_term", "Persisted term of this member.", status.state.term);
    AppendMembers(text, view.members);
    text.Gauge("chunkdb_group_commit_index", "Last log entry that this member knows as committed.", status.committed.index);
    text.Gauge("chunkdb_group_applied_index", "Last log entry that the tables of this member have.", view.applied);
    text.Family("chunkdb_group_role", "1 for the role of this member and 0 for the others.");
    for (const auto role : kElectionRoles) text.Sample(role == status.role ? 1U : 0U, Label("role", role));
    text.Family("chunkdb_group_leader_changes_total", "Leaders in a new term that this member followed or became after its first one.",
        "counter");
    text.Sample(status.leader_changes);
    text.Gauge("chunkdb_group_last_index", "End of the log of this member, with entries that are not committed.", status.last.index);
    text.Gauge("chunkdb_group_snapshot_needed", "Whether this member needs a copy of the leader's directory.",
        status.wants_directory ? 1U : 0U);
    // No sample without a copy on its way.
    for (const auto& metric : kCopyMetrics) {
        text.Family("chunkdb_group_" + std::string(metric.name), metric.help);
        if (const auto value = status.copy ? metric.value(*status.copy) : std::nullopt) text.Sample(*value);
    }
    text.Family("chunkdb_group_snapshot_transfers_total", "Copies of a leader's directory for this member, by outcome.", "counter");
    text.Sample(group.snapshots_installed.load(std::memory_order_relaxed), "outcome=\"installed\"");
    text.Sample(group.snapshots_failed.load(std::memory_order_relaxed), "outcome=\"failed\"");
    // A failed log write leaves the end of the file unknown until a restart.
    if (status.enabled) {
        text.Gauge("chunkdb_group_durable_index", "Last log entry that this member has synced.", status.durable);
        text.Gauge("chunkdb_group_applied_durable_index", "Last log entry that the tables of this member hold durably.",
            status.applied_durable);
    }
    text.Gauge("chunkdb_group_undecided_writes", "Writes of this leader that no quorum has decided yet.",
        static_cast<std::uint64_t>(group.writes->Undecided(status.committed.index)));
    if (status.failures_tolerated)
        text.Gauge("chunkdb_group_failures_tolerated", "Voters that can fail now before writes stop.", *status.failures_tolerated);
    AppendPeers(text, status);
    return text.Take();
}

}  // namespace chunkdb
