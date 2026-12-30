#pragma once

#include <cstdint>
#include <string>

#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"

namespace chunkdb {

// One look at this member. SHOW REPLICATION GROUP, HELLO and the metrics
// report the same fields of it.
struct ReplicationGroupView {
    ElectionStatus status{};
    // The last entry that the tables have. Never above the committed one.
    std::uint64_t applied = 0U;
    // Whether a write to a table gets no refusal here now.
    bool writable = false;
    // The members at the committed position.
    GroupMembers members{};
};
[[nodiscard]] ReplicationGroupView ViewReplicationGroup(const ReplicationGroup& group);

// The metrics of a managed server for SHOW METRICS (docs/EXPORTER.md). One
// look under the election's lock, no disk and no network.
[[nodiscard]] std::string RenderReplicationMetrics(const ReplicationGroup& group);

}  // namespace chunkdb
