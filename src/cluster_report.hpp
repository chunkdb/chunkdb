#pragma once

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "range_records.hpp"

namespace chunkdb {

class ReplicationGroup;

// What clients and tools read about the cluster of a replication group
// (docs/protocol/cluster.md).

// The endpoints of the members now, voters first. The records can still have older ones,
// so the replies below take those of the own group from here.
[[nodiscard]] std::vector<std::string> MemberEndpoints(const ReplicationGroup& group);

// The reply of SHOW RANGE MAP: one map with those of its tables that the client may read,
// and the groups of its ranges. The records are those of the map group and have the map.
void AppendRangeMap(std::string& reply, const RangeRecords& records, const std::string& map, const ReplicationGroup& own,
    const std::function<bool(const std::string& table)>& readable);
// The reply of SHOW CLUSTER on a member of `own`, or on a server without a group.
void AppendCluster(std::string& reply, const RangeRecords& records, const ReplicationGroup* own);
// The value of `cluster` in the HELLO reply.
void AppendClusterHello(std::string& reply, const RangeRecords& records, const ReplicationGroup& own);
// The reply of CLUSTER PROBE.
void AppendClusterProbe(std::string& reply, const ReplicationGroup& group, const RangeRecords& records);

}  // namespace chunkdb
