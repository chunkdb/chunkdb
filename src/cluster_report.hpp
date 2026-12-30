#pragma once

#include <memory>
#include <string>

#include "chunkdb/chunk_store.hpp"
#include "range_records.hpp"

namespace chunkdb {

// What clients and tools read about the cluster of a replication group
// (docs/protocol/cluster.md).

// The reply of SHOW RANGE MAP: one map with its tables and the groups of its ranges. The
// records are those of the map group and have the map.
void AppendRangeMap(std::string& reply, const RangeRecords& records, const std::string& map);
// The reply of SHOW CLUSTER on a member of `group`, or on a server without a group.
void AppendCluster(std::string& reply, const RangeRecords& records, const StoreId& group);
// The value of `cluster` in the HELLO reply.
void AppendClusterHello(std::string& reply, const RangeRecords& records);

}  // namespace chunkdb
