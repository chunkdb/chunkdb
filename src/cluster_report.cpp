#include "cluster_report.hpp"

#include <algorithm>
#include <cstdint>
#include <set>
#include <string_view>
#include <vector>

#include "chunkdb/protocol.hpp"
#include "range_map.hpp"

namespace chunkdb {
namespace {

void Text(std::string& reply, std::string_view key, std::string_view value) {
    Protocol::AppendBulk(reply, key);
    Protocol::AppendBulk(reply, value);
}

void Number(std::string& reply, std::string_view key, std::uint64_t value) {
    Protocol::AppendBulk(reply, key);
    Protocol::AppendInteger(reply, value);
}

// Only the map group has a version.
void Version(std::string& reply, const ClusterRecord& cluster) {
    if (cluster.version != 0U) {
        Number(reply, "version", cluster.version);
        return;
    }
    Protocol::AppendBulk(reply, "version");
    Protocol::AppendNull(reply);
}

void Endpoints(std::string& reply, const std::vector<std::string>& endpoints) {
    Protocol::AppendBulk(reply, "endpoints");
    Protocol::AppendArrayHeader(reply, endpoints.size());
    for (const auto& endpoint : endpoints) Protocol::AppendBulk(reply, endpoint);
}

void Group(std::string& reply, const StoreId& id, const GroupRecord& group) {
    Protocol::AppendMapHeader(reply, 3U);
    Text(reply, "id", StoreIdHex(id));
    Text(reply, "name", group.name);
    Endpoints(reply, group.endpoints);
}

}  // namespace

void AppendRangeMap(std::string& reply, const RangeRecords& records, const std::string& map) {
    const auto& cluster = records.cluster.value();
    const auto& tree = records.maps.at(map).map;
    std::vector<std::string_view> tables;
    for (const auto& [name, table] : records.tables)
        if (table.map == map) tables.push_back(name);
    std::set<StoreId> owners;
    for (const auto& node : tree.nodes())
        if (node.axis == RangeMapNode::kLeaf) owners.insert(node.group);

    Protocol::AppendMapHeader(reply, 7U);
    Text(reply, "cluster", StoreIdHex(cluster.id));
    Version(reply, cluster);
    Text(reply, "map", map);
    Number(reply, "dimensions", tree.dims());
    Protocol::AppendBulk(reply, "tables");
    Protocol::AppendArrayHeader(reply, tables.size());
    for (const auto name : tables) Protocol::AppendBulk(reply, name);
    Protocol::AppendBulk(reply, "groups");
    Protocol::AppendArrayHeader(reply, owners.size());
    for (const auto& id : owners) Group(reply, id, records.groups.at(id));
    Protocol::AppendBulk(reply, "nodes");
    Protocol::AppendArrayHeader(reply, tree.nodes().size());
    for (const auto& node : tree.nodes()) {
        const bool leaf = node.axis == RangeMapNode::kLeaf;
        Protocol::AppendArrayHeader(reply, leaf ? 3U : 2U);
        Protocol::AppendInteger(reply, std::uint64_t{node.axis});
        if (leaf) {
            Protocol::AppendInteger(reply, node.range);
            Protocol::AppendBulk(reply, StoreIdHex(node.group));
        } else {
            Protocol::AppendInteger(reply, node.at);
        }
    }
}

void AppendCluster(std::string& reply, const RangeRecords& records, const StoreId& group) {
    if (!records.cluster) {
        Protocol::AppendMapHeader(reply, 1U);
        Text(reply, "state", "none");
        return;
    }
    const auto& cluster = *records.cluster;
    Protocol::AppendMapHeader(reply, 8U);
    Text(reply, "state", cluster.group == group ? "member" : "detached");
    Text(reply, "cluster", StoreIdHex(cluster.id));
    Version(reply, cluster);
    Text(reply, "map_group", StoreIdHex(cluster.map_group));
    Text(reply, "group", StoreIdHex(cluster.group));
    Protocol::AppendBulk(reply, "groups");
    Protocol::AppendArrayHeader(reply, records.groups.size());
    for (const auto& [id, record] : records.groups) Group(reply, id, record);
    Protocol::AppendBulk(reply, "maps");
    Protocol::AppendArrayHeader(reply, records.maps.size());
    for (const auto& [name, record] : records.maps) {
        Protocol::AppendMapHeader(reply, 3U);
        Text(reply, "map", name);
        Number(reply, "dimensions", record.map.dims());
        Number(reply, "ranges", record.map.size());
    }
    Protocol::AppendBulk(reply, "tables");
    Protocol::AppendArrayHeader(reply, records.tables.size());
    for (const auto& [name, table] : records.tables) {
        Protocol::AppendMapHeader(reply, 5U);
        Text(reply, "table", name);
        Text(reply, "map", table.map);
        Text(reply, "id", StoreIdHex(table.id));
        Number(reply, "definition", table.version);
        Text(reply, "definition_key", StoreIdHex(DefinitionKey(table)));
    }
}

void AppendClusterHello(std::string& reply, const RangeRecords& records) {
    const auto& cluster = records.cluster.value();
    Protocol::AppendMapHeader(reply, 5U);
    Text(reply, "id", StoreIdHex(cluster.id));
    Text(reply, "group", StoreIdHex(cluster.group));
    Version(reply, cluster);
    Text(reply, "map_group", StoreIdHex(cluster.map_group));
    const auto maps = records.groups.find(cluster.map_group);
    Endpoints(reply, maps == records.groups.end() ? std::vector<std::string>{} : maps->second.endpoints);
}

}  // namespace chunkdb
