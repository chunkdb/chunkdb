# Clusters and range maps

A cluster divides the chunks of its [sharded tables](../tables/range-statements.md) between [replication groups](replication-group.md). One group, the map group, keeps the range maps in its log. A map divides chunk space into boxes and gives each box, a range, to one group. Clients read the map from any member of the map group and send each statement to the group of its range.

In this version a cluster has one group. A second group cannot join yet, and no statement divides or moves a range.

## Create a cluster

Run these statements on the leader of a replication group. They need ADMIN on `*`.

```text
ENABLE FEATURE 'range_parts'
CREATE CLUSTER [IF NOT EXISTS] GROUP 'name'
CREATE RANGE MAP [IF NOT EXISTS] map DIMENSIONS 2 | 3
CREATE TABLE table (...) IN MAP map
```

- ENABLE FEATURE cannot be undone. An older server version then refuses the directory.
- CREATE CLUSTER makes this group the map group of a new cluster with a random ID. `name` is the name of this group in the cluster and has the syntax of a [table name](../tables/table-names.md). A group is in one cluster. Its tables that are not sharded stay as they are.
- CREATE RANGE MAP makes a map with one range over all coordinates, which this group has. A cluster has at most 64 maps. A map stays for good.
- `DIMENSIONS` says which axes a map can divide: x and y, or x, y and z. A table with three axes can use a map with two, and then a range has all of the third axis. A table with two axes cannot use a map with three.
- Several tables can use one map. The same chunks of all of them are then in one range, so a transaction can change them together. Give tables their own maps if they grow differently.

IF NOT EXISTS answers `OK` for a cluster in which this group has the same name, and for a map with the same number of dimensions.

## Look at a cluster

```text
SHOW CLUSTER
SHOW RANGE MAP map
SHOW RANGE MAP FOR table
```

SHOW CLUSTER lists the groups, the maps and the sharded tables that this group knows, with the key of each table's [definition](../tables/range-statements.md#several-groups). It needs MONITOR, or ADMIN on `*`. SHOW RANGE MAP returns one map for clients, by its name or by one of its tables. It needs READ on a table of the map, MONITOR, or ADMIN on `*`. With READ alone the reply names only the tables that you may read. Every member answers both from what it has applied. [Cluster protocol](../../protocol/cluster.md) lists the fields.

A group that was restored from a backup is a copy: SHOW CLUSTER shows `detached`. It owns no range, refuses statements on sharded tables and does not answer SHOW RANGE MAP, because the original can still run.

## Connections between groups

The groups of a cluster know each other by a secret, which every member of every group reads from `--cluster-secret-file`. It is another one than the [peer secret](replication-group.md#change-the-peer-secret) of a group. Whoever has it can ask a server which group it belongs to and which member leads. It gives no access to data. A server checks the certificates of other groups with `--cluster-ca-file` and connects to their `chunks://` endpoints.

To change the secret, use the three steps for the peer secret, each on all members of all groups.

If the members of a group change, its leader brings the endpoints in the records of the cluster up to date by itself. This raises the version of the maps.

## Refusals

| Error | When | What to do |
| --- | --- | --- |
| INVALID_ARGUMENT `reason=feature_disabled` | The feature `range_parts` is not enabled. | Run ENABLE FEATURE 'range_parts'. |
| INVALID_ARGUMENT `reason=cluster_exists` | CREATE CLUSTER runs in a group that is in a cluster, or in a restored copy of one. | Use this cluster, or a new group. |
| INVALID_ARGUMENT `reason=no_cluster` | The group is in no cluster. | Run CREATE CLUSTER. |
| INVALID_ARGUMENT `reason=not_map_group` | Another group has the maps. `map_group` is its ID, and `endpoints` are its members, separated by commas. | Send the statement there. |
| INVALID_ARGUMENT `reason=map_exists` | The map exists already. | Use it, or another name. |
| INVALID_ARGUMENT `reason=unknown_map` | The cluster has no such map, or you have no right on a table of it. | Check the name and your rights. |
| INVALID_ARGUMENT `reason=not_sharded` | SHOW RANGE MAP FOR names a table without a map. | Send statements on it as usual. |
| INVALID_ARGUMENT `reason=range_not_here` | The group is a restored copy. | Ask the cluster itself. |
| INVALID_ARGUMENT `reason=range_limit` | The cluster has 64 maps already, or the group has 8,192 records of ranges. | Put tables into maps that exist. |

[Server reference index](../SERVER.md)
