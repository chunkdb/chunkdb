# Cluster protocol

This page describes what a [cluster](../reference/server/cluster.md) tells clients. IDs are 32 lowercase hexadecimal digits. Skip fields that you do not know.

## HELLO

The feature `range_maps` says that the server knows the statements below. The HELLO map of a member whose group is in a cluster also has `cluster`:

| Field | Contents |
|---|---|
| `id` | ID of the cluster |
| `group` | ID of the group of this member |
| `version` | Version of the maps on this member, or null if another group has them |
| `map_group` | ID of the group that has the maps |
| `endpoints` | Array of the `chunks://` URIs of the map group's members |

A server that is in no cluster, and a restored copy of a group, send no `cluster`.

## SHOW RANGE MAP

```sql
SHOW RANGE MAP map
SHOW RANGE MAP FOR table
```

The reply is one map.

| Field | Contents |
|---|---|
| `cluster` | ID of the cluster |
| `version` | Unsigned, at least 1 |
| `map` | Name of the map |
| `dimensions` | 2 or 3 |
| `tables` | Array of the names of the tables that use the map and that the user may read. MONITOR, or ADMIN on `*`, shows all |
| `groups` | Array of the groups that have a range of the map, each with `id`, `name` and `endpoints` |
| `nodes` | Array of the nodes of the tree in preorder |

A node is an array. `[axis, at]` divides its box: axis 0 is x, 1 is y and 2 is z. The next node has the chunk coordinates below `at`, and the node after that subtree has the rest. `[3, range, group]` is a range with its ID and the ID of its group. A map has at most 4,096 ranges.

`version` belongs to the whole cluster. It rises by one with every change of a group, an endpoint, a map or a definition of a sharded table, and with each split or move once it is published. A member can be behind the leader. Keep the highest version of each map, and never replace a map by the same one with a lower or equal version of this cluster.

An old map does no harm: a group refuses each statement for a range that it does not serve, and [`range_moved`](../reference/tables/range-statements.md#refusals) names the ranges that took its place.

## SHOW CLUSTER

| Field | Contents |
|---|---|
| `state` | `member`, `detached` for a restored copy of a group, or `none`. With `none` there are no other fields |
| `cluster`, `map_group`, `version` | As in HELLO |
| `group` | ID of the group that these records belong to. For a copy this is the group that it was copied from |
| `groups` | Array of the groups that this group knows, each with `id`, `name` and `endpoints` |
| `maps` | Array of maps with `map`, `dimensions` and `ranges`, the number of ranges. Empty if another group has the maps |
| `tables` | Array of the sharded tables with `table`, `map`, `id`, `definition` and `definition_key`, as in [DESCRIBE](../reference/tables/range-statements.md#name-the-range) |

Two groups have the same definitions exactly if `tables` is equal on both.

## Between groups

A member of another group logs in over TLS with SCRAM channel binding, the name `chunkdb.cluster` and the first line of its [cluster secret](../reference/server/cluster.md#connections-between-groups) as the password. A login without the binding receives `AUTH_REQUIRED reason=channel_binding`, and a wrong secret `AUTH_FAILED`. A server without `--cluster-secret-file` answers `INVALID_ARGUMENT reason=no_cluster_secret`, and one that cannot read the file `INTERNAL reason=cluster_secret`. The session has no rights and no limits, and it runs only the statement below and `PING`. Other CQL receives `INVALID_ARGUMENT reason=peer_connection`.

```sql
CLUSTER PROBE
```

| Field | Contents |
|---|---|
| `group_id` | ID of the replication group of this server |
| `cluster` | ID of the cluster in its records, or empty |
| `leader_id`, `leader_endpoint` | The leader that this server knows, both empty while unknown |
| `leads` | Whether this server leads the group and takes writes |
| `entry_version`, `known_features` | As in the [peer greeting](replication-group.md#peer-sessions) |

A server that looks for the leader of a group asks the endpoints that it knows, and then the `leader_endpoint` of the answers. It uses only a server with the expected `group_id` that says `leads`. The session of a user receives `AUTH_FAILED reason=cluster_required`, and a server that has no group yet or no first copy `INVALID_ARGUMENT reason=replication_fenced`.
