# Export metrics to Prometheus

The server serves no HTTP.
`chunkdb_exporter` logs in to a server, reads [SHOW METRICS](reference/server/metrics.md) on each scrape and serves the text at `GET /metrics` for Prometheus.
It ships beside `chunkdb_server` in the release archives and the Docker image.

## Set up

Create a user with MONITOR to read server metrics and status:

```sh
chunk-cli --uri "$CHUNKDB_URI" --new-password-file monitor.password "CREATE USER monitor PASSWORD"
chmod 600 monitor.password
chunk-cli --uri "$CHUNKDB_URI" "GRANT MONITOR ON * TO monitor"
```

Start the exporter with that user's password in a file:

```sh
chunkdb_exporter --uri chunks://monitor@db.example.com:4242/ --password-file monitor.password
```

In another terminal, check the scrape:

```sh
curl -s http://127.0.0.1:14242/metrics | tail -n 1
```

```output
chunkdb_up 1
```

Point Prometheus at it. [Monitor a server or a replication group](MONITORING.md) has dashboards, alerts and health checks.

```yaml
scrape_configs:
  - job_name: chunkdb
    static_configs:
      - targets: ["127.0.0.1:14242"]
```

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--uri` | required | `chunk://user@host:port/`, or `chunks://` for TLS. A password in the URI is refused. Omit the user and password file when the server uses `--auth none`. |
| `--password-file` | required with a user | The first line is the user's password. On Linux and macOS this must be a regular file with no group or other permissions, such as mode 0600. If root owns the file, its group may also read it, as with mode 0440. The exporter reads it again at each login. |
| `--check` | off | `read` or `write`: log in once, print whether the server serves reads or takes writes, and exit with status 0 or 1. The user needs no right. Not together with `--listen` or `--allow-remote`. See [Check what a server can do](MONITORING.md#check-what-a-server-can-do). |
| `--listen` | `127.0.0.1:14242` | `host:port` of the HTTP listener, with an IPv6 host in brackets such as `[::1]:14242`; port 0 picks a free port, which the `port` field of the INFO line `serving metrics` names. |
| `--allow-remote` | off | Allow `--listen` on an address that is not loopback. |
| `--tls-ca-file` | system certificates | Certificates that verify a `chunks://` server; the certificate must name the URI's host. |
| `--no-channel-binding` | off | Do not bind the login to its TLS connection; needed only when something between the exporter and the server ends TLS. |
| `--timeout-ms` | `5000` | 1–600000 ms for one scrape: connecting, logging in and reading SHOW METRICS. |
| `--log-level` | `info` | `info`, `warn` or `error`. |
| `--help`, `-h` | | Print the options and exit. |

SIGTERM or SIGINT stops the exporter on Linux and macOS. On Windows, use a console control event such as Ctrl+C.

## Scrapes

The exporter keeps one connection between scrapes.
When a kept connection fails, as after the server's `--idle-connection-timeout-ms` or a restart, the same scrape opens a new one.
After a failed connect or login the exporter does not try again for 1 second, doubled after each failure up to 30 seconds, and answers scrapes meanwhile with `chunkdb_up 0`.
Each response appends `chunkdb_up`: 1 with the server's metrics, or 0 alone with status `503` when the server cannot be reached, refuses the login or refuses SHOW METRICS.
The exporter logs the reason when scrapes start failing and when they work again.
Scrapes that arrive while one runs share its result.
SHOW METRICS can still report `chunkdb_table_fenced` and applicable expiry samples for a table whose serving statistics cannot be read. See [SHOW METRICS](reference/server/metrics.md).
Resolving the URI's host does not observe `--timeout-ms`. When the listener times out while DNS is still running, it replies `503` with `chunkdb_up 0`. Stopping the exporter waits for the lookup.

`HEAD /metrics` returns the headers of `GET /metrics`.
Other paths get `404`, other methods `405` with `Allow: GET, HEAD`, and a malformed request `400`.
The listener replies `431` if it reads 8192 bytes without completing the headers. It uses a best-effort timeout of `--timeout-ms` plus 1000 ms for reading headers and for waiting for a scrape result. It replies `408` when its timeout check finds headers still pending and `503` when it finds a scrape still pending. A ready read or completed scrape can be handled first.
The listener holds at most 16 connections and closes an old one to accept another; a slow client delays no other one.

## Metrics

Metric names, types and label names are fixed for 2.x: a 2.x release may add a metric or a label value, and renames, removes or retypes none.
[SHOW METRICS](reference/server/metrics.md) says what the table metrics count.

- By `class` (`auth`, `point_read`, `point_write`, `chunk_read`, `chunk_write`, `scan`, `range`, `conditional`, `barrier`, `admin`, `other`): the counter `chunkdb_commands_total`, also by `outcome` (`ok`, `error`), and the histogram `chunkdb_command_duration_seconds`.
- The counter `chunkdb_errors_total` by `code`: `invalid_argument`, `out_of_range`, `auth_required`, `auth_failed`, `unknown_command`, `version_mismatch`, `internal`, `other`.
- Server counters: `chunkdb_auth_failures_total`, `chunkdb_connections_rejected_total`, `chunkdb_malformed_requests_total`, `chunkdb_large_chunk_refusals_total`. `chunkdb_connections_rejected_total` counts invalid PROXY header rejections and per-address handshake limit rejections.
- Server gauges: `chunkdb_active_connections`, `chunkdb_pending_connections`, `chunkdb_loaded_chunks`, `chunkdb_large_chunk_containers`, `chunkdb_large_chunk_container_limit`.
- Table gauges by `table`: `chunkdb_open_wal_streams`, `chunkdb_background_queue_depth`, `chunkdb_txn_history_bytes`, `chunkdb_table_fenced`, `chunkdb_slot_frontier_frozen`.
- Table stats gauges by `table` are `chunkdb_table_present_blocks`, `chunkdb_table_image_bytes`, `chunkdb_table_wal_bytes`, `chunkdb_table_archive_bytes`, `chunkdb_table_index_bytes`, `chunkdb_table_wal_archive_bytes`, `chunkdb_table_cache_bytes`, `chunkdb_table_feed_bytes`, and `chunkdb_table_open_transactions`. `chunkdb_txn_history_bytes` reports the table's history charge. File gauges use the latest complete background sample. The continuous WAL archive gauge uses the archiver's observations. For a [sharded table](reference/tables/range-statements.md) each sample is the sum over the ranges that the member has, and it is missing while one of them cannot be read. A read-only server's present-block gauge uses the latest generation-validated coordinate count.
- Table counters by `table`: `chunkdb_checkpoints_total`, `chunkdb_background_checkpoints_total`, `chunkdb_background_checkpoint_failures_total`, `chunkdb_background_queue_full_inline_total`, `chunkdb_compressed_checkpoint_images_total`, `chunkdb_wal_batch_flushes_total`, `chunkdb_wal_barriers_total`, `chunkdb_wal_barrier_full_syncs_total`, `chunkdb_evictions_total`, `chunkdb_eviction_recency_skips_total`, `chunkdb_eviction_snapshot_builds_total`, `chunkdb_eviction_probes_total`, `chunkdb_eviction_no_progress_cycles_total`, `chunkdb_eviction_forced_wal_flushes_with_data_total`, `chunkdb_eviction_forced_wal_flushes_empty_batch_total`, `chunkdb_empty_chunk_gcs_total`, `chunkdb_unique_loaded_chunks_total`, `chunkdb_txn_history_copies_total`, `chunkdb_txn_history_copied_bytes_total`.
- By `table`, for each primary table with an `expire_column`: the gauge `chunkdb_expiry_lag_seconds` and the counters `chunkdb_expired_blocks_total` and `chunkdb_expiry_failed_passes_total`.
- On a member of a replication group: the gauges `chunkdb_group_info` by `group_id`, `member_id` and `identity`, `chunkdb_group_role` by `role` (`follower`, `candidate`, `leader`, `learner`, `joining`, `removed`, `fenced`), `chunkdb_group_members` by `kind` (`voter`, `incoming_voter`, `learner`), `chunkdb_group_term`, `chunkdb_group_writes_fenced`, `chunkdb_group_commit_index`, `chunkdb_group_applied_index`, `chunkdb_group_last_index`, `chunkdb_group_durable_index`, `chunkdb_group_applied_durable_index`, `chunkdb_group_undecided_writes` and `chunkdb_group_snapshot_needed`, while it copies the leader's directory `chunkdb_group_copy_bytes`, `chunkdb_group_copy_total_bytes`, `chunkdb_group_copy_files`, `chunkdb_group_copy_total_files`, `chunkdb_group_copy_failed_tries` and `chunkdb_group_copy_idle_seconds`, and the counters `chunkdb_group_leader_changes_total` and `chunkdb_group_snapshot_transfers_total` by `outcome` (`installed`, `failed`).
- On the leader of a replication group: the gauge `chunkdb_group_failures_tolerated`, and by `member_id` and `identity` of each other member the gauges `chunkdb_group_member_connected`, `chunkdb_group_member_matched_index`, `chunkdb_group_member_applied_index`, `chunkdb_group_member_lag_entries` and `chunkdb_group_member_needs_snapshot`, and for a member that copies its directory `chunkdb_group_member_copy_bytes`, `chunkdb_group_member_copy_total_bytes`, `chunkdb_group_member_copy_files`, `chunkdb_group_member_copy_total_files`, `chunkdb_group_member_copy_failed_tries` and `chunkdb_group_member_copy_idle_seconds`. [Replication group](reference/server/metrics.md#replication-group) says what the group metrics count.
- From the exporter: the gauge `chunkdb_up`.

## Security

The HTTP endpoint has no authentication and no TLS: anyone who reaches it reads the metrics, table names included.
It listens on loopback by default; with `--allow-remote`, bind it to a private address or put a TLS proxy in front of it.
On Linux and macOS the exporter refuses a password file that its group or others can access. The one exception is a file of root that its group can read but not write.

## Docker

The container runs as user 999 and group 999. This user must own the password file with mode 0600: `sudo chown 999:999 monitor.password`.

```sh
docker run -d --name chunkdb-exporter --network host \
  --mount type=bind,src="$(pwd)/monitor.password",dst=/run/monitor.password,readonly \
  --entrypoint chunkdb_exporter ghcr.io/chunkdb/chunkdb:2 \
  --uri chunk://monitor@127.0.0.1:4242/ --password-file /run/monitor.password
```

A file of root with mode 0440 works too if the container runs with its group.
In Kubernetes, mount the secret with `defaultMode: 0440` and set the pod's `fsGroup`; the default mode 0644 is refused.
