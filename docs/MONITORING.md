# Monitor a server or a replication group

You collect metrics with Prometheus, show them in Grafana, and let Docker or Kubernetes ask each server what it can do now.

## Collect the metrics

Run one [chunkdb_exporter](EXPORTER.md) for each server, also for each member of a replication group. Name the scrape job `chunkdb`, which the dashboards and the alerts expect:

```yaml
scrape_configs:
  - job_name: chunkdb
    scrape_interval: 5s
    static_configs:
      - targets: ["a.example:14242", "b.example:14242", "c.example:14242"]
```

[Export metrics](EXPORTER.md#metrics) lists every metric. A scrape of a group member reads its state from memory, so one scrape a second is fine.

Read the state of a group from the leader. Only the leader knows the lag of the other members and how many voters may fail.

## Use the dashboards and alerts

| File | Use |
|---|---|
| [chunkdb-server.json](../monitoring/grafana/chunkdb-server.json) | Grafana dashboard for any server: statements, storage, memory, feed and expiry. |
| [chunkdb-group.json](../monitoring/grafana/chunkdb-group.json) | Grafana dashboard for a replication group: leadership, log, lag and copies of the directory. |
| [chunkdb-server.yml](../monitoring/prometheus/chunkdb-server.yml) | Prometheus alerts for any server. |
| [chunkdb-group.yml](../monitoring/prometheus/chunkdb-group.yml) | Prometheus alerts for a replication group. Use them beside those for a server. |

Import a dashboard in Grafana under Dashboards, New, Import, and choose your Prometheus data source on the page. Name the alert files in the Prometheus configuration:

```yaml
rule_files:
  - chunkdb-server.yml
  - chunkdb-group.yml
```

The limits are examples. Set them to what your application needs.

| Alert | What to do |
|---|---|
| `ChunkdbDown` | Start the server or the exporter, or repair its login. The log of the exporter has the reason. With a majority of the voters down, the group takes no writes. |
| `ChunkdbTableFenced`, `ChunkdbSlotFrontierFrozen` | [Recover the table](OPERATIONS.md#recover-a-fenced-table). |
| `ChunkdbInternalErrors` | Read the log of the server. |
| `ChunkdbCheckpointsFail` | Check the free disk space and the log. |
| `ChunkdbExpiryFails` | Read the log of the server. |
| `ChunkdbSlowPointCommands` | Check the disk, the cache size and the free workers. |
| `ChunkdbLoginsFail` | Find the client with an old password. The audit log names the users. |
| `ChunkdbGroupTakesNoWrites` | Check the network between the voters, their certificates and the peer secret. It fires only while the metrics of all voters arrive, because a missing member could be the leader. |
| `ChunkdbGroupNoKnownLeader` | No scraped member takes writes, and a member without metrics could be the leader. Start the servers and exporters that `ChunkdbDown` names, then check the network between the voters. |
| `ChunkdbGroupMemberFenced` | Read the log of the member and restart it. |
| `ChunkdbGroupWritesStuck` | Check the connections and the disks of the other voters. |
| `ChunkdbGroupToleratesNoFailure` | Bring the missing voter back before you restart another one. |
| `ChunkdbGroupMemberDisconnected` | Check the member, its certificate, the peer secret and the network. |
| `ChunkdbGroupMemberBehind` | Check the disk of the member. Its reads are old. A long change of a table, such as an index, has the same effect until it ends. |
| `ChunkdbGroupCopiesFail` | Make room for a second copy of the tables on the member and on the leader. |
| `ChunkdbGroupLeaderChanges` | Look for an overloaded member or a slow network. |

## Check what a server can do

There are four questions, and each has its own check.

| Check | Passes when | Use it to |
|---|---|---|
| `live` | The process answers a greeting. No login. | Restart a process that hangs. |
| `started` | The server has served since its start, and a member of a group has caught up with its leader once. No login. | Hold the other checks and the next restart back. |
| `read` | The server serves reads. | Send readers to it. |
| `write` | The server takes writes: a standalone server, or the leader of a group with a quorum. | Send writers to it. |

| Server | `live` | `read` | `write` |
|---|---|---|---|
| Standalone | yes | yes | yes |
| Started with `--read-only` | yes | yes | no |
| Leader with a quorum | yes | yes | yes |
| Leader without a quorum, or one that still applies older entries | yes | yes | no |
| Follower, candidate or learner | yes | yes | no |
| Member that failed or was removed | yes | no | no |
| Member while it switches to a copy of the leader's directory | yes | no | no |
| Member whose switch failed, so that it needs a restart | no | no | no |

A member that loses its leadership stays live and ready for reads, so nothing restarts it. A state that the check does not know is not ready. A follower can be behind and still pass `read`. Watch its lag with the metrics, because the check does not measure it. `read` stays green on every member while a group has no leader, so readers go on.

`live` and `started` belong to the image alone. `read` and `write` are a mode of `chunkdb_exporter`, which logs in once, prints the answer and ends with status 0 for ready and 1 for not ready:

```sh
chunkdb_exporter --check read --uri chunks://probe@a.example:4242/ --password-file probe.password
```

```output
ready for reads: group member, state bootstrapped, role follower
```

Create a user for it. It needs no right. In a group, create it on the leader, and every member has it.

```sh
chunk-cli --uri "$CHUNKDB_URI" --new-password-file probe.password "CREATE USER probe PASSWORD"
```

The rules for the [password file](EXPORTER.md#flags) and the TLS flags are those of the exporter. No password is on a command line.

### When a server has started

A server can need minutes or hours until it is of use: it repairs its tables after a crash, waits for its group, turns its directory into a group or copies the tables of the leader. Its port is closed for a part of that time, and a waiting server passes `live` long before it serves. `chunkdb-healthcheck started` waits for the end of all this. While it does not pass, it prints the phase and ends with status 1:

```output
the server has not started: phase copying
```

| Phase | The server | `started` |
|---|---|---|
| `starting` | Checks and opens its directory and finishes what a crash left. The file has no phase of this start yet. | no |
| `waiting` | Looks for its group. | no |
| `converting` | Has checked all tables and turns its directory into a group. The port is closed. | no |
| `joining` | Has asked a group for a place, or has the place and looks for the leader. | no |
| `copying` | Copies the directory of the leader. | no |
| `serving` | Serves. A standalone server has started now. A member has not caught up yet. | standalone: yes, member: no |
| `caught_up` | Has everything that a leader had committed. | yes |

- A server in the phase `copying` can need hours. `copy` in `SHOW REPLICATION GROUP` on it and on the leader says [how far it is and when it last moved](protocol/replication-group.md#progress-of-a-copy), and the leader has the same in `chunkdb_group_member_copy_bytes`, `chunkdb_group_member_copy_total_bytes` and `chunkdb_group_member_copy_idle_seconds`. A kill loses no bytes that have arrived.
- `started` stays passed until the process ends, also if the member falls behind or loses its leader later. `read` and the metrics tell that.
- A restarted member needs a leader for it. While a majority of the voters is gone, a survivor stays in `serving`. It still serves reads.
- The check only reads the file `.chunkdb.lock/server.phase` in the data directory. The file counts only for the process that wrote it, so one from before a crash or from a copied volume does not pass.
- A server with `--read-only` writes no file. For it `started` asks the same as `live`, because it opens its port when it serves.

### Docker

The image runs `chunkdb-healthcheck live` as its health check. Give another check with its variables. It runs as the image's user, so give that user the password file with mode 0600:

```sh
sudo chown "$(docker run --rm --entrypoint id ghcr.io/chunkdb/chunkdb:2 -u)" probe.password
sudo chmod 600 probe.password
docker run -d --name chunkdb -p 127.0.0.1:4242:4242 -v chunkdb-data:/var/lib/chunkdb \
  --mount type=bind,src="$(pwd)/probe.password",dst=/run/probe.password,readonly \
  -e CHUNKDB_HEALTH_USER=probe -e CHUNKDB_HEALTH_PASSWORD_FILE=/run/probe.password \
  --health-cmd 'chunkdb-healthcheck read' ghcr.io/chunkdb/chunkdb:2
```

| Variable | Meaning |
|---|---|
| `CHUNKDB_HEALTH_USER` | The user. Leave it out with `--auth none`. |
| `CHUNKDB_HEALTH_PASSWORD_FILE` | The file with the password of the user. |
| `CHUNKDB_HEALTH_CA_FILE` | Certificates that verify a `chunks://` server. Without it the system's are used. |
| `CHUNKDB_HEALTH_URI` | The whole address with the user, in place of `CHUNKDB_HEALTH_USER` and the address from the server's arguments. |

Set `CHUNKDB_HEALTH_URI` for a `chunks://` server, because the certificate has to name the host in the address. Set it to the address of the proxy for a server with `--proxy-protocol v2`. The check has 2 seconds, so give Docker or Kubernetes a limit of at least 3 seconds.

### Kubernetes

Use `started` for the startup probe, `live` for the liveness probe and `read` for the readiness probe. This part of a pod template has only what the probes need:

```yaml
spec:
  securityContext:
    runAsNonRoot: true
    fsGroup: 999
  containers:
    - name: chunkdb
      image: ghcr.io/chunkdb/chunkdb:2
      env:
        - name: POD_NAME
          valueFrom: { fieldRef: { fieldPath: metadata.name } }
        - name: CHUNKDB_HEALTH_URI
          value: chunks://probe@$(POD_NAME).chunkdb:4242/
        - name: CHUNKDB_HEALTH_PASSWORD_FILE
          value: /run/probe/password
        - name: CHUNKDB_HEALTH_CA_FILE
          value: /run/tls/ca.crt
      volumeMounts:
        - { name: probe, mountPath: /run/probe, readOnly: true }
        - { name: tls, mountPath: /run/tls, readOnly: true }
      startupProbe:
        exec: { command: [chunkdb-healthcheck, started] }
        periodSeconds: 10
        timeoutSeconds: 5
        failureThreshold: 8640
      livenessProbe:
        exec: { command: [chunkdb-healthcheck, live] }
        periodSeconds: 10
        timeoutSeconds: 3
        failureThreshold: 6
      readinessProbe:
        exec: { command: [chunkdb-healthcheck, read] }
        periodSeconds: 5
        timeoutSeconds: 3
  volumes:
    - name: probe
      secret: { secretName: chunkdb-probe, defaultMode: 0440 }
    - name: tls
      secret: { secretName: chunkdb-tls, defaultMode: 0440 }
```

Kubernetes runs no other probe before the startup probe has passed. The limit here is 24 hours, because a conversion or a copy that is killed can begin again from the start. A rolling update waits too, so it does not restart the next member before this one has caught up. In a StatefulSet with several members set `podManagementPolicy: Parallel`. A member cannot catch up alone, so after a stop of the whole group the first one would hold back the others for good.

The files of a secret belong to root. With `fsGroup` the server's user can read them through the group, and `defaultMode: 0440` keeps others out. The check refuses the default mode 0644.

The server takes a renewed certificate from the mounted secret [by itself](server/tls-and-proxy.md#renew-the-certificate). Mount the whole secret as above, because Kubernetes never updates a `subPath` mount.

Never use `read` or `write` as a liveness probe. A restart does not make a leader, and it can cost the group its quorum. Do not use `write` as the readiness probe of a group either, because a rolling update then waits for followers that never become ready. Run `chunkdb-healthcheck write` from whatever routes the writers, or let the client find the leader. Set `publishNotReadyAddresses: true` on the headless service, because the members must reach each other before they are ready.
