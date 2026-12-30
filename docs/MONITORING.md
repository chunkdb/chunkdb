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

There are three questions, and each has its own check.

| Check | Passes when | Use it to |
|---|---|---|
| `live` | The process answers a greeting. No login. | Restart a process that hangs. |
| `read` | The server serves reads. | Send readers to it. |
| `write` | The server takes writes: a standalone server, or the leader of a group with a quorum. | Send writers to it. |

| Server | `live` | `read` | `write` |
|---|---|---|---|
| Standalone | yes | yes | yes |
| Started with `--read-only` | yes | yes | no |
| Leader with a quorum, with synchronous writes | yes | yes | yes |
| Leader without a quorum, or one that still applies older entries | yes | yes | no |
| Follower, candidate or learner | yes | yes | no |
| Leader while fewer than a majority of the voters run with synchronous writes | yes | yes | no |
| Member that failed, was removed, or runs without elections | yes | no | no |
| Member while it switches to a copy of the leader's directory | yes | no | no |
| Member whose switch failed, so that it needs a restart | no | no | no |

A member that loses its leadership stays live and ready for reads, so nothing restarts it. A state that the check does not know is not ready. A follower can be behind and still pass `read`. Watch its lag with the metrics, because the check does not measure it. `read` stays green on every member while a group has no leader, so readers go on.

`live` belongs to the image alone. `read` and `write` are a mode of `chunkdb_exporter`, which logs in once, prints the answer and ends with status 0 for ready and 1 for not ready:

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

Use `live` for the startup and liveness probes, and `read` for the readiness probe. This part of a pod template has only what the probes need:

```yaml
spec:
  securityContext:
    fsGroup: 4242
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
        exec: { command: [chunkdb-healthcheck, live] }
        periodSeconds: 5
        timeoutSeconds: 3
        failureThreshold: 60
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

The files of a secret belong to root. With `fsGroup` the server's user can read them through the group, and `defaultMode: 0440` keeps others out. The check refuses the default mode 0644.

Never use `read` or `write` as a liveness probe. A restart does not make a leader, and it can cost the group its quorum. Do not use `write` as the readiness probe of a group either, because a rolling update then waits for followers that never become ready. Run `chunkdb-healthcheck write` from whatever routes the writers, or let the client find the leader. Set `publishNotReadyAddresses: true` on the headless service, because the members must reach each other before they are ready.
