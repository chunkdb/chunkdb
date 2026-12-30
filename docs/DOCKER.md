# Run chunkdb with Docker

You run a server with persistent data and backups in one named volume.
For the complete write/read/watch tutorial, follow [Quick start](QUICK_START.md).

## Start

```sh
docker run -d --name chunkdb -p 127.0.0.1:4242:4242 \
  -v chunkdb-data:/var/lib/chunkdb ghcr.io/chunkdb/chunkdb:2
docker logs chunkdb
```

On its first start, the image prints these lines among its logs:

```output
First administrator: admin
Generated password: <generated-password>
```

Install chunk-cli as shown in [Quick start](QUICK_START.md#2-connect-the-shell), then connect to this container:

```sh
export CHUNKDB_PASSWORD=$(docker logs chunkdb 2>/dev/null | sed -n 's/^Generated password: //p')
export CHUNKDB_URI='chunk://admin@127.0.0.1:4242/'
chunk-cli --uri "$CHUNKDB_URI" shell
```

A fresh server has no tables; create them with CREATE TABLE.
Later starts load saved users and generate no new password.
The generated password stays in `docker logs` for as long as the container exists.
Change it after your first login:

```sh
chunk-cli --uri "$CHUNKDB_URI" "ALTER USER admin PASSWORD"
```

`ALTER USER ... PASSWORD` is a chunk-cli form, not a server statement.
The CLI prompts for the new password twice, computes its verifier locally, and sends `ALTER USER admin VERIFIER $1`.

See [Users and rights](USERS.md).

## Choose the first password

Set a password when creating a fresh data directory:

```sh
export CHUNKDB_ADMIN_PASSWORD='choose-a-long-private-password'
docker run -d --name chunkdb -p 127.0.0.1:4242:4242 \
  -e CHUNKDB_ADMIN_PASSWORD -v chunkdb-data:/var/lib/chunkdb ghcr.io/chunkdb/chunkdb:2
```

Or mount a password file readable by the container's user:

```sh
docker run -d --name chunkdb -p 127.0.0.1:4242:4242 \
  -v chunkdb-data:/var/lib/chunkdb \
  --mount type=bind,src="$(pwd)/admin.password",dst=/run/admin.password,readonly \
  -e CHUNKDB_ADMIN_PASSWORD_FILE=/run/admin.password ghcr.io/chunkdb/chunkdb:2
```

CHUNKDB_ADMIN_USER selects the administrator's name, default admin.
A password file takes precedence over the environment password.
These settings apply only before users exist.

## Set server arguments

Arguments after the image name replace the image's whole command, so repeat the address and the directories:

```sh
docker run -d --name chunkdb -p 127.0.0.1:4242:4242 \
  -v chunkdb-data:/var/lib/chunkdb ghcr.io/chunkdb/chunkdb:2 \
  --listen-uri chunk://0.0.0.0:4242/ --data-dir /var/lib/chunkdb/data --backup-dir /var/lib/chunkdb/backups --workers 8
```

To change only the default [durability mode](SERVER_FLAGS.md#persisted-table-options) of new tables, pass `-e CHUNKDB_DURABILITY=fsync-wal`, which adds the `--durability` flag.

For TLS, mount a certificate and key that the container's user can read, use a `chunks://` listen URI, and add `--tls-cert` and `--tls-key`.
To change the arguments of an existing container, recreate it with its [hostname](#data-and-health).
See [Server flags](SERVER_FLAGS.md) for every argument.

## Data and health

The image runs as user 999 and group 999, includes TLS support, and listens on port 4242.
It also contains `chunkdb_exporter`, which serves the server's metrics to Prometheus; see [Export metrics](EXPORTER.md#docker).
One volume at /var/lib/chunkdb contains data/ and backups/.
Directories created by the server use owner-only mode 0700; new files use mode 0600.
Startup tightens existing users-file permissions.

The numbers 999:999 stay the same in later images, so a named volume stays accessible.
For bind mounts, give these numbers access to the mounted directory, for example with `sudo chown 999:999 ./chunkdb-data`.
In Kubernetes, set `runAsNonRoot: true` and `fsGroup: 999` for the pod. `fsGroup` lets the group write the volume, and BACKUP TO refuses such a directory, so use [BACKUP STREAM](BACKUP.md#download-a-backup) there.
BACKUP TO 'snapshot' writes /var/lib/chunkdb/backups/snapshot; see [Backup and restore](BACKUP.md).

`docker inspect --format '{{.State.Health.Status}}' chunkdb` prints `healthy` once the server answers.
The check reads the server's arguments to find its address and to use TLS or a PROXY protocol header.
With both TLS and `--proxy-protocol v2` it checks only that the port accepts connections.
This check says that the process lives. `chunkdb-healthcheck` with `started`, `read` or `write` says whether the server is up since its start, serves reads or takes writes; see [Check what a server can do](MONITORING.md#check-what-a-server-can-do).

Removing a container retains the named volume; deleting the volume deletes the database and its backups.
When recreating a container on the same Docker host with the same volume, get its hostname with `docker inspect --format '{{.Config.Hostname}}' chunkdb` before removing it and pass that value to `docker run --hostname`.
The server refuses to start on a volume whose last writer had another hostname; see [Writer ownership](durability/writer-ownership.md).
Keep the loopback binding for local use.

## Move a volume of an older image

Earlier builds of the image got the same numbers from their base image, so their volumes need no change.
If the server may not write a volume, an image with other numbers has made it. Stop its container and give the volume to 999:999 once:

```sh
docker stop chunkdb
docker run --rm --user 0:0 --entrypoint chown -v chunkdb-data:/var/lib/chunkdb \
  ghcr.io/chunkdb/chunkdb:2 -R 999:999 /var/lib/chunkdb
```

## Compose and local builds

```sh
docker compose up -d --build
docker compose logs chunkdb
```

Compose publishes on loopback, uses one named volume and fixes the container's hostname to `chunkdb`, so a recreated container can open the volume.
For a volume that a container with another hostname wrote, set `hostname:` to that name.
It accepts CHUNKDB_ADMIN_USER, CHUNKDB_ADMIN_PASSWORD, CHUNKDB_DURABILITY (unset), CHUNKDB_WORKERS (4), and CHUNKDB_DATA_DIR (/var/lib/chunkdb/data).
CHUNKDB_DURABILITY becomes the `--durability` flag, so `fsync-wal` or `fsync-checkpoint` must match the mode of every existing table.
CHUNKDB_NOFILE_SOFT and CHUNKDB_NOFILE_HARD set the open file limits and default to 65536.
Add service mounts and server arguments for password files or TLS certificates.

To build your checkout, run `docker build -t chunkdb:local .` and substitute chunkdb:local for the published image.
For a forgotten password, follow [Reset a forgotten password](PASSWORD_RESET.md).
