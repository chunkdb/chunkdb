# Store and watch blocks

Use Docker and Go 1.25.6 or later to start a server, store two grid cells, read them and watch an update. The output assumes a fresh volume.

## 1. Start the server
<!-- docker-quickstart:start -->
```sh
docker run -d --name chunkdb-quickstart -p 127.0.0.1:4242:4242 \
  -v chunkdb-quickstart-data:/var/lib/chunkdb ghcr.io/chunkdb/chunkdb:2
docker logs chunkdb-quickstart
```

```output
First administrator: admin
Generated password: <generated-password>
```

Wait until this command prints `healthy`:
<!-- docker-quickstart:health -->
```sh
docker inspect --format '{{.State.Health.Status}}' chunkdb-quickstart
```

```output
healthy
```

## 2. Connect the shell
<!-- docker-quickstart:install -->
```sh
go install github.com/chunkdb/chunk-cli/v2/cmd/chunk-cli@latest
export PATH="${GOBIN:-$(go env GOPATH)/bin}:$PATH"
```
<!-- docker-quickstart:login -->
```sh
export CHUNKDB_PASSWORD=$(docker logs chunkdb-quickstart 2>/dev/null | sed -n 's/^Generated password: //p')
export CHUNKDB_URI='chunk://admin@127.0.0.1:4242/'
chunk-cli --uri "$CHUNKDB_URI" shell
```

```output
chunk>
```

Enter one statement per line at the `chunk>` prompt. Each write below returns a chunk version.

## 3. Write and read blocks

Create a table with two columns and chunks of four blocks:
<!-- docker-quickstart:write -->
```cql docs-check session=main
CREATE TABLE world (kind u8, name text(16) NULL) CHUNK 2 x 2
SET BLOCK 0 0 IN world kind = 1, name = 'grass'
SET BLOCK 1 0 IN world kind = 2, name = 'wall'
```

```output
OK
1
2
```
<!-- docker-quickstart:read -->
```cql docs-check session=main
GET BLOCK 0 0 FROM world
```

```output
kind = 1
name = 'grass'
```

## 4. Watch an update

In another terminal, export the same password and URI, then start a watcher:
<!-- docker-quickstart:watch -->
```sh docs-check-watch
chunk-cli --uri "$CHUNKDB_URI" watch world
```

```output
start <epoch>:2
change revision 3 time_ms <time-ms> user admin
  block 0 0: {kind = 1, name = 'grass'} -> {kind = 3, name = 'door'}
```

After the watcher prints `start`, return to the shell and change a block:
<!-- docker-quickstart:watch-update -->
```cql docs-check session=main
SET BLOCK 0 0 IN world kind = 3, name = 'door'
```

```output
3
```

Press Ctrl-C to stop it.

## If a step fails

- `The container name "/chunkdb-quickstart" is already in use`: reuse the existing container with `docker start chunkdb-quickstart`. To recreate it on the same Docker host and keep its volume, reuse its [hostname](DOCKER.md#data-and-health).
- `port is already allocated`: run `docker rm -f chunkdb-quickstart`, which removes the container that did not start, then publish another host port, such as `-p 127.0.0.1:4243:4242`, and use that port in `CHUNKDB_URI`.
- No `Generated password` line: the volume keeps the users of an earlier run. Use that password or [reset it](PASSWORD_RESET.md); to start empty, run `docker rm -f chunkdb-quickstart` and `docker volume rm chunkdb-quickstart-data`, which deletes the stored data.
- `connection refused` or `connection reset`: wait until the health command prints `healthy`.
- `no password for user admin`: export `CHUNKDB_PASSWORD` in this terminal, as in step 2.

## Next steps

Build a small world from code with the [Go](https://github.com/chunkdb/chunkdb-go/tree/main/v2/examples/world), [Node.js](https://github.com/chunkdb/chunkdb-js/blob/main/examples/world.ts), or [chunk-cli](https://github.com/chunkdb/chunk-cli/blob/main/examples/world.sh) world example.

Create tables at application startup with [MIGRATE](reference/migrations/migrate.md), which skips a recorded migration when its name and statement text match.

See also the [Blocks reference](reference/BLOCKS.md), [Change feed](CHANGE_FEED.md), and [Users and rights](USERS.md).
