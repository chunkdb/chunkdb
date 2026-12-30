# Reset a forgotten password

Stop the standalone server and run `chunkdb_admin` to replace a user's password while preserving data and rights. The tool refuses a directory managed by a [replication group](reference/server/replication-group.md).

## Docker

These commands use the container and volume from [Quick start](QUICK_START.md).
The reset container uses the stopped server's hostname so it can acquire the writer lock for that volume.

<!-- docker-quickstart:reset -->
```sh
docker stop chunkdb-quickstart
server_hostname=$(docker inspect --format '{{.Config.Hostname}}' chunkdb-quickstart)
printf 'choose-a-new-private-password\n' | docker run --rm -i --hostname "$server_hostname" --entrypoint chunkdb_admin \
  -v chunkdb-quickstart-data:/var/lib/chunkdb ghcr.io/chunkdb/chunkdb:2 \
  --data-dir /var/lib/chunkdb/data reset-password admin --password-file /dev/stdin
docker start chunkdb-quickstart
```

Wait for the container to become healthy, then test the new password:

<!-- docker-quickstart:reset-login -->
```sh
export CHUNKDB_PASSWORD='choose-a-new-private-password'
chunk-cli --uri "$CHUNKDB_URI" PING
```

```output
PONG
```

## Downloaded server

```sh
(umask 077; printf 'choose-a-new-private-password\n' > ./new.password)
./chunkdb_admin --data-dir ./data reset-password admin --password-file ./new.password
```

```output
password of admin reset
```

Restart your server and connect with the new password.
The first line of the file is the password. An unknown user is an error.
Rights and limits stay as they are.
The reset leaves the user one password: a verifier added with ADD VERIFIER is removed.
The tool must have permission to write the data directory.
It refuses a backup directory; restore the backup with `chunkdb_restore` first.
The reset keeps the user's [channel binding](USERS.md#channel-binding) requirement, so such a user still needs a `chunks://` connection.
Delete your password file after use.
## Set an administrator

If no administrator of a data directory can log in, for example after you restore a backup from elsewhere, use `set-administrator`:

```sh
(umask 077; printf 'choose-a-new-private-password\n' > ./new.password)
./chunkdb_admin --data-dir ./data set-administrator operator --password-file ./new.password
```

```output
administrator operator set
```

The user gets this password, MANAGES USERS and ADMIN on `*`. A missing user is created, also in a directory that has no users yet. An existing user keeps its other rights, its limits and its channel binding requirement. Other users stay as they are.
Stop the server first. The tool refuses a directory that is in use, read-only, a backup or managed by a replication group. Run it as the user that runs the server, so that the server can read the new file.

For Docker, take the command from [above](#docker) and write `set-administrator` in place of `reset-password`.

See [Users and rights](USERS.md) for changing a known password without stopping the server.
