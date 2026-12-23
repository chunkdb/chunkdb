# Install the server

You can run a downloaded server or build one from source.

## Download

Choose a 2.0 archive for your platform from [Releases](https://github.com/chunkdb/chunkdb/releases).

| Archive suffix | Runs on |
| --- | --- |
| `linux-x86_64.tar.gz`, `linux-arm64.tar.gz` | Ubuntu 22.04 or later |
| `macos-arm64.tar.gz` | macOS 15 or later on Apple silicon |
| `windows-x86_64.zip` | Windows 10 or later |

Follow [Verify a downloaded archive](VERIFY_RELEASE.md) before extracting it.
Extract it into its own directory, because the files are at the top level of the archive:

```sh
mkdir chunkdb
tar -xzf chunkdb-v2.0.0-linux-x86_64.tar.gz -C chunkdb
cd chunkdb
```

The archive contains `chunkdb_server`, `chunkdb_verify`, `chunkdb_restore`, `chunkdb_admin`, and `chunkdb_exporter` ([metrics for Prometheus](EXPORTER.md)).
Windows executables have the `.exe` suffix.

## Start

Run the server from the extracted directory:

```sh
export CHUNKDB_ADMIN_USER=admin
export CHUNKDB_ADMIN_PASSWORD='choose-a-long-private-password'
./chunkdb_server --listen-uri chunk://127.0.0.1:4242/ --data-dir ./data --backup-dir ./backups
```

Keep the process running.
Follow [Quick start](QUICK_START.md#2-connect-the-shell) with your chosen password instead of the Docker password export.
Set `CHUNKDB_PASSWORD` to the same password when connecting the CLI.
Bootstrap settings apply only before users exist.

## Build from source

You need a C++20 compiler and CMake 3.20 or later.
OpenSSL enables TLS; see [Windows native](WINDOWS_NATIVE.md) for the Windows toolchain.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCHUNKDB_WITH_TLS=ON -DCHUNKDB_BUILD_TESTS=OFF
cmake --build build --parallel 3 --target chunkdb_server chunkdb_verify chunkdb_restore chunkdb_admin chunkdb_exporter
```

Use `./build/chunkdb_server` in the start command.
If CMake cannot find OpenSSL, it warns and builds without TLS.
See [Server flags](SERVER_FLAGS.md) for paths, connection limits, and TLS settings.
