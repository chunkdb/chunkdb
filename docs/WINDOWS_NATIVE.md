# Windows native

Use the MSYS2 UCRT64 toolchain for native Windows builds, including TLS with its OpenSSL package.
You need Windows 10 or later, which includes the Universal C Runtime.
MSVC and other Windows OpenSSL distributions are untested.

Run the commands below in the **MSYS2 UCRT64** shell.
Check that `echo "$MSYSTEM"` prints UCRT64.

## Install and build

```sh
pacman -Syu --noconfirm
pacman -S --needed --noconfirm mingw-w64-ucrt-x86_64-toolchain mingw-w64-ucrt-x86_64-cmake mingw-w64-ucrt-x86_64-ninja mingw-w64-ucrt-x86_64-openssl git
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCHUNKDB_WITH_TLS=ON -DCHUNKDB_BUILD_TESTS=OFF
cmake --build build --parallel 3 --target chunkdb_server chunkdb_verify chunkdb_restore chunkdb_admin chunkdb_exporter
```

If MSYS2 requests a shell restart during upgrade, reopen UCRT64 before installing the remaining packages.
Run CMake from the repository root.
Keep `-DCHUNKDB_BUILD_TESTS=OFF` for a server that holds data: a build with tests also compiles in their failure injection.
In this shell, `C:\Users\Alice` is `/c/Users/Alice`.

CMake must find OpenSSL for TLS: otherwise it warns and produces a server without TLS support.
For a plain-only build set `-DCHUNKDB_WITH_TLS=OFF`.

## Start and connect

```sh
printf 'choose-a-long-private-password\n' > admin.password
MSYS2_ARG_CONV_EXCL="*" ./build/chunkdb_server.exe --listen-uri chunk://127.0.0.1:4242/ --data-dir ./data --backup-dir ./backups --admin-user admin --admin-password-file ./admin.password --workers 4
```

Keep the server running.
In another UCRT64 shell with Go 1.25.6 or later on its `PATH`, install chunk-cli and connect with your chosen password:

```sh
go install github.com/chunkdb/chunk-cli/v2/cmd/chunk-cli@latest
export PATH="$(cygpath -u "$(go env GOPATH)")/bin:$PATH"
export CHUNKDB_PASSWORD='choose-a-long-private-password'
export CHUNKDB_URI='chunk://admin@127.0.0.1:4242/'
MSYS2_ARG_CONV_EXCL="*" chunk-cli --uri "$CHUNKDB_URI" shell
```

Continue with [Write and read blocks](QUICK_START.md#3-write-and-read-blocks).
MSYS2 argument conversion can reinterpret connection URIs and `/CN=...` arguments.
Use `MSYS2_ARG_CONV_EXCL="*"` for commands containing them.
Native Windows paths work for directory and file flags.

BACKUP destination names use `/` separators on every platform.

## TLS

Supply a PEM certificate and key with a `chunks://` listen URI:

```sh
MSYS2_ARG_CONV_EXCL="*" ./build/chunkdb_server.exe --listen-uri chunks://127.0.0.1:4242/ --tls-cert cert.pem --tls-key key.pem --data-dir ./data --backup-dir ./backups
```

Use a client with the certificate's trusted CA and matching server name.
To renew the certificate without a restart, replace both files. The server [takes them by itself](server/tls-and-proxy.md#renew-the-certificate), and [RELOAD TLS](reference/server/tls.md) loads them at once. Windows has no SIGHUP.
This command starts a directory that already has users, so it omits the first administrator's settings.
See [Server flags](SERVER_FLAGS.md#tls) for the other TLS settings.

## Filesystem requirements and troubleshooting

Keep the data directory on a local filesystem that supports file and directory syncs; a failed required sync is an error in every durability mode.
See [platform requirements](durability/platform-requirements.md).
Copy data with [BACKUP](BACKUP.md), which keeps the directory's files consistent with each other.

If CMake or the compiler is missing, check that the shell is UCRT64 and that the packages above are installed.
If the server reports `TLS requested but build does not include OpenSSL`, install the UCRT64 OpenSSL package and configure the build again.
Stop the server before an offline verification, restore, or [password reset](PASSWORD_RESET.md).
Only one writer can open a data directory.
