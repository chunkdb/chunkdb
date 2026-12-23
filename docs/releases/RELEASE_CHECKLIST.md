# Release checklist

Every item blocks a stable release.

## Tests

- [ ] The quick gate (`smoke`) passes with TLS off and on.
- [ ] The full gate (`smoke` and `stress`) passes.
- [ ] The crash durability label (`crash`) passes. It covers a crash between temporary file flush and rename, a crash between rename and directory sync, orphan temporary file cleanup, and torn WAL tails.
- [ ] `Build and Test (windows-latest)` and `Build and Test TLS (windows-latest)` are green on the release commit.

```bash
CHUNKDB_WITH_TLS=OFF CHUNKDB_WERROR=ON scripts/test/quick.sh
CHUNKDB_WITH_TLS=ON CHUNKDB_WERROR=ON scripts/test/quick.sh
scripts/test/full.sh
cmake -S . -B build-crash -DCMAKE_BUILD_TYPE=Release -DCHUNKDB_BUILD_TESTS=ON -DCHUNKDB_WITH_TLS=ON
read -r -a crash_targets < build-crash/crash-test-targets.txt
cmake --build build-crash --parallel 3 --target "${crash_targets[@]}"
ctest --test-dir build-crash -L '^crash$' --output-on-failure
```

## Version and documents

- [ ] `project(VERSION)` in `CMakeLists.txt` equals the tag without `v`. The `version-gate` job (`scripts/release/check_tag_version.sh`) refuses any other tag before anything is built or published.
- [ ] `scripts/release/gather-changelog.sh` has moved every `changelog.d/` fragment into `CHANGELOG.md`, and the `## Unreleased` heading carries the version and date.
- [ ] The installation and [compatibility](../COMPATIBILITY.md) pages match the supported platforms, including the Windows TLS boundary (MSYS2 UCRT64 only).
- [ ] [Known limitations](../KNOWN_LIMITATIONS.md) and the [durability contract](../DURABILITY_CONTRACT.md) match the code and tests.
- [ ] Release-blocking issues are closed or documented as known limitations.
- [ ] The CLI module `github.com/chunkdb/chunk-cli/v2` has its `v2.0.0` tag before the server tag is pushed. The release's quick-start job installs `@latest`.

## What the tag starts

`release-binaries.yml` runs only on a pushed `v*` tag, in this order:

1. The version gate checks the tag.
2. Four builds package the archives and their SHA256 sidecars.
3. The workflow builds the image for `linux/amd64` and `linux/arm64` on machines of each kind and publishes both as `ghcr.io/chunkdb/chunkdb:<version>`.
4. A fresh runner runs `docs/QUICK_START.md` against that image, pulled without a login.
5. `:<major>` and `:latest` move to the image, and then the GitHub release is created with generated notes and receives the archives.

If the quick-start job fails, `:<major>`, `:latest` and the GitHub release stay unchanged. Fix the cause and re-run the failed jobs.

## Archives

Each archive contains `chunkdb_server`, `chunkdb_verify`, `chunkdb_restore`, `chunkdb_admin`, `chunkdb_exporter`, the license, the server help, and documentation under `share/doc/chunk`. Windows binaries have `.exe` suffixes.
The targets are Linux x86-64 and arm64 (Ubuntu 22.04 or later), macOS arm64 (macOS 15 or later) and Windows x86-64 (Windows 10 or later).
OpenSSL is linked statically, and Windows also links the compiler runtime statically. The workflow checks the architecture on Linux and macOS, OpenSSL discovery and the runtime dependencies.

- [ ] Every archive matches its [SHA256 sidecar](../VERIFY_RELEASE.md).
- [ ] On each platform, the extracted server, verifier and restore tool pass a smoke check. A successful build alone does not show that an archive runs.

## Docker image

- [ ] The `Docker quick-start page` job passes on the release commit.
- [ ] On the first publication, the GHCR package is public. Re-run the quick-start job after changing its visibility.
- [ ] All three tags contain both platforms: `docker buildx imagetools inspect ghcr.io/chunkdb/chunkdb:2.0.0`.
- [ ] The version image carries the `org.opencontainers.image.*` labels: `docker image inspect --format '{{json .Config.Labels}}' ghcr.io/chunkdb/chunkdb:2.0.0`.
- [ ] The published version passes a check of health, generated login, reads and offline password reset with the matching CLI.
