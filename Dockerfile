# syntax=docker/dockerfile:1.7

FROM ubuntu:24.04 AS build

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        ca-certificates \
        pkg-config \
        libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY . .

ARG CHUNKDB_WITH_TLS=ON
ARG CHUNKDB_BUILD_TESTS=OFF
RUN nice -n 10 cmake -S . -B build \
      -DCMAKE_BUILD_TYPE=Release \
      -DCHUNKDB_WERROR=ON \
      -DCHUNKDB_BUILD_TESTS=${CHUNKDB_BUILD_TESTS} \
      -DCHUNKDB_WITH_TLS=${CHUNKDB_WITH_TLS} \
    && nice -n 10 cmake --build build --parallel 3

FROM ubuntu:24.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        libstdc++6 \
        libssl3t64 \
        netcat-openbsd \
        openssl \
    && rm -rf /var/lib/apt/lists/*

# Fixed numbers, because a volume keeps the numbers of its owner and Kubernetes
# accepts runAsNonRoot only for a user given by number. The base image gave
# these to the images before, so their volumes stay writable.
RUN groupadd --system --gid 999 chunkdb \
    && useradd --system --uid 999 --gid 999 --home-dir /var/lib/chunkdb --create-home chunkdb

WORKDIR /var/lib/chunkdb
COPY --from=build /src/build/chunkdb_server /usr/local/bin/chunkdb_server
COPY --from=build /src/build/chunkdb_verify /usr/local/bin/chunkdb_verify
COPY --from=build /src/build/chunkdb_restore /usr/local/bin/chunkdb_restore
COPY --from=build /src/build/chunkdb_admin /usr/local/bin/chunkdb_admin
COPY --from=build /src/build/chunkdb_exporter /usr/local/bin/chunkdb_exporter
RUN mkdir -p /var/lib/chunkdb/data /var/lib/chunkdb/backups \
    && chown -R chunkdb:chunkdb /var/lib/chunkdb

COPY scripts/docker/entrypoint.sh /usr/local/bin/chunkdb-entrypoint
COPY scripts/docker/healthcheck.sh /usr/local/bin/chunkdb-healthcheck

USER 999:999

EXPOSE 4242
VOLUME ["/var/lib/chunkdb"]

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/chunkdb-healthcheck"]

ENTRYPOINT ["/usr/local/bin/chunkdb-entrypoint"]
CMD ["--listen-uri", "chunk://0.0.0.0:4242/", "--data-dir", "/var/lib/chunkdb/data", "--backup-dir", "/var/lib/chunkdb/backups", "--workers", "4"]
