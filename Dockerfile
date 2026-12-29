# The manifests alone, with empty sources: this stage's result, and so the cache of everything
# built from it, stays the same while no dependency changes. A release only changes our own version
# number, so that is taken out too.
FROM rust:1.98.1-trixie@sha256:a8a5f0a1e5fe7dfe1d352591e4a1c7dd2c08fd70475cae872cf3458ba0df0546 AS manifests
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN find crates -type f ! -name Cargo.toml -delete && find crates -type d -empty -delete && \
    for c in crates/*; do mkdir -p "$c/src" && touch "$c/src/lib.rs"; done && \
    rm crates/server/src/lib.rs && echo 'fn main() {}' > crates/server/src/main.rs && \
    mkdir crates/cypher/benches && echo 'fn main() {}' > crates/cypher/benches/baseline.rs && \
    sed -i 's/^version = .*/version = "0.0.0"/' crates/*/Cargo.toml && \
    sed -i '/^name = "brainwire-/{n;s/.*/version = "0.0.0"/}' Cargo.lock

FROM rust:1.98.1-trixie@sha256:a8a5f0a1e5fe7dfe1d352591e4a1c7dd2c08fd70475cae872cf3458ba0df0546 AS builder

# Keep the image's compiler even when the development toolchain tracks stable.
ENV RUSTUP_TOOLCHAIN=1.98.1
# RocksDB's C++ compiler jobs can exhaust a shared Docker Desktop VM.
ARG CARGO_BUILD_JOBS=2
# Optional server features. Published images have `virtual-duckdb` (virtual graphs, bundles
# DuckDB); it is off here because compiling DuckDB makes a local build much longer.
ARG FEATURES=""

RUN apt-get update && apt-get install -y --no-install-recommends \
    clang libclang-dev cmake pkg-config && \
    rm -rf /var/lib/apt/lists/*
# Keeps the list of crates inside the binary, so a scanner finds them in the image.
RUN cargo install --locked --version 0.7.8 cargo-auditable

WORKDIR /src
# Every dependency, RocksDB and DuckDB with them, in a layer of its own: a cache mount is not part
# of the image cache that CI keeps, a layer is.
COPY --from=manifests /src ./
RUN cargo auditable build --release --locked -p brainwire-server ${FEATURES:+--features "$FEATURES"} && \
    cargo clean --release --workspace && \
    rm -rf /usr/local/cargo/registry/cache
# COPY keeps the times of the sources, which can be older than the empty ones: nothing of the
# workspace is left from above, so all of it is built here.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo auditable build --release --locked -p brainwire-server ${FEATURES:+--features "$FEATURES"} && \
    cp target/release/brainwire /src/brainwire

# The DuckDB extensions a virtual-graph source loads (files: delta, httpfs, aws, azure;
# ducklake: ducklake, sqlite_scanner, postgres_scanner), fetched at build time only: the server
# never downloads one at run time. Empty without `virtual-duckdb`. DuckDB verifies each file's
# signature when it loads it, and duckdb-extensions.sha256 pins the file itself: the address names
# only the DuckDB version. A new DuckDB needs new lines there.
FROM rust:1.98.1-trixie@sha256:a8a5f0a1e5fe7dfe1d352591e4a1c7dd2c08fd70475cae872cf3458ba0df0546 AS duckdb-extensions
ARG FEATURES=""
ARG TARGETARCH
# The DuckDB the `duckdb` crate bundles (Cargo.lock: duckdb 1.20001.0 is DuckDB 2.0.1).
ARG DUCKDB_VERSION=2.0.1
COPY duckdb-extensions.sha256 /
RUN mkdir -p /ext && case ",$FEATURES," in *,virtual-duckdb,*) \
      dir="/ext/v$DUCKDB_VERSION/linux_$TARGETARCH" && mkdir -p "$dir" && \
      for e in delta httpfs aws azure ducklake sqlite_scanner postgres_scanner; do \
        f="$dir/$e.duckdb_extension" && \
        curl -fsSL --retry 5 --retry-all-errors -o "$f.gz" \
          "https://extensions.duckdb.org/v$DUCKDB_VERSION/linux_$TARGETARCH/$e.duckdb_extension.gz" && \
        gunzip "$f.gz" || exit 1; \
      done && \
      cd "/ext/v$DUCKDB_VERSION" && grep " linux_$TARGETARCH/" /duckdb-extensions.sha256 > /want && \
      test "$(wc -l < /want)" = "$(ls "linux_$TARGETARCH" | wc -l)" && sha256sum -c /want ;; \
    esac

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
LABEL org.opencontainers.image.licenses="Apache-2.0"
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libstdc++6 && \
    rm -rf /var/lib/apt/lists/* && \
    # The azure DuckDB extension looks for the CA bundle at the RHEL path.
    mkdir -p /etc/pki/tls/certs && ln -s /etc/ssl/certs/ca-certificates.crt /etc/pki/tls/certs/ca-bundle.crt && \
    groupadd --gid 10001 brainwire && \
    useradd --uid 10001 --gid brainwire --home-dir /nonexistent --no-create-home brainwire && \
    mkdir /data && chown brainwire:brainwire /data

COPY --from=builder /src/brainwire /usr/local/bin/brainwire
COPY --from=duckdb-extensions /ext /opt/brainwire/duckdb-extensions
COPY LICENSE /usr/share/licenses/brainwire/LICENSE
COPY crates/core/tests/fixtures/graph_mapping.json /opt/brainwire/example-schema.json
# The object-storage backup helper (S3, Google Cloud Storage, Azure Blob Storage), as source only
# (no Python here): a host copies it out and runs it, so the digest of the image also pins the
# helper. requirements.txt is for s3://, requirements-gs.txt for gs://, requirements-az.txt for az://.
COPY examples/python/s3_backup_requirements.txt /opt/brainwire/backup/requirements.txt
COPY examples/python/s3_backup_requirements_gs.txt /opt/brainwire/backup/requirements-gs.txt
COPY examples/python/s3_backup_requirements_az.txt /opt/brainwire/backup/requirements-az.txt
COPY brainwire /opt/brainwire/backup/brainwire
COPY examples/python/connection.py examples/python/checkpoint_backup.py examples/python/s3_checkpoint.py \
    examples/python/backup_stores.py examples/python/s3_backup.py /opt/brainwire/backup/examples/python/

ENV BRAINWIRE_SERVER_DATA_DIR=/data \
    BRAINWIRE_SERVER_VIRTUAL_DUCKDB_EXTENSION_DIR=/opt/brainwire/duckdb-extensions \
    BRAINWIRE_SERVER_LISTEN=0.0.0.0:7687
EXPOSE 7687
USER brainwire
HEALTHCHECK --interval=10s --timeout=5s --start-period=180s --retries=3 \
    CMD ["/usr/local/bin/brainwire", "probe", "--mode", "handshake"]
ENTRYPOINT ["/usr/local/bin/brainwire"]
CMD ["serve"]
