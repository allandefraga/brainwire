FROM rust:1.98.1-bookworm AS builder

# Keep the image's compiler even when the development toolchain tracks stable.
ENV RUSTUP_TOOLCHAIN=1.98.1
# RocksDB's C++ compiler jobs can exhaust a shared Docker Desktop VM.
ARG CARGO_BUILD_JOBS=2
# Optional server features, e.g. `virtual-duckdb` for virtual graphs (bundles DuckDB).
ARG FEATURES=""

RUN apt-get update && apt-get install -y --no-install-recommends \
    clang libclang-dev cmake pkg-config && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
# Shared target timestamps can make an older workspace appear fresh after COPY.
# Rebuild workspace crates; retain expensive native/dependency artifacts.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo clean --release --workspace && \
    cargo build --release --locked -p brainwire-server ${FEATURES:+--features "$FEATURES"} && \
    cp target/release/brainwire /src/brainwire

FROM debian:bookworm-slim
LABEL org.opencontainers.image.licenses="Apache-2.0"
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libstdc++6 && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd --gid 10001 brainwire && \
    useradd --uid 10001 --gid brainwire --home-dir /nonexistent --no-create-home brainwire && \
    mkdir /data && chown brainwire:brainwire /data

COPY --from=builder /src/brainwire /usr/local/bin/brainwire
COPY LICENSE /usr/share/licenses/brainwire/LICENSE
COPY crates/core/tests/fixtures/graph_mapping.json /opt/brainwire/example-schema.json

ENV BRAINWIRE_SERVER_DATA_DIR=/data \
    BRAINWIRE_SERVER_LISTEN=0.0.0.0:7687
EXPOSE 7687
USER brainwire
HEALTHCHECK --interval=10s --timeout=5s --start-period=180s --retries=3 \
    CMD ["/usr/local/bin/brainwire", "probe", "--mode", "handshake"]
ENTRYPOINT ["/usr/local/bin/brainwire"]
CMD ["serve"]
