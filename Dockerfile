# syntax=docker/dockerfile:1
#
# Static musl image. The toolchain comes from rust-toolchain.toml: the official
# `rust` image ships rustup, which installs the pinned channel on first use.
# Dependency compilation is cached by cargo-chef, so editing a source file does
# not rebuild the world.
#
# `RUSTFLAGS` is a build argument so a release can opt into
# `-C target-cpu=x86-64-v3` on amd64 while arm64 uses the default baseline.

# Pinned by digest to an OCI image index (linux/amd64 and linux/arm64) so the
# compiler and Alpine base behind a signed release cannot change silently; the
# tag is only the human-readable source. The Rust version itself still comes
# from rust-toolchain.toml. Bump the digest with a dependency bot when needed.
FROM rust:alpine@sha256:1906bb6dd3d6de828a5b0707f06fb35c1f1de4e79c3bceb0193df54e7caa6d32 AS chef
# musl-dev is pinned to the Alpine 3.25.1 package set of the image digest above.
RUN apk add --no-cache musl-dev=1.2.6-r7
WORKDIR /src
RUN cargo install cargo-chef --version 0.1.79 --locked

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
ARG RUSTFLAGS=""
# The recipe only describes the manifests; the real toolchain file is needed so
# cooking and building use the same compiler. `.cargo` is copied too, so any
# build flags or aliases apply identically to the cooked dependencies.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY .cargo .cargo
COPY --from=planner /src/recipe.json recipe.json
RUN if [ -n "${RUSTFLAGS:-}" ]; then export RUSTFLAGS; else unset RUSTFLAGS; fi; \
    cargo chef cook --release --locked --recipe-path recipe.json
COPY . .
RUN if [ -n "${RUSTFLAGS:-}" ]; then export RUSTFLAGS; else unset RUSTFLAGS; fi; \
    cargo build --release --locked -p chilux-server
# Ships an empty, writable data directory for --dir/persistence settings.
RUN mkdir -p /data && chown 65532:65532 /data

FROM scratch
LABEL org.opencontainers.image.title="chilux" \
      org.opencontainers.image.description="A performance-first Redis-compatible key-value cache" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.source="https://github.com/skyline93/chilux"
COPY --from=builder /src/target/release/chilux /usr/local/bin/chilux
COPY --from=builder --chown=65532:65532 /data /data
WORKDIR /data
USER 65532:65532
EXPOSE 6379
# There is no shell in scratch, so the binary probes its own port: it connects,
# sends PING and accepts any RESP reply. Override CHILUX_HEALTHCHECK_PORT when
# the container is started on a non-default port.
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/chilux", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/chilux"]
# The container has to bind on a non-loopback address to be reachable through
# `-p`; the server prints a warning at startup so this choice stays visible.
# The settings can also come from a file: --config /etc/chilux/chilux.conf
CMD ["--bind", "0.0.0.0", "--port", "6379"]
