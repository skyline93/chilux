# syntax=docker/dockerfile:1
#
# Static musl image. The toolchain comes from rust-toolchain.toml: the official
# `rust` image ships rustup, which installs the pinned channel on first use.
# Dependency compilation is cached by cargo-chef, so editing a source file does
# not rebuild the world.
#
# `RUSTFLAGS` is a build argument so a release can opt into
# `-C target-cpu=x86-64-v3` on amd64 while arm64 uses the default baseline.

FROM rust:alpine AS chef
RUN apk add --no-cache musl-dev
WORKDIR /src
RUN cargo install cargo-chef --locked

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
ARG RUSTFLAGS=""
ENV RUSTFLAGS=${RUSTFLAGS}
# The recipe only describes the manifests; the real toolchain file is needed so
# cooking and building use the same compiler.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY --from=planner /src/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json
COPY . .
RUN cargo build --release --locked -p chilux-server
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
# There is no shell in scratch; running the binary with --version is the
# cheapest liveness probe that does not need one.
HEALTHCHECK --interval=30s --timeout=3s CMD ["/usr/local/bin/chilux", "--version"]
ENTRYPOINT ["/usr/local/bin/chilux"]
# The container has to bind on a non-loopback address to be reachable through
# `-p`; the server prints a warning at startup so this choice stays visible.
CMD ["--bind", "0.0.0.0", "--port", "6379"]
