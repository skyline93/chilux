# Build a statically linked chilux binary for the build platform.
# rust:alpine is a musl target, so the resulting executable has no dynamic
# dependencies and runs in the scratch runtime image below.
FROM rust:1.100.1-alpine AS builder
RUN apk add --no-cache musl-dev
WORKDIR /src

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY .cargo .cargo
COPY crates crates
COPY xtask xtask

RUN cargo build --release --locked -p chilux-server

FROM scratch
COPY --from=builder /src/target/release/chilux /usr/local/bin/chilux
EXPOSE 6379
ENTRYPOINT ["/usr/local/bin/chilux"]
CMD ["--bind", "0.0.0.0", "--port", "6379"]
