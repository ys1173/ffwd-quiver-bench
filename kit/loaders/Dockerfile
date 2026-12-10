# The kit's load generators and query runners (qbench: logs, mbench: metrics), built from the
# vendored source so a customer needs only Docker. Runs on the kit's compose network.
FROM rust:1.95.0-bookworm AS build
WORKDIR /src
COPY qbench ./qbench
COPY mbench ./mbench
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/qbench/target --mount=type=cache,target=/src/mbench/target \
    cd qbench && cargo build --release --locked && cp target/release/qbench /usr/local/bin/ && \
    cd ../mbench && cargo build --release --locked && cp target/release/mbench /usr/local/bin/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/qbench /usr/local/bin/mbench /usr/local/bin/
ARG SOURCE_URL=https://github.com/ys1173/ffwd-quiver-bench
LABEL org.opencontainers.image.source=${SOURCE_URL} \
      org.opencontainers.image.title="ffwd-quiver-bench loader" \
      org.opencontainers.image.description="Load generator and query runner (qbench, mbench) for ffwd-quiver-bench, built from kit/loaders"
WORKDIR /work
