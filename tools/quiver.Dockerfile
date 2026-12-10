# syntax=docker/dockerfile:1.7
#
# FFWD Quiver image for ffwd-quiver-bench, built from a Quiver source checkout (build context)
# by tools/publish-images.sh. Release build, no source changes.
#
# Needs Rust >= 1.95 (edition 2024; DataFusion 56 from Quiver e4820ae), hence the pinned toolchain image: the host
# toolchain is never used or modified.
FROM rust:1.95.0-bookworm AS build
WORKDIR /src
ENV CARGO_HOME=/usr/local/cargo \
    CARGO_TERM_COLOR=never \
    CARGO_INCREMENTAL=0

COPY . .

# Cache mounts keep the crate registry/git checkouts and the target dir between builds, so
# a source-only change recompiles just quiver. The binary is copied out of the cache mount
# because the mount is not part of the image layer.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked --bin quiver \
 && install -D target/release/quiver /out/quiver

# ---------------------------------------------------------------------------------------
FROM debian:bookworm-slim AS runtime
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/quiver /usr/local/bin/quiver
# Quiver optionally reads ./version.txt (falls back to "debug" if absent).
WORKDIR /app
ARG QUIVER_REV=unknown
RUN echo "bench-${QUIVER_REV}" > /app/version.txt
ARG SOURCE_URL=https://github.com/ys1173/ffwd-quiver-bench
LABEL org.opencontainers.image.source=${SOURCE_URL} \
      org.opencontainers.image.title="FFWD Quiver" \
      org.opencontainers.image.description="FFWD Quiver ${QUIVER_REV}, packaged for ffwd-quiver-bench" \
      org.opencontainers.image.revision=${QUIVER_REV}
EXPOSE 50051 8080
ENTRYPOINT ["/usr/local/bin/quiver"]
CMD ["serve"]
