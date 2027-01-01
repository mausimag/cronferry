# syntax=docker/dockerfile:1

FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS build

WORKDIR /src
RUN apt-get update \
    && apt-get install --no-install-recommends -y cmake build-essential perl \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock README.md build.rs ./
COPY .sqlx ./.sqlx
COPY src ./src
COPY benches/scheduler.rs ./benches/scheduler.rs
COPY migrations ./migrations
ENV SQLX_OFFLINE=true

ARG TARGETARCH
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,id=cronferry-target-${TARGETARCH},target=/src/target,sharing=locked \
    cargo clean --release -p cronferry \
    && cargo build --locked --release --bin cronferry \
    && install -Dm755 target/release/cronferry /out/cronferry

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS runtime
RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 cronferry \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin cronferry
ENV HTTP_HOST=0.0.0.0
ENV HTTP_PORT=8080
ENV RUST_LOG=info
USER 10001:10001

LABEL org.opencontainers.image.title="CronFerry" \
      org.opencontainers.image.description="Distributed HTTP cron scheduler backed by PostgreSQL" \
      org.opencontainers.image.source="https://github.com/mausimag/cronferry" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/cronferry /usr/local/bin/cronferry
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD curl --fail --silent "http://127.0.0.1:${HTTP_PORT}/health/live" || exit 1
ENTRYPOINT ["/usr/local/bin/cronferry"]
CMD ["serve"]
