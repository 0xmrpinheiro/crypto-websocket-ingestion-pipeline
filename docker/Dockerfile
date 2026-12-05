FROM rust:1.96-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends cmake zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY . .
RUN cargo test --locked --workspace \
    && cargo build --locked --workspace --release --bins --example replay_ws \
    && install -D target/release/crypto-collector /out/crypto-collector \
    && install -D target/release/crypto-processor /out/crypto-processor \
    && install -D target/release/examples/replay_ws /out/replay_ws

FROM debian:bookworm-slim
# Where the source is, for example --build-arg SOURCE_URL=https://github.com/<owner>/<repository>.
# Empty by default. The release workflow sets this label from the repository it runs in.
ARG SOURCE_URL=""
LABEL org.opencontainers.image.source="${SOURCE_URL}" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.description="Binance Spot WebSocket to Kafka to PostgreSQL: collector, processor and replay server"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates zlib1g \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY config/ ./config/
COPY --from=builder /out/ /usr/local/bin/
USER 65532:65532