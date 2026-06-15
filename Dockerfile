# ─── Build aşaması ────────────────────────────────────────────────────────────
FROM rust:1.88-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Tüm kaynak kodunu kopyala ve derle (tek aşama — güvenilir).
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY tools/ tools/
COPY benches/ benches/
COPY enterprise/ enterprise/

RUN cargo build --release -p zenith-node

# ─── Runtime aşaması ──────────────────────────────────────────────────────────
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    wget \
    && rm -rf /var/lib/apt/lists/*

RUN useradd -r -s /bin/false -d /data zenith
WORKDIR /data

COPY --from=builder /build/target/release/zenith-node /usr/local/bin/zenith-node

RUN mkdir -p /data/chunks /data/raft-state && chown -R zenith:zenith /data

USER zenith

EXPOSE 8080 7000 5005/udp

ENTRYPOINT ["zenith-node"]
CMD ["--config", "/config/node.toml", "start"]
