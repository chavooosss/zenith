# ─── Build aşaması ────────────────────────────────────────────────────────────
FROM rust:1.88-slim AS builder

# Derleme bağımlılıkları
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Önce sadece bağımlılık manifest'lerini kopyala — layer cache için.
# Kaynak değiştiğinde bağımlılıklar yeniden derlenmez.
COPY Cargo.toml Cargo.lock ./
COPY crates/zenith-core/Cargo.toml        crates/zenith-core/Cargo.toml
COPY crates/zenith-net/Cargo.toml         crates/zenith-net/Cargo.toml
COPY crates/zenith-consensus/Cargo.toml   crates/zenith-consensus/Cargo.toml
COPY crates/zenith-storage/Cargo.toml     crates/zenith-storage/Cargo.toml
COPY crates/zenith-security/Cargo.toml    crates/zenith-security/Cargo.toml
COPY crates/zenith-system/Cargo.toml      crates/zenith-system/Cargo.toml
COPY crates/zenith-api/Cargo.toml         crates/zenith-api/Cargo.toml
COPY crates/zenith-infra/Cargo.toml       crates/zenith-infra/Cargo.toml
COPY crates/zenith-node/Cargo.toml        crates/zenith-node/Cargo.toml
COPY crates/zenith-cli/Cargo.toml         crates/zenith-cli/Cargo.toml
COPY tools/zenith-bench/Cargo.toml        tools/zenith-bench/Cargo.toml
COPY enterprise/zenith-enterprise/Cargo.toml enterprise/zenith-enterprise/Cargo.toml

# Her crate için stub lib.rs oluştur — sadece dependency grafiğini derler.
RUN for crate in zenith-core zenith-net zenith-consensus zenith-storage \
        zenith-security zenith-system zenith-api zenith-infra zenith-cli; do \
        mkdir -p crates/$crate/src && \
        echo "pub fn _stub() {}" > crates/$crate/src/lib.rs; \
    done && \
    mkdir -p crates/zenith-node/src && \
    echo "fn main() {}" > crates/zenith-node/src/main.rs && \
    mkdir -p tools/zenith-bench/src && \
    echo "fn main() {}" > tools/zenith-bench/src/main.rs && \
    mkdir -p enterprise/zenith-enterprise/src && \
    echo "pub fn _stub() {}" > enterprise/zenith-enterprise/src/lib.rs

RUN cargo build --release -p zenith-node 2>/dev/null || true

# Gerçek kaynak kodunu kopyala ve derle.
COPY crates/ crates/
COPY tools/ tools/
COPY benches/ benches/
COPY enterprise/ enterprise/

# Tüm kaynak dosyaları touch et — stub build cache'ini geçersiz kıl.
RUN find crates enterprise -name "*.rs" -exec touch {} + && \
    rm -f target/release/zenith-node target/release/deps/zenith_node-*

RUN cargo build --release -p zenith-node

# ─── Runtime aşaması ──────────────────────────────────────────────────────────
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Ayrıcalıksız kullanıcı
RUN useradd -r -s /bin/false -d /data zenith
WORKDIR /data

# Binary kopyala
COPY --from=builder /build/target/release/zenith-node /usr/local/bin/zenith-node

# Veri ve config dizinleri
RUN mkdir -p /data/chunks /data/raft-state && chown -R zenith:zenith /data

USER zenith

# API, TCP transport, UDP discovery
EXPOSE 8080 7000 5005/udp

ENTRYPOINT ["zenith-node"]
CMD ["--config", "/config/node.toml", "start"]