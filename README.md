# Zenith Grid OS

[![CI](https://github.com/chavooosss/zenith/actions/workflows/ci.yml/badge.svg)](https://github.com/chavooosss/zenith/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](https://www.rust-lang.org)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-277%20passing-brightgreen.svg)]()
[![Lines](https://img.shields.io/badge/lines-~30K%20Rust-informational.svg)]()
[![Functions](https://img.shields.io/badge/functions-19%20built--in-purple.svg)]()
[🇹🇷 Türkçe README](README.tr.md)

A distributed computing platform written from scratch in Rust. Zenith merges CPU, RAM, and storage across heterogeneous devices into a single unified grid — a **distributed digital organism**.

**277 tests · 11 crates · ~30,000 lines of Rust · 19 built-in functions · clippy clean**

---

## What is Zenith?

Zenith is a peer-to-peer distributed computing platform that turns any collection of machines — cloud VMs, home desktops, Raspberry Pis — into a unified compute grid. Nodes discover each other automatically, elect a leader via Raft consensus, and distribute tasks across the cluster based on real-time capability and predicted future load.

### Key Differentiators

- **Zero-Config Mesh Networking** — NAT traversal via STUN/UDP hole punching. Nodes behind home routers join the global mesh without port forwarding.
- **AI-Driven Scheduling** — Holt's double exponential smoothing predicts node load 5 minutes ahead. Data is pre-positioned *before* the task arrives.
- **WASM Sandboxing** — Untrusted workloads execute in wasmtime with CPU epoch limits (10s) and memory caps (64MB). No filesystem or network access.
- **Erasure Coding** — Reed-Solomon 5+4 encoding. Lose up to 4 of 9 shards and still recover full data.
- **Cryptographic Fencing** — HKDF-derived fence tokens prevent stale executors from overwriting results after leader failover.

---

## Architecture

```
┌──────────────────────────────────────────────────────┐
│                    zenith-node                       │
│           Orchestrator · CLI · REPL                  │
├──────────┬──────────┬──────────┬─────────────────────┤
│zenith-api│zenith-net│ zenith-  │   zenith-system     │
│  Axum    │  TCP/TLS │consensus │                     │
│  REST    │  mTLS    │  Raft    │ Scheduler · KV      │
│  JWT     │  MsgPack │  Leader  │ HashRing · Phi      │
│  Rate    │  NAT     │  Log     │ Reputation          │
│  Limit   │  Pool    │  Snap    │ Predictive AI       │
├──────────┴──────────┴──────────┴─────────────────────┤
│  zenith-core     │  zenith-security  │ zenith-storage │
│  Task · Events   │  GridKey · mTLS   │ Chunks · EC    │
│  NodeId · Cap    │  HKDF · Fencing   │ Reed-Solomon   │
├──────────────────┴───────────────────┴────────────────┤
│                    zenith-infra                       │
│              Config · TOML · Logging                  │
└───────────────────────────────────────────────────────┘
```

### Crate Map

| Crate | Purpose |
|---|---|
| `zenith-core` | Task model, NodeId, events, capabilities |
| `zenith-consensus` | Raft leader election, log replication, snapshots |
| `zenith-net` | TCP/mTLS transport, MessagePack framing, UDP discovery, NAT traversal, connection pool |
| `zenith-security` | Grid key derivation (HKDF), mTLS certificates, cryptographic fencing |
| `zenith-storage` | Chunk store, Reed-Solomon erasure coding, replication |
| `zenith-system` | Cluster registry, scheduler, KV store, hash ring, phi detector, predictive AI |
| `zenith-api` | Axum REST API, JWT auth, rate limiting |
| `zenith-node` | Orchestrator, WASM sandbox, task executor, REPL |
| `zenith-infra` | TOML config, logging setup |
| `zenith-cli` | Command-line interface |

---

## Features

### Consensus & Replication
- Raft consensus with leader election, log replication, and heartbeats
- Batch proposals for high-throughput command processing
- Snapshot + log compaction (auto-triggers after 1000 entries)
- Persistent Raft state via SQLite

### Networking
- TCP transport with MessagePack wire protocol (~5-10x bandwidth reduction vs JSON)
- mTLS mutual authentication (dev mode auto-generates certificates)
- UDP peer discovery (LAN broadcast)
- NAT traversal: STUN binding, rendezvous server, UDP hole punching
- Connection pooling with semaphore-based backpressure
- Gossip v2 anti-entropy (Merkle digest sync)

### Task Execution
- 19 built-in functions: `ping`, `echo`, `sha256`, `upcase`, `base64`, `base64dec`, `len`, `wordcount`, `reverse`, `exec`, `sleep`, `version`, `wasm`, `sysinfo`, `hostname`, `time`, `env`, `http`, `calc`
- Custom function registration at runtime
- Pipeline execution (chained function composition)
- WASM sandbox via wasmtime (cranelift JIT, epoch interruption)
- Cryptographic fence tokens prevent stale writes

### Storage
- Content-addressed chunk store (SHA-256 keyed)
- Reed-Solomon erasure coding (5 data + 4 parity shards)
- Automatic replication to peers
- File transfer protocol (chunk push/pull)

### Distributed Systems
- Distributed KV store with WATCH (change subscription)
- Consistent hashing (150 virtual nodes, minimal disruption)
- Phi accrual failure detector (adaptive, CDF-based)
- Connection pool with checkout/checkin and backpressure
- Dynamic cluster membership (join/leave without restart)
- Graceful drain on shutdown

### Security
- JWT authentication with scope-based authorization
- Per-IP token bucket rate limiting (100 burst, 10/sec refill)
- HKDF grid key derivation for per-task fence tokens
- mTLS for all node-to-node communication

### AI & Prediction
- Metrics ring buffer (360 samples, 1 hour @ 10s intervals)
- Holt's double exponential smoothing (α=0.3, β=0.1)
- 5-minute load forecasting per node
- Proactive data placement based on predicted load

### Enterprise Edition
- Web monitoring dashboard (dark/light mode, TR/EN language support)
- Real-time cluster visualization with CPU/RAM bars and sparkline charts
- Audit logging (14 event types, 1000-entry ring buffer, REST API)
- RBAC: Admin / Operator / Viewer roles with endpoint-level access control
- Node detail modal, task history, KV store browser, alert notifications

### Deployment
- Docker Compose: 3-node cluster with health checks and volume persistence
- Kubernetes Helm chart: StatefulSet, headless service, auto seed_peers
- AWS Free Tier guide: 3× t2.micro for $0/month
- ARM64 cross-compilation support

---

## Quick Start

### Single Node

```bash
cargo build --release
./target/release/zenith-node --config config/node.toml
```

### 3-Node Docker Cluster

```bash
docker compose up --build
```

Verify the cluster:

```bash
# Health check
curl http://localhost:3001/health

# Submit a task
TOKEN=$(curl -s http://localhost:3001/health | grep -o '"token":"[^"]*"' | head -1)
curl -X POST http://localhost:3001/v1/tasks \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"function":"ping","input":""}'

# KV store
curl -X PUT http://localhost:3001/v1/kv/hello -d 'world'
curl http://localhost:3001/v1/kv/hello
```

### WASM Execution

```bash
# Compile a Rust program to WASM
cargo build --target wasm32-wasip1 --release -p my-wasm-app

# Base64 encode and submit
BASE64=$(base64 -w0 target/wasm32-wasip1/release/my-wasm-app.wasm)
curl -X POST http://localhost:3001/v1/tasks \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"function\":\"wasm\",\"input\":\"$BASE64\"}"
```

---

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Health check (public) |
| `GET` | `/metrics` | Prometheus metrics (public) |
| `POST` | `/v1/tasks` | Submit a task |
| `GET` | `/v1/tasks/{id}` | Get task status |
| `GET` | `/v1/tasks/{id}/result` | Get task result |
| `GET` | `/v1/functions` | List available functions |
| `POST` | `/v1/pipelines` | Submit a pipeline (chained tasks) |
| `GET` | `/v1/kv/{key}` | Read KV entry |
| `PUT` | `/v1/kv/{key}` | Write KV entry |
| `DELETE` | `/v1/kv/{key}` | Delete KV entry |
| `GET` | `/v1/kv?prefix=` | List KV entries |
| `POST` | `/v1/cluster/join` | Add node to cluster |
| `POST` | `/v1/cluster/leave` | Remove node from cluster |

---

## Testing

```bash
# Run all 263 tests
cargo test --workspace

# Clippy (zero warnings)
cargo clippy --workspace -- -D warnings

# Format check
cargo fmt --all -- --check

# Docker 3-node cluster smoke test (12/12)
docker compose up -d && sleep 45 && ./scripts/smoke-cluster.sh
```

## Benchmarks

Run with `cargo run --release -p zenith-bench`:

| Component | Operation | Throughput | Latency |
|---|---|---|---|
| Hash Ring | lookup (10 nodes) | 6.13M ops/sec | 163ns |
| Hash Ring | lookup_n(3) replicas | 3.05M ops/sec | 327ns |
| KV Store | get (1000 keys) | 3.98M ops/sec | 251ns |
| KV Store | put | 2.77M ops/sec | 361ns |
| Raft Log | append | 19.49M ops/sec | p99=280ns |
| Predictive Scheduler | forecast (10 nodes) | 42K ops/sec | 23.7µs |
| Predictive Scheduler | record metrics | 21.69M ops/sec | 46ns |
| Task Queue | push | 826K ops/sec | 1.2µs |
| Task Queue | pop | 3.26M ops/sec | 307ns |
| Erasure Coding | encode 1KB | 213K ops/sec | 4.7µs |
| Erasure Coding | decode 64KB (2 missing) | 9K ops/sec | 117µs |

*Measured on Intel i3-1005G1, 4GB RAM, Zorin OS 18.1*

---

## CI/CD

GitHub Actions with 5 jobs:

| Job | Description |
|---|---|
| `test` | `cargo test --workspace` |
| `clippy` | `cargo clippy -- -D warnings` |
| `fmt` | `cargo fmt -- --check` |
| `cross-arm64` | `cargo build --target aarch64-unknown-linux-gnu` |
| `docker` | Build + 3-node cluster smoke test |

---

## Roadmap

- [x] **Phase 1** — Core infrastructure (Raft, TCP, erasure coding, task system)
- [x] **Phase 2** — Real-world features (file transfer, JWT auth, Prometheus, CLI)
- [x] **Phase 3** — Security + Sandbox (mTLS, WASM, cryptographic fencing)
- [x] **Phase 4** — Scaling (Raft batching, MessagePack, ARM64, Gossip v2)
- [x] **Phase 5** — Production hardening (snapshots, rate limiting, graceful drain)
- [x] **Phase 6** — Advanced distributed (KV store, consistent hashing, phi detector)
- [x] **Phase 7** — Visibility + deployment (blog, benchmarks, K8s Helm, AWS guide, dashboard)
- [x] **Phase 8** — Revolutionary (NAT traversal mesh, AI predictive scheduler)
- [ ] **Phase 9** — Cross-platform (Windows + Android support, universal mesh)

---

## Tech Stack

- **Language:** Rust (stable)
- **Consensus:** Custom Raft implementation
- **Transport:** TCP + MessagePack (rmp-serde)
- **TLS:** rustls + rcgen (auto-generated dev certs)
- **WASM:** wasmtime v29 + cranelift JIT
- **Storage:** SQLite (rusqlite) + in-memory chunk store
- **API:** Axum + Tower middleware
- **Auth:** JWT (jsonwebtoken) + HMAC
- **Erasure Coding:** reed-solomon-erasure
- **Crypto:** sha2 + HKDF key derivation

---

## License

**Community Edition**: Apache 2.0 — free for any use, including commercial.

**Enterprise Edition**: Commercial license — advanced features for production at scale.

See [LICENSING.md](LICENSING.md) for details.

---

*Built from scratch in Rust. No frameworks, no shortcuts — pure distributed systems engineering.*