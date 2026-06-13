# Zenith Grid OS

[🇹🇷 Türkçe README](README.tr.md)

A distributed computing platform written from scratch in Rust. Zenith merges CPU, RAM, and storage across heterogeneous devices into a single unified grid — a **distributed digital organism**.

**263 tests · 10 crates · ~28,000 lines of Rust · clippy clean**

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
- 11 built-in functions: `ping`, `echo`, `sha256`, `upcase`, `env`, `b64enc`, `b64dec`, `wordcount`, `rev`, `timestamp`, `wasm`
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
```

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
- [ ] **Phase 7** — Visibility + deployment (blog series, K8s operator, AWS guide)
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

MIT

---

*Built from scratch in Rust. No frameworks, no shortcuts — pure distributed systems engineering.*