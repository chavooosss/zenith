# Zenith Grid OS

[![CI](https://github.com/chavooosss/zenith/actions/workflows/ci.yml/badge.svg)](https://github.com/chavooosss/zenith/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](https://www.rust-lang.org)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-309%20passing-brightgreen.svg)]()
[![Lines](https://img.shields.io/badge/lines-~33K%20Rust-informational.svg)]()
[🇹🇷 Türkçe README](README.tr.md)

A distributed computing platform written from scratch in Rust. Zenith merges CPU, RAM, and storage across multiple devices into a single unified grid.

**309 tests · 11 crates · ~33,000 lines of Rust · clippy clean**

---

## What is Zenith?

Zenith is a peer-to-peer distributed computing platform that turns any collection of machines into a unified compute grid. Nodes discover each other automatically, elect a leader via Raft consensus, and distribute tasks across the cluster based on real-time capability and predicted future load.

### Key Features

- **Raft Consensus** — Automatic leader election. If the leader crashes, remaining nodes elect a new one within seconds.
- **Reed-Solomon Erasure Coding** — Data split into 9 chunks (5 data + 4 parity). Lose up to 4 chunks and still recover full data. Uses less disk than replication.
- **mTLS Mutual Authentication** — Every node-to-node connection is encrypted and authenticated. Dev mode auto-generates certificates.
- **NAT Traversal** — STUN binding + UDP hole punching. Nodes behind home routers can join the mesh without port forwarding.
- **AI-Driven Scheduling** — Holt's double exponential smoothing predicts node load 5 minutes ahead. Data is pre-positioned before the task arrives.
- **WASM Sandboxing** — Untrusted workloads run in wasmtime with CPU epoch limits (10s) and memory caps (64MB).
- **Cryptographic Fencing** — HKDF-derived fence tokens prevent stale executors from overwriting results after leader failover.

---

## Architecture

```
┌──────────────────────────────────────────────────────-┐
│                    zenith-node                        │
│           Orchestrator · CLI · REPL                   │
├──────────┬──────────┬──────────┬────────────────────-─┤
│zenith-api│zenith-net│ zenith-  │   zenith-system      │
│  Axum    │  TCP/TLS │consensus │                      │
│  REST    │  mTLS    │  Raft    │ Scheduler · KV       │
│  JWT     │  MsgPack │  Leader  │ HashRing · Phi       │
│  Rate    │  NAT     │  Log     │ Reputation           │
│  Limit   │  Pool    │  Snap    │ Predictive AI        │
├──────────┴──────────┴──────────┴────────────────────-─┤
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
| `zenith-consensus` | Raft leader election, log replication, snapshots, log compaction |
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
- Snapshot + log compaction (auto-triggers after threshold)
- Persistent Raft state via SQLite

### Networking
- TCP transport with MessagePack wire protocol
- mTLS mutual authentication (dev mode auto-generates certificates)
- UDP peer discovery (LAN broadcast)
- NAT traversal: STUN binding + UDP hole punching
- Connection pooling with semaphore-based backpressure
- Gossip v2 anti-entropy (Merkle digest sync)

### Task Execution
- Built-in functions: `ping`, `echo`, `sha256`, `upcase`, `base64`, `base64dec`, `len`, `wordcount`, `reverse`, `exec`, `sleep`, `version`, `wasm`, `sysinfo`, `hostname`, `time`, `env`, `http`, `calc`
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
- Distributed KV store with Raft replication
- Consistent hashing (virtual nodes, minimal disruption on membership change)
- Phi accrual failure detector (adaptive, CDF-based)
- Dynamic cluster membership (join/leave without restart)
- Graceful drain on shutdown

### Security
- JWT authentication with scope-based authorization
- Per-IP token bucket rate limiting
- HKDF grid key derivation for per-task fence tokens
- mTLS for all node-to-node communication
- RBAC: Admin / Operator / Viewer roles

### AI & Prediction
- Metrics ring buffer (360 samples — 1 hour @ 10s intervals)
- Holt's double exponential smoothing (α=0.3, β=0.1)
- 5-minute load forecasting per node
- Proactive data placement based on predicted load

### Enterprise Edition
- Web monitoring dashboard (dark/light mode, TR/EN)
- Real-time cluster visualization
- Audit logging (persistent, REST API)
- RBAC endpoint-level access control

### Deployment
- Docker Compose: 3-node cluster with health checks and volume persistence
- Kubernetes Helm chart: StatefulSet, headless service, auto seed_peers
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
# Health check (no auth needed)
curl http://localhost:9081/health
curl http://localhost:9082/health
curl http://localhost:9083/health

# Get JWT token from node logs
TOKEN=$(docker compose logs node1 2>&1 \
  | sed 's/\x1b\[[0-9;]*m//g' \
  | grep 'token=eyJ' \
  | sed 's/.*token=//' \
  | awk '{print $1}' \
  | tail -1)

# Check cluster (3 nodes alive)
curl -s http://localhost:9081/v1/cluster \
  -H "Authorization: Bearer $TOKEN" | jq .alive_nodes

# KV store — write to node 1, read from node 2
curl -s -X PUT http://localhost:9081/v1/kv/hello \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"value": "world"}'

curl -s http://localhost:9082/v1/kv/hello \
  -H "Authorization: Bearer $TOKEN" | jq .

# Submit a task
curl -s -X POST http://localhost:9081/v1/tasks \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"function": "ping", "input": "hello"}' | jq .
```

---

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Health check (public) |
| `GET` | `/v1/cluster` | Cluster status + alive nodes |
| `POST` | `/v1/tasks` | Submit a task |
| `GET` | `/v1/tasks/{id}` | Get task status |
| `GET` | `/v1/tasks/{id}/result` | Get task result |
| `GET` | `/v1/functions` | List available functions |
| `POST` | `/v1/pipelines` | Submit a pipeline |
| `GET` | `/v1/kv/{key}` | Read KV entry |
| `PUT` | `/v1/kv/{key}` | Write KV entry (Raft replicated) |
| `DELETE` | `/v1/kv/{key}` | Delete KV entry |
| `GET` | `/v1/kv?prefix=` | List KV entries |
| `GET` | `/v1/audit` | Audit log (admin only) |

---

## Testing

```bash
# Run all 309 tests
cargo test --workspace

# Clippy (zero warnings)
cargo clippy --workspace -- -D warnings

# Format check
cargo fmt --all -- --check

# Docker 3-node cluster
docker compose up -d && sleep 30
curl -sf http://localhost:9081/health
curl -sf http://localhost:9082/health
curl -sf http://localhost:9083/health
```

---

## Benchmarks

Run with `cargo run --release -p zenith-bench`:

| Component | Operation | Throughput | Latency |
|---|---|---|---|
| Hash Ring | lookup (10 nodes) | 10.10M ops/sec | 99ns |
| Hash Ring | lookup_n(3) replicas | 4.44M ops/sec | 225ns |
| KV Store | get (1000 keys) | 7.58M ops/sec | 132ns |
| KV Store | put | 4.31M ops/sec | 232ns |
| Raft Log | append | 17.65M ops/sec | p99=559ns |
| Predictive Scheduler | forecast (10 nodes) | 45K ops/sec | 22.1µs |
| Predictive Scheduler | record metrics | 21.31M ops/sec | 47ns |
| Task Queue | push | 890K ops/sec | 1.1µs |
| Task Queue | pop | 3.50M ops/sec | 286ns |
| Erasure Coding | encode 64KB | 8K ops/sec | 119.3µs |
| Erasure Coding | decode 64KB (2 missing) | 18K ops/sec | 54.3µs |

*Measured on Intel i3-1005G1, 4GB RAM, Zorin OS*

---

## CI/CD

GitHub Actions — 6 jobs:

| Job | Description |
|---|---|
| `test` | `cargo test --workspace` |
| `clippy` | `cargo clippy -- -D warnings` |
| `fmt` | `cargo fmt -- --check` |
| `cross-arm64` | Cross-compile for `aarch64-unknown-linux-gnu` |
| `windows` | Build + test on Windows |
| `docker` | Build + 3-node cluster smoke test |

---

## Roadmap

- [x] Raft consensus (leader election, log replication, snapshots)
- [x] Reed-Solomon erasure coding
- [x] mTLS mutual authentication
- [x] JWT auth + RBAC + audit logging
- [x] WASM plugin sandbox
- [x] NAT traversal (STUN + UDP hole punching)
- [x] AI predictive scheduler (Holt's smoothing)
- [x] Gossip v2 anti-entropy
- [x] Consistent hashing + phi failure detector
- [x] Docker + Kubernetes Helm chart
- [x] ARM64 + Windows cross-platform support
- [x] 3-node Docker cluster verified (KV replication end-to-end)
- [ ] GPU resource sharing across nodes
- [ ] Public source release (after security audit)
- [ ] Academic paper on distributed resource aggregation

---

## Tech Stack

- **Language:** Rust (stable, 1.88+)
- **Consensus:** Custom Raft implementation
- **Transport:** TCP + MessagePack (rmp-serde)
- **TLS:** rustls + rcgen (auto-generated dev certs)
- **WASM:** wasmtime + cranelift JIT
- **Storage:** SQLite (rusqlite) + in-memory chunk store
- **API:** Axum + Tower middleware
- **Auth:** JWT (jsonwebtoken) + HMAC
- **Erasure Coding:** reed-solomon-erasure
- **Crypto:** sha2 + HKDF

---

## License

**Community Edition**: Apache 2.0 — free for any use, including commercial.

**Enterprise Edition**: Commercial license — advanced features for production at scale.

See [LICENSING.md](LICENSING.md) for details.

---

*Built from scratch in Rust. Solo project — 1.5 years of development.*