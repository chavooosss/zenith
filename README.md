# Zenith Grid OS

[![CI](https://github.com/chavooosss/zenith/actions/workflows/ci.yml/badge.svg)](https://github.com/chavooosss/zenith/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](https://www.rust-lang.org)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-426%20passing-brightgreen.svg)]()
[![Lines](https://img.shields.io/badge/lines-~28K%20Rust-informational.svg)]()
[🇹🇷 Türkçe README](README.tr.md) · [🚀 Başlangıç Kılavuzu](QUICKSTART.md)

**Turn the devices you already own into one resilient personal cloud.** Zenith merges the CPU, RAM, and storage of your old laptops and desktops into a single grid: files are erasure-coded across devices so a dead machine loses nothing, and heavy tasks run on whichever node is most idle.

**426 tests · 13 crates · ~28,133 lines of Rust · clippy clean**

```bash
# The 60-second proof — no Docker needed:
./scripts/killer-demo.sh
# Spins up a 3-node grid, uploads a file (erasure-coded into
# 9 shards spread across nodes), KILLS a node — and still
# downloads the file from the surviving 6 shards, SHA-256 verified.
```

---

## What is Zenith?

Zenith is a peer-to-peer distributed computing platform that turns any collection of machines — including the mismatched ones gathering dust in a drawer — into a unified compute and storage grid. Nodes discover each other automatically, elect a leader via Raft consensus, and distribute tasks across the cluster based on real-time capability and predicted future load.

Unlike datacenter orchestrators (Kubernetes, Nomad), Zenith is built for the machines people actually have at home: heterogeneous OSes and architectures, flaky availability, and home routers. That's why it runs over QUIC with real mTLS, ships adaptive failure detection, a peer reputation system, and erasure-coded storage instead of assuming a rack of reliable servers. NAT traversal (STUN public-address discovery + a single shared QUIC socket for hole punching) is wired in; two machines behind separate NATs works when the path allows it (see the two-laptop notes in `scripts/`).

### Key Features

- **Raft Consensus (with PreVote)** — Automatic leader election. If the leader crashes, remaining nodes elect a new one within seconds. PreVote (Raft §9.6) stops term inflation when a node loses quorum.
- **Reed-Solomon Erasure Coding** — Every uploaded file is split into 9 shards (6 data + 3 parity), spread across nodes. Any 6 shards recover the file: lose a node, delete shards, the data survives — with SHA-256 integrity verification on every download.
- **QUIC or TCP Transport** — Node-to-node traffic runs over QUIC (UDP, always encrypted) or TCP, selectable per node. QUIC is the NAT-traversal-friendly path.
- **Real mTLS Grid Membership** — On QUIC, both ends present certificates issued by a CA deterministically derived from the shared grid secret (HKDF → Ed25519). A node without the secret cannot join — verified on real hardware. Discovery announcements are HMAC-authenticated with the same secret, so an outsider can't even pollute the roster.
- **Predictive Scheduling** — Holt's double exponential smoothing predicts node load 5 minutes ahead; with enough samples the scheduler places tasks by *predicted* load instead of the current snapshot.
- **Phi Accrual Failure Detection** — Adaptive failure detector (Hayashibara et al.): a dead node is detected in seconds instead of a fixed 120s timeout, with a hard timeout as fallback.
- **WASM Sandboxing** — Untrusted workloads run in wasmtime with CPU epoch limits (10s) and memory caps (64MB). No filesystem or network access.
- **Cryptographic Fencing** — HKDF-derived fence tokens prevent stale executors from overwriting results after leader failover.

---

## Architecture

```
┌───────────────────────────────────────────────────────┐
│                    zenith-node                        │
│           Orchestrator · CLI · REPL                   │
├──────────┬──────────┬──────────┬─────────────────────┤
│zenith-api│zenith-net│ zenith-  │   zenith-system     │
│  Axum    │  TCP/TLS │consensus │                     │
│  REST    │  mTLS    │  Raft    │ Scheduler · KV      │
│  JWT     │  MsgPack │  Leader  │ HashRing · Phi      │
│  Rate    │  NAT     │  Log     │ Reputation          │
│  Limit   │  Pool    │  Snap    │ Predictive load     │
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
| `zenith-consensus` | Raft leader election, log replication, snapshots, log compaction |
| `zenith-net` | TCP + QUIC transport, MessagePack framing, HMAC-authenticated UDP discovery, connection pool, RFC 5389 STUN |
| `zenith-security` | Grid key derivation (HKDF), mTLS certificates, cryptographic fencing |
| `zenith-storage` | Chunk store, Reed-Solomon erasure coding, replication |
| `zenith-system` | Cluster registry, scheduler, KV store, hash ring, phi detector, load prediction |
| `zenith-api` | Axum REST API, JWT auth, rate limiting |
| `zenith-node` | Orchestrator, WASM sandbox, task executor, REPL |
| `zenith-infra` | TOML config, logging setup |
| `zenith-cli` | Command-line interface |
| `zenith-gateway` | gRPC gateway — single entry point proxying to the cluster's REST API |

There is also a zero-dependency **Python SDK** under `sdk/python` (tasks, KV, file upload/download, plugins, metrics).

---

## Features

### Consensus & Replication
- Raft consensus with leader election, log replication, and heartbeats
- Snapshot + log compaction (auto-triggers after threshold)
- Persistent Raft state (term, vote, and log survive full-cluster restarts)
- KV delete operations replicated across all nodes
- KV writes accepted on any node (followers forward to the leader automatically)
- File metadata replicated via Raft (all nodes see uploaded files)

### Networking
- QUIC transport (UDP, always-encrypted TLS 1.3) or TCP+MessagePack, selectable per node (`transport = "quic" | "tcp"`)
- Real mTLS on QUIC: grid-secret-derived CA (HKDF → Ed25519); a node without the secret is rejected at handshake
- RFC 5389 STUN public-address discovery on the QUIC socket + advertise (NAT traversal); single shared endpoint for accept + connect (hole punching)
- HMAC-authenticated UDP discovery — an outsider's announce is dropped, roster stays clean
- Persistent outbound connections per peer (handshake flood prevention)
- Inbound-handshake registration (rejoining nodes are re-discovered even without UDP broadcast)
- Connection pooling with semaphore-based backpressure
- Gossip v2 anti-entropy (SHA-256 digest sync)
- Phi accrual failure detection (adaptive, seconds) + 120s hard-timeout fallback
- Dead node cleanup (stale registry entries removed after 2 minutes)

### Task Execution
- Built-in functions: `ping`, `echo`, `sha256`, `upcase`, `base64`, `base64dec`, `len`, `wordcount`, `reverse`, `sleep`, `version`, `wasm`, `sysinfo`, `hostname`, `time`, `env`, `http`, `calc` (+ `exec`, disabled by default — requires `ZENITH_ENABLE_EXEC=1`; it runs shell commands outside the WASM sandbox)
- Custom function registration at runtime
- Pipeline execution (chained function composition, max 10 steps)
- WASM sandbox via wasmtime (cranelift JIT, epoch interruption, memory cap)
- Cryptographic fence tokens prevent stale writes

### Storage
- Content-addressed chunk store (SHA-256 keyed)
- Reed-Solomon RS(6,3) erasure coding — files split into 6 data + 3 parity shards, any 6 recover the file
- Automatic shard replication to peers
- Download gathers shards from the local store or from peers over the encrypted node-to-node wire protocol, decodes, and verifies SHA-256
- File upload up to 100MB
- File metadata replicated via KV store (Raft consensus)

### Distributed Systems
- Distributed KV store with Raft replication (1MB value limit)
- KV payload size enforcement (prevents Raft timeout)
- Raft propose timeout (5 seconds — prevents hanging requests)
- Consistent hashing for shard placement (150 virtual nodes — membership change moves only ~1/N of placements)
- Phi accrual failure detector (adaptive, CDF-based, min-sample guarded against bootstrap false positives)
- Dynamic cluster membership (join/leave/rejoin without restart)
- Graceful drain on shutdown

### Security
- JWT authentication with scope-based authorization
- Token generation endpoint (`POST /v1/auth/token`) — admin can issue viewer/operator tokens
- Per-IP token bucket rate limiting (1000 burst, 200/sec refill)
- HKDF grid key derivation for per-task fence tokens
- All node-to-node traffic runs over the wire protocol; with TLS/QUIC configured it is encrypted and mutually authenticated (mTLS). The client-facing HTTP API has no TLS yet.
- RBAC: Admin / Operator / Viewer roles
- Audit logging (all endpoints, persistent, REST API)

### Load Prediction
- Metrics ring buffer (360 samples — 1 hour @ 10s intervals, fed from live cluster load reports)
- Holt's double exponential smoothing (α=0.3, β=0.1)
- 5-minute load forecasting per node
- Task placement by predicted load once forecast confidence ≥ 0.3 (~90s of data); falls back to current load below that

### Operations
- Web monitoring dashboard (dark/light mode, TR/EN)
- Real-time cluster visualization with CPU/RAM metrics
- Audit logging (14 event types, REST API)
- RBAC endpoint-level access control (Admin / Operator / Viewer)

### Deployment
- Docker Compose: 3-node cluster with health checks and volume persistence
- Kubernetes Helm chart: StatefulSet, headless service, auto seed_peers
- ARM64 cross-compilation support

---

## Verified Results

### Docker Cluster (3 nodes)

```bash
docker compose up --build
```

```
# Leader election
INFO zenith_consensus::node: became leader term=1

# KV replication — write to node 1, read from node 2 and 3
PUT /v1/kv/test-key  →  { "status": "ok", "replicated": true }
GET /v1/kv/test-key  →  { "value": "zenith-replication-works", "revision": 1 }
```

### Physical Multi-Machine Test

Two physical laptops over real WiFi (July 2026), running the QUIC transport with real mTLS:

| Machine | CPU | RAM |
|---|---|---|
| PC1 | Intel i7-13620H (16 cores) | 16 GB |
| PC2 | 4 cores | 3.7 GB |

**Results (QUIC + mTLS, same-WiFi):**

| Test | Result |
|---|---|
| Two heterogeneous laptops join over QUIC + mTLS | ✅ |
| File upload on PC1 → shards spread to PC2 → bit-perfect download from PC2 | ✅ |
| Distributed task execution across machines | ✅ |
| Phi failure detection under real WiFi jitter (zero false positives) | ✅ |
| Fault tolerance — PC2 killed, PC1 keeps serving | ✅ |
| Node rejoin with no election livelock | ✅ |
| mTLS — wrong grid secret rejected (node can't even appear in the roster) | ✅ |
| Raft PreVote — no term inflation on quorum loss | ✅ |

Earlier validation (June 2026, TCP transport): KV replication/delete across machines, 200-task load balancing, WASM CPU/memory/filesystem isolation, chaos restart, gossip anti-entropy, rate limiting — all passing.

> Two machines behind **separate** NATs (home fiber + phone hotspot) is a work in progress: STUN discovery, public-address advertise, and packet traversal through a home port-forward all verified; end-to-end handshake completion depends on the NAT/carrier path (under active diagnosis).

---

## Quick Start

### The Killer Demo (recommended first run)

One command, no Docker. Builds a 3-node grid on localhost, uploads a 2MB file (erasure-coded into 9 shards spread across the nodes), kills a node — losing its shards — and downloads the file back from the surviving 6 shards, bit-perfect and SHA-256 verified:

```bash
./scripts/killer-demo.sh
```

### Single Node

```bash
cargo build --release
./target/release/zenith-node start --config config/node.toml
```

### 3-Node Docker Cluster

```bash
docker compose up --build
```

```bash
# Health check (no auth needed)
curl -k https://localhost:9081/health

# Get JWT token from node logs
TOKEN=$(docker compose logs node1 2>&1 \
  | sed 's/\x1b\[[0-9;]*m//g' \
  | grep 'token=eyJ' \
  | sed 's/.*token=//' \
  | awk '{print $1}' \
  | tail -1)

# Check cluster (3 nodes alive)
curl -sk https://localhost:9081/v1/cluster \
  -H "Authorization: Bearer $TOKEN" | jq .alive_nodes

# KV store — write to node 1, read from node 2
curl -sk -X PUT https://localhost:9081/v1/kv/hello \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"value": "world"}'

curl -sk https://localhost:9082/v1/kv/hello \
  -H "Authorization: Bearer $TOKEN" | jq .

# Submit a task
curl -sk -X POST https://localhost:9081/v1/tasks \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"command": "ping hello"}' | jq .

# Pipeline
curl -sk -X POST https://localhost:9081/v1/pipelines \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"steps": ["echo hello world", "upcase", "sha256"]}' | jq .

# Generate operator token
curl -sk -X POST https://localhost:9081/v1/auth/token \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"subject": "my-service", "scopes": ["operator"], "expires_in_secs": 3600}' | jq .
```

### Two Physical Machines

```toml
# config/node-pc1.toml
node_name = "zenith-pc1"
bind_addr = "0.0.0.0"
advertise_addr = "192.168.1.10"
comm_port = 7000
api_port = 8080
discovery_port = 5005
seed_peers = ["192.168.1.11:7000"]
jwt_secret = "your-shared-secret-min-32-chars"

[tls]
mode = "dev"
```

```bash
./target/release/zenith-node start --config config/node-pc1.toml
```

---

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Health check (public) |
| `GET` | `/v1/cluster` | Cluster status + alive nodes |
| `POST` | `/v1/auth/token` | Generate viewer/operator token (admin only) |
| `POST` | `/v1/tasks` | Submit a task |
| `GET` | `/v1/tasks/{id}` | Get task status + result |
| `GET` | `/v1/functions` | List available functions |
| `POST` | `/v1/pipelines` | Submit a pipeline (max 10 steps) |
| `GET` | `/v1/kv/{key}` | Read KV entry |
| `PUT` | `/v1/kv/{key}` | Write KV entry (Raft replicated, max 1MB; followers forward to leader) |
| `DELETE` | `/v1/kv/{key}` | Delete KV entry (Raft replicated) |
| `GET` | `/v1/kv?prefix=` | List KV entries by prefix |
| `GET` | `/v1/audit` | Audit log (admin only) |
| `PUT` | `/v1/files/{path}` | Upload file (max 100MB) |
| `GET` | `/v1/files/{path}` | File metadata (checks KV if not local) |
| `GET` | `/v1/files/{path}/download` | Download file |

### gRPC Gateway

`zenith-gateway` exposes the cluster over gRPC (status, KV, files, chunks) with round-robin load balancing across nodes.

**Callers must authenticate.** The gateway validates the caller's JWT against the cluster secret and enforces roles (viewer = read-only; operator/admin = read+write) before forwarding. Without `--jwt-secret` or `ZENITH_TOKEN` the gateway **refuses to start** — it connects to backends with admin rights, so serving unauthenticated would hand full cluster access to anyone who can reach the port.

```bash
./target/release/zenith-gateway \
  --nodes https://192.168.1.10:8080,https://192.168.1.11:8080 \
  --grpc-port 9090 \
  --jwt-secret "your-shared-secret-min-32-chars"   # or env ZENITH_JWT_SECRET

# Callers pass their own token; the gateway checks it, then talks to backends.
grpcurl -plaintext -proto proto/zenith.proto \
  -H "authorization: Bearer $TOKEN" -d '{}' \
  localhost:9090 zenith.ZenithGateway/ClusterStatus
```

> With `ZENITH_TOKEN` (instead of `--jwt-secret`) the gateway can only compare the caller's token against that fixed value — role checks are unavailable in that mode.

---

## Testing

```bash
# Run all 426 tests
cargo test --workspace

# Clippy (zero warnings)
cargo clippy --workspace -- -D warnings

# Format check
cargo fmt --all -- --check

# Docker 3-node cluster smoke test
docker compose up -d && sleep 30
curl -sfk https://localhost:9081/health
curl -sfk https://localhost:9082/health
curl -sfk https://localhost:9083/health
```

---

## Benchmarks

Run with `cargo run --release -p zenith-bench`.

> **What these measure — and what they don't.** These are **single-process,
> in-memory microbenchmarks of isolated components**. They do not involve disk,
> network, or consensus. A "KV put" here is a hash-map insert, *not* a
> Raft-replicated write; a "Raft log append" is a `Vec` push, *not* a committed
> consensus entry. End-to-end distributed numbers are measured separately —
> see [Scale testing](#scale-testing).

### Intel i7-13620H · 16GB RAM · Zorin OS 18.1

| Component | Operation | Throughput | Latency |
|---|---|---|---|
| Hash Ring | lookup (10 nodes) | 13.65M ops/sec | 73ns |
| Hash Ring | lookup_n(3) replicas | 7.16M ops/sec | 140ns |
| KV Store | get, in-memory | 13.64M ops/sec | 73ns |
| Predictive Scheduler | forecast (10 nodes) | 86K ops/sec | 11.7µs |
| Predictive Scheduler | record metrics | 37.51M ops/sec | 27ns |
| Task Queue | push | 1.58M ops/sec | 632ns |
| Task Queue | pop | 4.18M ops/sec | 239ns |
| Erasure Coding | encode 64KB | 16K ops/sec | 61.5µs |
| Erasure Coding | decode 64KB (2 missing) | 32K ops/sec | 31.6µs |

### Intel i3-1005G1 · 4GB RAM · Zorin OS 18.1

| Component | Operation | Throughput | Latency |
|---|---|---|---|
| Hash Ring | lookup (10 nodes) | 10.10M ops/sec | 99ns |
| Hash Ring | lookup_n(3) replicas | 4.44M ops/sec | 225ns |
| KV Store | get, in-memory | 7.58M ops/sec | 132ns |
| Predictive Scheduler | forecast (10 nodes) | 45K ops/sec | 22.1µs |
| Predictive Scheduler | record metrics | 21.31M ops/sec | 47ns |
| Task Queue | push | 890K ops/sec | 1.1µs |
| Task Queue | pop | 3.50M ops/sec | 286ns |
| Erasure Coding | encode 64KB | 8K ops/sec | 119.3µs |
| Erasure Coding | decode 64KB (2 missing) | 18K ops/sec | 54.3µs |

> Two rows were removed from earlier versions of this table. **"KV Store put"**
> was measured by writing the *same key* 50,000 times, which benchmarks
> overwriting one hash-map slot rather than insert throughput; corrected, it is
> roughly 4× slower. **"Raft Log append"** measured an in-memory `Vec` push with
> no persistence, network, or quorum, so publishing it as a consensus figure was
> misleading. Both are still measured by `zenith-bench`, now under labels that
> say what they actually are.

---

## Scale testing

Component microbenchmarks say nothing about how the cluster behaves as it
grows. `scripts/scale-test.ps1` runs N nodes, then reports leader-election
time, election stability, cluster convergence, KV write latency (p50/p95),
wire messages per second, and per-node memory.

Because all nodes run on one machine, there is no network delay between them —
and the failure mode worth studying depends on exactly that. So nodes can add a
fixed artificial delay to every received frame (`simulated_latency_ms`).

```bash
# 10 and 20 nodes, 300ms injected one-way delay, everyone votes
./scripts/scale-test.ps1 -Nodes 10,20 -AllVoters -LatencyMs 300

# same, but only 5 nodes vote (the rest are learners)
./scripts/scale-test.ps1 -Nodes 10,20 -Voters 5 -LatencyMs 300
```

Measured on one machine, 8-second observation window, counting leader-election
rounds (1 = stable):

| Injected delay | Nodes | All voting | Only 5 voting |
|---|---|---|---|
| 0ms | 10 | 1 | — |
| 200ms | 10 | 3 | — |
| 200ms | 20 | 6–7 | — |
| 300ms | 10 | 6 | 3 |
| 300ms | 20 | 12–14 | 4 |

With every node voting, instability grows with cluster size: quorum grows too,
and gathering that many votes inside the fixed 400–800ms election window stops
being reliable. Capping the voter set decouples stability from cluster size —
10 and 20 nodes behave the same.

> **This is latency injection, not network simulation.** There is no packet
> loss, jitter, bandwidth limit, or reordering. It isolates one variable
> (propagation delay) and nothing else. Numbers are one machine, few repeats —
> indicative, not conclusive.

---

## CI/CD

GitHub Actions — 7 jobs on `ubuntu-latest` (+ Windows):

| Job | Description |
|---|---|
| `test` | `cargo test --workspace` |
| `clippy` | `cargo clippy -- -D warnings` |
| `fmt` | `cargo fmt -- --check` |
| `cross-arm64` | Cross-compile for `aarch64-unknown-linux-gnu` |
| `windows` | Windows build (`continue-on-error`) |
| `killer-demo` | End-to-end proof: 3-node grid, upload, node kill, bit-perfect recovery (main pushes) |
| `docker` | Image build + 3-node compose smoke test (main pushes) |

---

## Roadmap

- [x] Raft consensus (leader election, log replication, snapshots)
- [x] Persistent Raft state (term/vote/log survive full-cluster restart)
- [x] Reed-Solomon erasure coding
- [x] Shard placement via consistent hashing (minimal disruption on membership change)
- [x] File chunk (shard) distribution across nodes, fetched over the encrypted wire protocol
- [x] mTLS mutual authentication
- [x] JWT auth + RBAC + audit logging
- [x] WASM plugin sandbox (CPU + memory + filesystem isolation)
- [x] Predictive scheduler (Holt's smoothing — drives task placement)
- [x] Phi accrual failure detection (dead node detected in seconds)
- [x] Gossip v2 anti-entropy
- [x] Docker + Kubernetes Helm chart
- [x] ARM64 cross-platform support
- [x] 3-node Docker cluster verified (KV replication end-to-end)
- [x] 2-machine physical cluster verified (WiFi, real hardware)
- [x] Chaos testing (cluster stable under rapid node restart)
- [x] Node rejoin after loss (inbound-handshake re-discovery — no election livelock)
- [x] Dead node registry cleanup (stale nodes auto-removed after 2 minutes)
- [x] KV payload size limit (1MB — prevents Raft timeout)
- [x] KV write forwarding (any node accepts writes; followers forward to leader)
- [x] Raft propose timeout (5 seconds)
- [x] File metadata replication via KV store (Raft consensus)
- [x] Viewer/operator token generation endpoint
- [x] Rate limiter tuning (1000 burst, 200 req/sec)
- [x] Large file upload support (up to 100MB)
- [x] QUIC transport (UDP, always-encrypted, selectable per node)
- [x] Real mTLS grid membership (grid-secret-derived CA; wrong secret rejected — verified on real hardware)
- [x] HMAC-authenticated discovery (outsider can't pollute the roster)
- [x] Raft PreVote (no term inflation on quorum loss)
- [x] RFC 5389 STUN public-address discovery + advertise
- [x] Two-laptop LAN verified (QUIC + mTLS + file + fault tolerance, real WiFi)
- [~] NAT hole punching across two separate NATs (packets traverse; end-to-end depends on NAT type — in progress)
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
- **Storage:** SQLite (rusqlite) for KV/file metadata/tasks + on-disk chunk store; Raft state as JSON on disk
- **API:** Axum + Tower middleware
- **Auth:** JWT (jsonwebtoken) + HMAC
- **Erasure Coding:** reed-solomon-erasure
- **Crypto:** sha2 + HKDF

---

## License

Apache 2.0 — one license, the whole repository. See [LICENSE](LICENSE).

Earlier revisions split the tree into a free "Community Edition" and a
proprietary "Enterprise Edition" under `enterprise/`. That split did not hold
up: the Apache-licensed crates had a hard, non-optional dependency on the
proprietary crate, so the Community Edition could not actually be built or
redistributed on its own — and the `enterprise/` directory only ever contained
RBAC and audit logging, not the feature list it advertised. The split has been
removed and those modules now live in `crates/zenith-enterprise` under the same
Apache 2.0 license as everything else.

Licensing questions: veliercann10@gmail.com

---

*Built from scratch in Rust. Solo project — 1.5 years of development.*