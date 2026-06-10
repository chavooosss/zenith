# Zenith Grid OS

[![CI](https://github.com/chavooosss/zenith/actions/workflows/ci.yml/badge.svg)](https://github.com/chavooosss/zenith/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](https://www.rust-lang.org)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-214%20passing-brightgreen.svg)]()
[![Lines](https://img.shields.io/badge/lines-15.7K%20Rust-informational.svg)]()

A distributed computing platform written in Rust that merges CPU, RAM, and storage across multiple machines into a unified compute grid. Zenith discovers peers, elects leaders, distributes tasks based on node capability and reputation, replicates data with erasure coding, and synchronizes cluster state with a CRDT-based gossip protocol — all over a custom TCP wire protocol.

> **Status:** Working prototype with verified distributed execution, fault tolerance, and persistence. Not production-ready — see [Limitations](#limitations) for details.

---

## What It Does

You run `zenith-node` on multiple machines. They discover each other, form a cluster, and expose an HTTP API. You submit a compute task to any node. The scheduler picks the best node based on CPU load, available RAM, and reputation score. The task runs on that node, and the result comes back — automatically.

```
$ curl -X POST http://node1:8080/v1/tasks \
    -H "Content-Type: application/json" \
    -d '{"command": "sha256 hello world", "priority": "high"}'

$ curl http://node1:8080/v1/tasks/<id>
{
  "status": { "completed": { "node_id": "..." } },
  "output_text": "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
}
```

The task was submitted to Node 1, executed on Node 3 (which had lower CPU load), and the result was sent back to Node 1 over TCP.

Any node can query the cluster-wide task state:

```
$ curl http://node3:8080/v1/cluster/tasks
{
  "total": 5,
  "active": 0,
  "completed": 5,
  "tasks": [...]
}
```

This works because task state is synchronized across nodes via CRDT gossip — no need to query the origin node.

## Architecture

```
zenith/
├── zenith-core        Core types: NodeId, EventBus, Task, Capability, NodeLoad
├── zenith-net         TCP transport, wire protocol, PeerRegistry, discovery
├── zenith-consensus   Raft: leader election, log replication, persistence
├── zenith-storage     ChunkManager, Reed-Solomon RS(6,3) erasure coding
├── zenith-security    Dev TLS, GridKey (HKDF-SHA256), JWT authentication
├── zenith-system      Metrics, reputation, cluster registry, task queue,
│                      scheduler, tracker, CRDT state view, SQLite store
├── zenith-api         HTTP API (axum): health, tasks, cluster, functions,
│                      chunks, web dashboard
├── zenith-infra       TOML configuration, bootstrap
└── zenith-node        Orchestrator: seed connector, load broadcaster,
                       heartbeat monitor, task dispatcher, task executor,
                       task registry, state gossip, cluster watcher
```

### How a Task Flows

```
curl POST /v1/tasks ──→ API validates + creates Task
  │
  ▼
TaskTracker.track() ──→ SQLite persist + gossip notify
  │
  ▼
TaskQueue (priority heap: Critical > High > Normal > Low)
  │
  ▼
TaskDispatcher (polls every 500ms)
  │
  ▼
TaskScheduler
  ├─ ClusterRegistry: which nodes are alive?
  ├─ CapabilityRequirement: which nodes meet the requirements?
  ├─ ReputationStore: filter out degraded/banned nodes
  └─ NodeLoad: pick the least loaded node
  │
  ▼
If local node ──→ Execute directly via handler
If remote node ──→ TCP WireMessage::TaskAssign ──→ remote node
  │
  ▼
TaskExecutor
  ├─ tokio::spawn + lease timeout (abort if expired)
  ├─ spawn_blocking for CPU-bound functions
  └─ TaskRegistry.execute(function_name, input)
  │
  ▼
Result ──→ generation check (reject zombi results)
  ──→ TCP WireMessage::TaskResultMsg ──→ origin node
  ──→ TaskTracker.record_result() ──→ SQLite persist
  ──→ Reactive gossip ──→ all peers update CRDT view
```

### Wire Protocol

All node-to-node communication uses a custom framed TCP protocol:

```
┌──────────┬─────────┬──────────┬──────────────────┐
│ MAGIC(4) │ VER(1)  │ LEN(4)   │ JSON payload     │
│ "ZNTH"   │ 0x01    │ u32 BE   │ serde serialized │
└──────────┴─────────┴──────────┴──────────────────┘
```

Message types: Handshake, Ping/Pong, RaftConsensus, KeyRequest/Response, ChunkPush, NodeLoadBroadcast, TaskAssign, TaskResultMsg, TaskStateGossip.

### CRDT State Synchronization

Task state is synchronized across all nodes using a generation-aware monotonic CRDT:

```
Merge rules (generation-aware lattice):
  1. Higher generation always wins (retry = new epoch)
  2. Same generation: higher phase wins (Pending < Assigned < Running < Completed)
  3. Same generation + phase: newer timestamp wins (tie-break)

This solves the retry bug: Failed(gen=0) → Pending(gen=1) is accepted
because generation 1 > 0, even though Pending < Failed.
```

## Quick Start

### Prerequisites

- Rust 1.88+
- Docker + Docker Compose (for multi-node testing)

### Single Node

```bash
cargo build --release -p zenith-node

cat > config.toml << 'EOF'
node_name = "my-node"
api_port = 8080
comm_port = 7000
discovery_port = 5005
bind_addr = "127.0.0.1"

[tls]
mode = "disabled"
EOF

./target/release/zenith-node start --config config.toml
```

### 3-Node Docker Cluster

```bash
docker compose up -d
sleep 20
curl http://localhost:9081/v1/cluster | python3 -m json.tool
curl -X POST http://localhost:9081/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{"command": "sha256 hello zenith"}'
open http://localhost:9081/dashboard
```

Port mapping: Node1 = 9081, Node2 = 9082, Node3 = 9083.

## API Reference

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/health` | Node health status |
| `GET` | `/metrics` | System metrics snapshot |
| `GET` | `/dashboard` | Web monitoring dashboard |
| `GET` | `/v1/cluster` | All nodes: capability, CPU/RAM load, alive status |
| `GET` | `/v1/cluster/tasks` | Cluster-wide CRDT task state (queryable from any node) |
| `GET` | `/v1/functions` | Registered compute functions |
| `POST` | `/v1/tasks` | Submit a task |
| `GET` | `/v1/tasks` | List local tasks with status |
| `GET` | `/v1/tasks/{id}` | Task detail: status, result, output_text |
| `POST` | `/v1/chunks` | Upload data chunk (erasure coded + replicated) |
| `GET` | `/v1/chunks/{key}` | Download chunk by content hash |
| `POST` | `/v1/shutdown` | Graceful node shutdown |

### Built-in Functions

| Function | Input | Output | Example |
|----------|-------|--------|---------|
| `ping` | — | `pong` | `{"command": "ping"}` |
| `echo` | any text | same text | `{"command": "echo hello"}` |
| `version` | — | node version string | `{"command": "version"}` |
| `sha256` | any text | hex-encoded hash | `{"command": "sha256 data"}` |
| `len` | any text | byte count | `{"command": "len some text"}` |
| `upcase` | UTF-8 text | uppercased text | `{"command": "upcase hello"}` |
| `sleep` | seconds (1-30) | `slept Ns` | `{"command": "sleep 5"}` |

### Task with Timeout

```bash
curl -X POST http://localhost:9081/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{"command": "sleep 10", "timeout_ms": 2000}'
# Returns: "lease expired after 2000ms" (failed)
```

## Features

### Verified and Working

These features have been tested end-to-end on a 3-node Docker cluster:

- **Distributed task execution** — Task submitted to Node A, executed on Node B, result returned to Node A
- **Task retry on node death** — Node killed mid-execution (`sleep 10`), task automatically re-queued and completed on another node
- **Generation counter (zombi protection)** — Retry increments generation; old-generation results from zombie nodes are rejected
- **Execution lease + abort** — Tasks exceeding their timeout are aborted and return a clean failure
- **CPU-bound protection** — `spawn_blocking` for compute-heavy functions (sha256), preventing Tokio runtime starvation
- **Reactive state gossip** — Task state changes are immediately pushed to all peers via TCP (not waiting for periodic broadcast)
- **CRDT task state view** — Cluster-wide consistent task state, queryable from any node via `/v1/cluster/tasks`
- **SQLite persistence** — Task history survives node restarts; loaded back into memory on startup
- **Capability-aware scheduling** — Scheduler considers CPU cores, RAM, OS, architecture
- **Reputation-filtered scheduling** — Nodes with poor track records get penalized and eventually excluded
- **Load-aware scheduling** — Real CPU/RAM metrics from `/proc/stat` and `/proc/meminfo`, broadcast every 5 seconds
- **Priority queue** — Tasks ordered by Critical > High > Normal > Low
- **Node death detection** — Heartbeat monitor (10s interval, 30s timeout), emits PeerLost events
- **Degraded operation** — Cluster continues operating when nodes go down (2/3 verified)
- **Persistent NodeId** — Written to disk on first boot, same ID after restart
- **Seed peers** — Static peer addresses for Docker/NAT environments; retries on failure
- **Raft consensus** — Leader election, log replication, file-persisted state
- **Grid key distribution** — Leader generates AES-256 key, distributes via Raft, subkeys derived with HKDF-SHA256
- **Erasure coding** — Reed-Solomon RS(6,3): data survives loss of any 3 of 9 shards
- **Web dashboard** — Real-time cluster monitoring with CRDT task view and task dispatch UI
- **Wire protocol versioning** — Range-based version negotiation for forward compatibility

### Implemented but Not End-to-End Verified

- **mTLS** — TLS infrastructure with dev certificate generation. Tested in integration tests, not in Docker cluster.
- **JWT authentication** — Token generation, validation, scope checking, middleware. Not enabled in Docker config.

## Project Stats

```
Language:       Rust
Crates:         9
Source files:   87
Lines of code:  ~15,700
Tests:          214 (all passing)
Clippy:         0 warnings (deny mode)
Docker:         3-node cluster with healthchecks
Functions:      7 built-in
Persistence:    SQLite (WAL mode)
```

## Configuration

```toml
node_name = "zenith-node-1"
api_port = 8080
comm_port = 7000
discovery_port = 5005
bind_addr = "0.0.0.0"
drain_timeout_ms = 3000

seed_peers = ["172.20.0.11:7000", "172.20.0.12:7000"]

# Optional: JWT auth
# jwt_secret = "minimum-32-chars-long-secret-key-here"

[tls]
mode = "disabled"  # "disabled" | "dev" | "files"
```

## Limitations

This is a working prototype, not production software:

- **No task state replication via Raft.** Task state is synchronized via CRDT gossip (eventual consistency), not Raft (strong consistency). If all nodes restart simultaneously, only the origin node recovers its tasks from SQLite.
- **No task chaining or dependencies.** Each task is independent.
- **No data locality.** The scheduler doesn't consider where data chunks are stored when assigning compute tasks.
- **Cluster membership is implicit.** No formal join/leave protocol.
- **No WASM sandbox.** All task functions run as native Rust code. Untrusted code execution requires a WASM sandbox (planned for future).

## Design Decisions (Gemini Cross-Review)

Key architectural decisions were refined through a multi-round cross-review with Google Gemini:

- **Generation counter over monotonic lattice** — Gemini identified that a pure monotonic CRDT (Pending < Assigned < Running < Completed < Failed) breaks retry semantics: `Failed(4) → Pending(0)` would be rejected. Generation counter solves this.
- **Hybrid consistency model** — Raft for rare, critical writes (leader election, key distribution). CRDT gossip for frequent task state updates. Direct TCP for fire-and-forget (results, load broadcast).
- **Reactive push over periodic poll** — State changes are pushed immediately, not batched in 5-second intervals. Periodic broadcast serves as anti-entropy backup.
- **spawn_blocking for CPU-bound** — Gemini caught that `tokio::select!` can't interrupt CPU-bound sync code on async worker threads.
- **Execution lease with abort** — Tasks get a configurable timeout; `tokio::spawn` + `select!` race enables clean cancellation.

## Roadmap

```
✅ Completed:
  At-least-once retry, cross-node execution
  Generation counter, zombi protection
  Execution lease + abort, spawn_blocking
  Reactive gossip + CRDT merge
  SQLite persistence + startup load
  Web dashboard, cluster-wide task view

Planned:
  → GitHub CI/CD (cargo test + clippy + Docker build)
  → Cryptographic fencing (GridKey-derived fence tokens)
  → WASM sandbox (wasmtime epoch interruption)
  → Resource metering (CPU/RAM limits per task)
  → Multi-datacenter support
```

## License

MIT