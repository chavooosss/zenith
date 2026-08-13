---
title: "I Built a Distributed Computing Platform from Scratch in Rust — Here's What I Learned"
published: false
description: "28,000 lines of Rust, 426 tests, Raft consensus, NAT traversal, AI scheduling, WASM sandbox — all on a laptop with 4GB RAM."
tags: rust, distributed-systems, programming, opensource
cover_image: 
---

# I Built a Distributed Computing Platform from Scratch in Rust — Here's What I Learned

What if any device — your home PC, a cloud VM, even a phone — could join a single unified compute grid? No port forwarding, no static IPs, no cloud vendor lock-in. Just raw compute, merged into one.

That's **Zenith Grid OS**: a peer-to-peer distributed computing platform I built from scratch in Rust. No frameworks, no shortcuts. 28,000 lines of Rust across 10 crates, 263 tests, and benchmarks showing 19.49M Raft log appends per second.

Oh, and I built it on a laptop with 4GB of RAM.

## Why I Built This

I wanted to understand distributed systems — *really* understand them. Not by reading papers, but by implementing every layer myself:

- **Consensus**: How does a cluster agree on who's in charge?
- **Replication**: How do you store data across machines and survive failures?
- **Scheduling**: How do you decide *where* to run a task?
- **Security**: How do you trust code from strangers?
- **Networking**: What if machines are behind NATs?

Most tutorials stop at "here's how Raft works in theory." I wanted to go from `cargo init` to a working 3-node cluster running tasks over encrypted connections.

## The Architecture

Zenith is split into 10 Rust crates, each with a single responsibility:

```
zenith-node          Orchestrator, CLI, REPL
zenith-api           Axum REST API, JWT auth, rate limiting
zenith-net           TCP/mTLS, MessagePack framing, NAT traversal
zenith-consensus     Raft leader election, log replication, snapshots
zenith-system        Scheduler, KV store, hash ring, failure detector
zenith-storage       Chunk store, Reed-Solomon erasure coding
zenith-security      Grid keys (HKDF), mTLS, cryptographic fencing
zenith-core          Task model, NodeId, events, capabilities
zenith-infra         TOML config, logging
zenith-cli           Command-line interface
```

Everything talks over TCP with MessagePack serialization (5-10x smaller than JSON on the wire). Peers discover each other via UDP broadcast on LAN, or through seed peers over the internet.

## The Hard Parts

### 1. Raft Consensus — Harder Than It Looks

Implementing Raft from the paper sounds straightforward. It's not.

The paper describes the happy path well. But what about:
- What happens when a node restarts mid-election?
- How do you handle log divergence after a network partition heals?
- When do you compact the log, and how do you send snapshots to slow followers?

My implementation supports leader election with PreVote, log replication, batch proposals, snapshot + chunked snapshot transfer, log compaction (auto-triggered after 1000 entries), and persistent state (term, vote and log are fsync'd to an append-only file). The key insight: **test the edge cases obsessively**.

And even then, obsessive unit testing is not enough. My compaction tests called the compaction function *directly* — they proved the function worked but never exercised the trigger. In a real 3-node cluster, compaction turned out to never run at all: a violation of Raft §5.3 (truncating log entries that merely overlapped instead of genuinely conflicting) made every duplicate `AppendEntries` rewrite the whole log file, replication crawled at ~19 entries/sec instead of ~640, commit stalled, and the trigger never fired. Only running real nodes found it.

### 2. Erasure Coding — Better Than Simple Replication

Most distributed systems replicate data 3x. That's 200% storage overhead. Zenith uses Reed-Solomon erasure coding — RS(6,3): 6 data + 3 parity shards. You can lose *any 3 of 9 shards* and still recover the original data, with 50% overhead.

The tricky part is getting the shard size alignment right. Reed-Solomon requires all shards to be equal size, so you need to pad the last data shard. I hit a subtle bug early on where the padding wasn't being stripped on decode, corrupting files by a few trailing bytes. A good test suite caught it.

**Benchmark**: Encode 1KB in 4.7µs (213K ops/sec), decode 64KB with 2 missing shards in 117µs.

### 3. NAT Traversal — The "Zero Config" Dream

This is where Zenith gets interesting. Most P2P systems require port forwarding or a relay server. Zenith implements:

1. **STUN binding** — discover your public IP:port
2. **Rendezvous server** — seed peers coordinate endpoint exchange  
3. **UDP hole punching** — both peers simultaneously send UDP packets to punch through NAT tables

The result: a node behind a home router can join the global mesh without any configuration. No static IPs, no port forwarding rules.

I classified NAT types (Full Cone, Restricted, Symmetric) to predict hole-punch success rates. Symmetric NATs are the hardest — they assign different external ports per destination, making hole punching unreliable. For those cases, a relay fallback would be needed (future work).

### 4. AI Predictive Scheduler — Scheduling Before the Task Arrives

Traditional schedulers pick the least-loaded node *right now*. But what if a node is idle now but about to spike? Zenith's predictive scheduler uses Holt's double exponential smoothing to forecast each node's load 5 minutes ahead.

The algorithm tracks two components:
- **Level** (α=0.3): where the metric is now
- **Trend** (β=0.1): which direction it's heading

When a task needs scheduling, Zenith picks the node with the lowest *predicted* load, not the lowest *current* load. If data needs to move, it's pre-positioned via erasure-coded chunks *before the task arrives*.

I chose exponential smoothing over heavier ML approaches (ONNX, etc.) deliberately. It runs in 23µs for 10 nodes — fast enough for real-time decisions without GPU overhead. The metric recording itself is nearly free at 21.69M records/sec.

### 5. WASM Sandbox — Running Untrusted Code Safely

Zenith can execute arbitrary WebAssembly modules submitted by users. Each WASM task runs inside wasmtime with:
- CPU time limit (10 seconds via epoch interruption)
- Memory cap (64MB via StoreLimits)
- No filesystem access
- No network access
- Only stdin/stdout via WASI preview1

The sandbox runs on `spawn_blocking` to avoid starving the async runtime. If a WASM module tries to infinite-loop, the epoch interrupt kills it cleanly.

### 6. Cryptographic Fencing — Preventing Stale Writes

Here's a subtle distributed systems bug: Node A is assigned a task, gets slow, times out. The scheduler reassigns to Node B. Node B completes it. Then Node A wakes up and overwrites the result.

Zenith prevents this with cryptographic fence tokens. Each task assignment includes an HKDF-derived token tied to the task ID and generation number. When a result comes back, the fence token must match. Stale executors with old-generation tokens get rejected.

## The Benchmark Numbers — and What They Don't Mean

These are **single-process, in-memory microbenchmarks of isolated components**.
No disk, no network, no consensus. Measured on an Intel i3-1005G1 with 4GB RAM:

| Component | Operation | Throughput |
|---|---|---|
| Hash Ring | lookup | **6.13M ops/sec** |
| KV Store | get (in-memory) | **3.98M ops/sec** |
| AI Scheduler | forecast | **42K ops/sec** |
| Task Queue | push | **826K ops/sec** |
| Erasure Coding | encode 1KB | **213K ops/sec** |

Two numbers I published earlier are gone from this table, and that's the more
interesting story.

**"Raft log append: 19.49M ops/sec, p99 280ns"** measured a `Vec` push. No
persistence, no network, no quorum — nothing that makes a consensus write a
consensus write. I had used it to claim "consensus is never the bottleneck",
which is exactly backwards: the benchmark never touched consensus.

**"KV store put: 2.77M ops/sec"** wrote the *same key* 50,000 times. That
benchmarks overwriting one hash-map slot, not insert throughput. Corrected,
it's roughly 4× slower.

Both are still measured, now under labels that say what they actually are.
A fast number that measures the wrong thing is worse than no number: it makes
you stop looking exactly where the real cost is.

Cluster behaviour is measured separately, with real nodes and injected network
latency — that's where the interesting limits show up (see the scale-testing
section in the repo).

## What I'd Do Differently

**Start with property-based testing.** I wrote traditional unit tests, which are fine, but property tests (like `proptest` or `quickcheck`) would have caught edge cases faster — especially in the Raft and erasure coding modules.

**Use `tracing` from day one.** I started with `println!` debugging and migrated to the `tracing` crate later. Structured logging with span context is invaluable for debugging distributed systems. Should have used it from the start.

**Design the wire protocol first.** I started with JSON and switched to MessagePack later, which required changing enum serialization strategy (internally tagged → externally tagged). Designing the protocol upfront would have saved a refactor.

## What's Next

- **Android support**, so your phone can join the mesh (Linux and Windows both work today)
- **K8s operator**: Deploy Zenith clusters with `kubectl`
- **ONNX runtime**: Replace exponential smoothing with learned models for scheduling
- **Relay fallback**: For symmetric NATs that resist hole punching

## Try It

```bash
git clone https://github.com/chavooosss/zenith.git
cd zenith

# Run all 426 tests
cargo test --workspace

# Run benchmarks
cargo run --release -p zenith-bench

# Start a 3-node Docker cluster
docker compose up -d
sleep 45
./scripts/smoke-cluster.sh    # 12/12 tests
./scripts/demo.sh             # Interactive demo
```

The entire codebase is MIT licensed. If you're interested in distributed systems, Rust, or both — PRs and issues are welcome.

**GitHub**: [github.com/chavooosss/zenith](https://github.com/chavooosss/zenith)

---

*Built from scratch in Rust. No frameworks, no shortcuts — pure distributed systems engineering.*