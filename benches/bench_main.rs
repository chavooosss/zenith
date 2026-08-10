//! Zenith Grid OS — performans benchmark'ları.
//!
//! Çalıştırma: `cargo run --release -p zenith-bench`
//!
//! Ölçülen bileşenler:
//! - Erasure coding (encode/decode)
//! - Hash ring (lookup throughput)
//! - KV store (put/get throughput)
//! - Predictive scheduler (forecast)
//! - Raft log (append throughput)
//! - Task queue (push/pop throughput)

use std::time::{Duration, Instant};

fn main() {
    println!("═══════════════════════════════════════════════════");
    println!("  Zenith Grid OS — Performance Benchmarks");
    println!("═══════════════════════════════════════════════════");
    println!();

    bench_erasure_coding();
    bench_hash_ring();
    bench_kv_store();
    bench_predictive_scheduler();
    bench_raft_log();
    bench_task_queue();

    println!("═══════════════════════════════════════════════════");
    println!("  Benchmarks complete!");
    println!("═══════════════════════════════════════════════════");
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

struct BenchResult {
    name: String,
    iterations: u64,
    total: Duration,
}

impl BenchResult {
    fn print(&self) {
        let per_op = self.total.as_nanos() as f64 / self.iterations as f64;
        let ops_sec = if per_op > 0.0 {
            1_000_000_000.0 / per_op
        } else {
            0.0
        };

        let per_op_str = if per_op < 1_000.0 {
            format!("{per_op:.0}ns")
        } else if per_op < 1_000_000.0 {
            format!("{:.1}µs", per_op / 1_000.0)
        } else {
            format!("{:.2}ms", per_op / 1_000_000.0)
        };

        let ops_str = if ops_sec > 1_000_000.0 {
            format!("{:.2}M ops/sec", ops_sec / 1_000_000.0)
        } else if ops_sec > 1_000.0 {
            format!("{:.0}K ops/sec", ops_sec / 1_000.0)
        } else {
            format!("{ops_sec:.0} ops/sec")
        };

        println!("  {:<36} {:>12} {:>16}", self.name, per_op_str, ops_str);
    }
}

fn bench<F: FnMut()>(name: &str, iterations: u64, mut f: F) -> BenchResult {
    // Warmup.
    for _ in 0..iterations.min(100) {
        f();
    }

    let start = Instant::now();
    for _ in 0..iterations {
        f();
    }
    let total = start.elapsed();

    let result = BenchResult {
        name: name.to_string(),
        iterations,
        total,
    };
    result.print();
    result
}

fn bench_with_latencies<F: FnMut()>(name: &str, iterations: u64, mut f: F) {
    // Warmup.
    for _ in 0..iterations.min(100) {
        f();
    }

    let mut latencies = Vec::with_capacity(iterations as usize);
    for _ in 0..iterations {
        let start = Instant::now();
        f();
        latencies.push(start.elapsed());
    }

    latencies.sort();
    let p50 = latencies[latencies.len() / 2];
    let p95 = latencies[latencies.len() * 95 / 100];
    let p99 = latencies[latencies.len() * 99 / 100];

    let fmt = |d: Duration| -> String {
        let ns = d.as_nanos();
        if ns < 1_000 {
            format!("{ns}ns")
        } else if ns < 1_000_000 {
            format!("{:.1}µs", ns as f64 / 1_000.0)
        } else {
            format!("{:.2}ms", ns as f64 / 1_000_000.0)
        }
    };

    println!(
        "  {:<36} p50={:<10} p95={:<10} p99={:<10}",
        name,
        fmt(p50),
        fmt(p95),
        fmt(p99)
    );
}

// ---------------------------------------------------------------------------
// Erasure Coding
// ---------------------------------------------------------------------------

fn bench_erasure_coding() {
    println!("─── Erasure Coding (Reed-Solomon 6+3) ───────────");

    let data_1kb = vec![0xABu8; 1024];
    let data_64kb = vec![0xCDu8; 65536];
    let data_1mb = vec![0xEFu8; 1024 * 1024];

    // Encode
    bench("encode 1KB", 10_000, || {
        let _ = zenith_storage::erasure::encode(&data_1kb).unwrap();
    });

    bench("encode 64KB", 1_000, || {
        let _ = zenith_storage::erasure::encode(&data_64kb).unwrap();
    });

    bench("encode 1MB", 100, || {
        let _ = zenith_storage::erasure::encode(&data_1mb).unwrap();
    });

    // Decode (with 2 missing shards)
    let encoded = zenith_storage::erasure::encode(&data_64kb).unwrap();
    let mut decode_shards: Vec<Option<bytes::Bytes>> =
        encoded.shards.iter().map(|s| Some(s.clone())).collect();
    decode_shards[0] = None;
    decode_shards[3] = None;
    let original_size = encoded.original_size;
    let shard_size = encoded.shard_size;

    // NOT: clone ölçüm dışında tutulur — aksi hâlde 9 shard kopyalama maliyeti
    // decode süresine karışır ve sonuç kötümser çıkar.
    bench("decode 64KB (2 missing)", 1_000, || {
        let s = std::hint::black_box(decode_shards.clone());
        let _ = zenith_storage::erasure::decode(s, original_size, shard_size);
    });

    println!();
}

// ---------------------------------------------------------------------------
// Hash Ring
// ---------------------------------------------------------------------------

fn bench_hash_ring() {
    println!("─── Consistent Hash Ring ────────────────────────");

    let mut ring = zenith_system::HashRing::new();
    for _ in 0..10 {
        ring.add_node(zenith_core::NodeId::new());
    }

    let keys: Vec<String> = (0..1000).map(|i| format!("key-{i}")).collect();
    let mut idx = 0;

    bench("lookup (10 nodes)", 100_000, || {
        let _ = ring.lookup(&keys[idx % keys.len()]);
        idx += 1;
    });

    idx = 0;
    bench("lookup_n(3) (10 nodes)", 50_000, || {
        let _ = ring.lookup_n(&keys[idx % keys.len()], 3);
        idx += 1;
    });

    // Add/remove churn
    bench("add_node + remove_node", 1_000, || {
        let node = zenith_core::NodeId::new();
        ring.add_node(node);
        ring.remove_node(node);
    });

    println!();
}

// ---------------------------------------------------------------------------
// KV Store
// ---------------------------------------------------------------------------

fn bench_kv_store() {
    println!("─── KV Store ───────────────────────────────────");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let store = zenith_system::KvStore::new();

    // PUT
    let iterations = 50_000u64;
    let start = Instant::now();
    rt.block_on(async {
        for i in 0..iterations {
            store
                .apply(
                    &zenith_system::KvCommand::Put {
                        key: format!("bench-key-{i}"),
                        value: b"bench-value".to_vec(),
                    },
                    0,
                )
                .await;
        }
    });
    let total = start.elapsed();
    (BenchResult {
        name: "kv put (in-memory, no raft)".into(),
        iterations,
        total,
    })
    .print();

    // Pre-populate
    rt.block_on(async {
        for i in 0..1000 {
            store
                .apply(
                    &zenith_system::KvCommand::Put {
                        key: format!("key-{i}"),
                        value: format!("value-{i}").into_bytes(),
                    },
                    i as u64,
                )
                .await;
        }
    });

    // GET
    let start = Instant::now();
    rt.block_on(async {
        for i in 0..iterations {
            let _ = store.get(&format!("key-{}", i % 1000)).await;
        }
    });
    let total = start.elapsed();
    (BenchResult {
        name: "kv get (in-memory, no raft)".into(),
        iterations,
        total,
    })
    .print();

    // LIST with prefix
    let list_iters = 1_000u64;
    let start = Instant::now();
    rt.block_on(async {
        for _ in 0..list_iters {
            let _ = store.list(Some("key-")).await;
        }
    });
    let total = start.elapsed();
    (BenchResult {
        name: "kv list (prefix, 1000 keys)".into(),
        iterations: list_iters,
        total,
    })
    .print();

    println!();
}

// ---------------------------------------------------------------------------
// Predictive Scheduler
// ---------------------------------------------------------------------------

fn bench_predictive_scheduler() {
    println!("─── Predictive Scheduler (AI) ──────────────────");

    let mut scheduler = zenith_system::PredictiveScheduler::new();
    let nodes: Vec<zenith_core::NodeId> = (0..10).map(|_| zenith_core::NodeId::new()).collect();

    // Fill with 100 samples per node.
    for &node in &nodes {
        for i in 0..100 {
            scheduler.record_metrics(
                node,
                zenith_system::MetricSample {
                    cpu_percent: 30.0 + (i as f64 * 0.5),
                    ram_used_mb: 2048.0,
                    active_tasks: 5,
                    net_io_bps: 1_000_000.0,
                    timestamp: std::time::Instant::now(),
                },
            );
        }
    }

    bench("forecast_all (10 nodes)", 10_000, || {
        let _ = scheduler.forecast_all();
    });

    bench("select_best_node (10 candidates)", 10_000, || {
        let _ = scheduler.select_best_node(&nodes);
    });

    bench("record_metrics", 100_000, || {
        scheduler.record_metrics(
            nodes[0],
            zenith_system::MetricSample {
                cpu_percent: 45.0,
                ram_used_mb: 2048.0,
                active_tasks: 3,
                net_io_bps: 500_000.0,
                timestamp: std::time::Instant::now(),
            },
        );
    });

    println!();
}

// ---------------------------------------------------------------------------
// Raft Log
// ---------------------------------------------------------------------------

fn bench_raft_log() {
    println!("─── Raft Log (BELLEK İÇİ — disk/ağ/consensus YOK) ─");

    let mut log = zenith_consensus::RaftLog::new();

    bench("log append (in-memory only)", 100_000, || {
        log.append(log.last_index() / 100 + 1, b"bench-command".to_vec());
    });

    bench_with_latencies("log append latency (in-memory)", 10_000, || {
        log.append(log.last_index() / 100 + 1, b"bench-command".to_vec());
    });

    println!();
}

// ---------------------------------------------------------------------------
// Task Queue
// ---------------------------------------------------------------------------

fn bench_task_queue() {
    println!("─── Task Queue ─────────────────────────────────");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let queue = zenith_system::TaskQueue::new();
    let iterations = 50_000u64;

    // Push
    let start = Instant::now();
    rt.block_on(async {
        for _ in 0..iterations {
            let task = zenith_core::Task::new(
                zenith_core::NodeId::new(),
                b"ping".to_vec(),
                "bench",
                zenith_core::TaskPriority::Normal,
            );
            queue.push(task).await;
        }
    });
    let total = start.elapsed();
    (BenchResult {
        name: "task queue push".into(),
        iterations,
        total,
    })
    .print();

    // Pop
    let start = Instant::now();
    rt.block_on(async {
        for _ in 0..iterations {
            let _ = queue.pop().await;
        }
    });
    let total = start.elapsed();
    (BenchResult {
        name: "task queue pop".into(),
        iterations,
        total,
    })
    .print();

    println!();
}
