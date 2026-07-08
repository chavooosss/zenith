# Değişiklik Kaydı (Changelog)

Zenith Grid OS'un tüm önemli değişiklikleri bu dosyada dokümante edilir.

Formatı [Keep a Changelog](https://keepachangelog.com/en/1.0.0/) standardını takip eder ve [Semantic Versioning](https://semver.org/spec/v2.0.0.html) kullanır.

---

## [0.1.0] - 2026-07-08

### 🎉 İlk Sürüm (Initial Release)

Zenith Grid OS Community Edition ilk kez halka açık olarak yayınlandı!

### ✨ Eklendi (Added)

#### Konsensüs & Replikasyon
- Custom Raft consensus engine (leader election, log replication, heartbeats)
- Snapshot + log compaction (auto-trigger threshold sonrası)
- Persistent Raft state (term, vote, log full-cluster restart'a dayanıyor)
- KV delete operations Raft'ta replicated
- KV writes any node'dan, followers leader'a forward eder

#### Ağ (Networking)
- QUIC transport (UDP, TLS 1.3 şifreli) veya TCP+MessagePack
- Real mTLS: grid-secret-derived CA (HKDF → Ed25519)
- RFC 5389 STUN public-address discovery + NAT traversal
- HMAC-authenticated UDP discovery (roster güvenliği)
- Persistent outbound connections per peer
- Gossip v2 anti-entropy (SHA-256 digest sync)
- Phi accrual failure detection (adaptive, seconds)
- Dead node cleanup (2 dakika sonra stale entries silinir)

#### Görev Yürütme (Task Execution)
- 20+ built-in function (ping, echo, sha256, upcase, calc, sysinfo, vb.)
- Custom function registration at runtime
- Pipeline execution (chained, max 10 steps)
- WASM sandbox via wasmtime (cranelift JIT, epoch interruption, 64MB memory cap)
- Cryptographic fence tokens (stale writes'tan koruma)

#### Depolama (Storage)
- Content-addressed chunk store (SHA-256 keyed)
- Reed-Solomon RS(6,3) erasure coding (6 data + 3 parity shards)
- Automatic shard replication to peers
- Download gathers shards locally or from peers, decodes, SHA-256 verify
- File upload up to 100MB
- File metadata Raft'ta replicated

#### Dağıtık Sistemler (Distributed Systems)
- Distributed KV store (Raft replicated, 1MB value limit)
- Consistent hashing for shard placement (150 virtual nodes)
- Dynamic cluster membership (join/leave/rejoin without restart)
- Graceful drain on shutdown

#### Güvenlik (Security)
- JWT authentication (scope-based: viewer/operator/admin)
- Token generation endpoint (`POST /v1/auth/token`)
- Per-IP token bucket rate limiting (1000 burst, 200 req/sec)
- HKDF grid key derivation for per-task fence tokens
- mTLS node-to-node
- RBAC: Admin / Operator / Viewer roles
- Audit logging (REST API, persistent)

#### Yapay Zeka & Tahmin (AI & Prediction)
- Metrics ring buffer (360 samples — 1 saat @ 10s intervals)
- Holt's double exponential smoothing (α=0.3, β=0.1)
- 5-minute load forecasting per node
- Task placement by predicted load (confidence ≥ 0.3 ~ 90s veri)

#### Deployment
- Docker Compose: 3-node cluster with health checks + volume persistence
- Kubernetes Helm chart: StatefulSet, headless service, auto seed_peers
- ARM64 cross-compilation support
- Dockerfile + single binary release

#### SDK & CLI
- REST API (Axum-based, 14+ endpoints)
- gRPC gateway (round-robin load balancing)
- Command-line interface (`zenith` command)
- Zero-dependency Python SDK (urllib only)

#### Dokümantasyon
- Comprehensive README.md (özellikler, mimari, API, benchmark)
- README.tr.md (Türkçe versiyonu)
- Crate-by-crate architecture diagram
- 60-second killer demo (`killer-demo.sh`)
- Docker + Kubernetes setup guides
- Python SDK documentation

#### Test & Quality
- 349 unit & integration tests
- Clippy clean (zero warnings)
- End-to-end killer demo verified
- Physical multi-machine tests (2 laptop over WiFi, QUIC+mTLS)
- Docker 3-node cluster smoke tests
- Chaos testing (rapid node restart)

### 🔬 Test Sonuçları (Verified Results)

#### Docker Cluster (3 nodes)
- ✅ Leader election works
- ✅ KV replication (write node 1, read node 2/3)
- ✅ File upload → shards → download

#### 2 Fiziksel Laptop (WiFi, Gerçek Hardware)
- ✅ QUIC + mTLS connection
- ✅ File upload → erasure-coded to peer → download
- ✅ Distributed task execution
- ✅ Phi failure detection (zero false positives)
- ✅ Fault tolerance (kill node, other keeps serving)
- ✅ Node rejoin (no election livelock)
- ✅ mTLS validation (wrong grid secret rejected)
- ✅ Raft PreVote (no term inflation on quorum loss)

### 📊 Benchmark Sonuçları

**Intel i7-13620H · 16GB RAM**

| Bileşen | İşlem | Throughput | Latency |
|---------|-------|-----------|---------|
| Hash Ring | lookup (10 nodes) | 13.65M ops/sec | 73ns |
| KV Store | get (1000 keys) | 13.64M ops/sec | 73ns |
| Raft Log | append | 27.14M ops/sec | p99=74ns |
| Predictive Scheduler | forecast | 86K ops/sec | 11.7µs |
| Erasure Coding | encode 64KB | 16K ops/sec | 61.5µs |
| Erasure Coding | decode 64KB (2 missing) | 32K ops/sec | 31.6µs |

### 🤝 Lisans

- **Community Edition**: Apache 2.0 (tüm `crates/` ve root)
- **Enterprise Edition**: Commercial (yalnızca `enterprise/`)

### 🚧 Bilinen Sınırlamalar (Known Limitations)

- Cross-NAT hole punching (separate NATs) hala in progress
- GPU resource sharing planned for future release
- Public source code security audit henüz yapılmamış

---

## Roadmap

Geleceğe bakış — aşağıdakiler yapılacak:

- [ ] GPU resource sharing across nodes
- [ ] Public source release (security audit sonrası)
- [ ] Academic paper on distributed resource aggregation
- [ ] Cross-NAT hole punching (completed)
- [ ] Web dashboard for monitoring
- [ ] LDAP / SSO / SAML authentication

---

*Başlangıç tarihi: Temmuz 2026 · Solo proje, 1.5 yıl geliştirme*
