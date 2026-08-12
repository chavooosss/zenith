# Değişiklik Kaydı (Changelog)

Zenith Grid OS'un tüm önemli değişiklikleri bu dosyada dokümante edilir.

Formatı [Keep a Changelog](https://keepachangelog.com/en/1.0.0/) standardını takip eder ve [Semantic Versioning](https://semver.org/spec/v2.0.0.html) kullanır.

---

## [Yayınlanmadı]

### 🛑 Düzeltilen kritik hatalar

- **Consensus fiilen çalışmıyordu.** Node'lar birbirinin oy hakkı bilgisini
  yalnızca UDP discovery anonsundan öğrenebiliyordu; seed/NAT ile kurulan
  kümelerde bu bilgi hiç ulaşmıyor ve her node diğerlerinin TAMAMINI learner
  sanıyordu. Quorum 1'e düşüyor, lider tek başına commit ediyordu. Yetenek
  bilgisi artık el sıkışmada taşınıyor.
- **Log compaction sonrası tüm log erişilemez hâle geliyordu.** Konumsal
  indeksleme, compaction'ın yarattığı kaymayı hesaba katmıyordu. 1000
  entry'den sonra replikasyon sessizce ölüyor ve commit edilmiş kayıtlar
  kayboluyordu.
- **Raft §5.4.2 ihlali.** Lider, önceki dönemlerden kalan entry'leri kopya
  sayarak commit ediyordu; belirli lider değişimlerinde onaylanmış bir yazma
  geri alınabilirdi. Artık yalnızca kendi döneminden entry'ler sayılarak
  commit ediliyor + liderlik no-op'u eklendi.
- **gRPC gateway gelen çağrılarda kimlik doğrulamıyordu.** Backend'lere admin
  yetkisiyle bağlandığından, porta erişen herkes cluster'da tam yetkiliydi.

### ✨ Eklendi

- **InstallSnapshot (Raft §7)** — compaction sonrası çok geride kalan node
  artık durum fotoğrafıyla yetişebiliyor. Öncesinde kalıcı olarak küme
  dışında kalıyordu.
- **Voter / learner ayrımı** — Raft 3-7 üye için tasarlanmıştır; her node'un
  oy kullanması büyük kümelerde seçimi imkânsızlaştırıyordu. `raft_voter`
  ayarıyla oy kullananlar sınırlanabiliyor, geri kalanlar replikasyon alan
  learner oluyor.
- **Ölçek testi düzeneği** (`scripts/scale-test.ps1`) — N node çalıştırıp
  lider seçim süresi, kararlılık, yakınsama, yazma gecikmesi ve mesaj
  trafiğini ölçer.
- **Yapay ağ gecikmesi enjeksiyonu** (`simulated_latency_ms`) — tek makinede
  ağ gecikmesi olmadığından ölçek hipotezi test edilemiyordu.
- **Wire mesaj sayaçları** — `/metrics` üzerinden gönderilen/alınan çerçeve
  ve bayt sayısı.
- **Windows laboratuvar betiği** (`scripts/windows-lab.ps1`) — güvenlik
  duvarı teşhisi ve kural yönetimi.

### 🔧 Değiştirildi

- **Açık çekirdek ayrımı kaldırıldı.** `enterprise/` klasörü proprietary
  olarak işaretliydi ama Apache lisanslı crate'ler ona zorunlu bağımlıydı —
  "Community Edition" tek başına derlenemiyordu. Modüller
  `crates/zenith-enterprise` altına taşındı, tek lisans.
- **Benchmark iddiaları ölçülene göre düzeltildi.** "KV put 7.19M ops/sec"
  aynı anahtara yazılarak ölçülmüştü; "Raft Log append" bellek içi bir `Vec`
  push'uydu, consensus değil. İkisi de yanıltıcı etiketlerinden arındırıldı.
- AppendEntries mesajlarına sayı (64) ve bayt (4 MiB) sınırı.
- Başlangıç admin token'ı `/tmp` yerine veri dizinine yazılıyor (Windows'ta
  `/tmp` yok) ve Unix'te 0600 ile kısıtlanıyor.

### 📊 Ölçüm

Tek makine, 8 sn gözlem, lider seçim turu sayısı (1 = kararlı):

| Yapay gecikme | Node | Herkes oy kullanıyor | Yalnızca 5 oy kullanıyor |
|---|---|---|---|
| 0 ms   | 10 | 1 | — |
| 200 ms | 20 | 6–7 | — |
| 300 ms | 10 | 6 | 3 |
| 300 ms | 20 | 12–14 | 4 |

Not: bu gecikme enjeksiyonudur, ağ simülasyonu değil — paket kaybı, jitter
ve bant genişliği sınırı modellenmez.

---

## [0.1.0] - 2026-07-08

### 🎉 İlk Sürüm (Initial Release)

Zenith Grid OS'un ilk sürüm etiketi. (Depo bu tarihte henüz halka açık değildi.)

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
- 18 built-in function (ping, echo, sha256, upcase, calc, sysinfo, vb.) + exec (varsayılan kapalı)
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
