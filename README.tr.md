# Zenith Grid OS

Rust ile sıfırdan yazılmış dağıtık hesaplama platformu. Zenith, farklı cihazların CPU, RAM ve depolama kaynaklarını birleştirerek tek bir birleşik grid oluşturur — bir **dağıtık dijital organizma**.

**277 test · 11 crate · ~30.000 satır Rust · 19 yerleşik fonksiyon · clippy temiz**

---

## Zenith Nedir?

Zenith, herhangi bir makine koleksiyonunu — bulut sunucuları, ev bilgisayarları, Raspberry Pi'ler — birleşik bir hesaplama grid'ine dönüştüren eşler arası (P2P) dağıtık hesaplama platformudur. Node'lar birbirini otomatik keşfeder, Raft konsensüs ile lider seçer ve görevleri gerçek zamanlı yetenek ve tahminli gelecek yüke göre dağıtır.

### Zenith'i Benzersiz Yapan Özellikler

- **Sıfır Konfigürasyon Mesh Ağı** — STUN/UDP hole punching ile NAT traversal. Ev modeminin arkasındaki node'lar port yönlendirme olmadan global mesh'e katılır.
- **Yapay Zeka Destekli Zamanlama** — Holt'un çift üstel düzleştirme algoritması ile node yükünü 5 dakika önceden tahmin eder. Veri, görev gelmeden *önce* hedef node'a kaydırılır.
- **WASM Sandbox** — Güvenilmeyen iş yükleri wasmtime içinde CPU zaman limiti (10s) ve bellek sınırı (64MB) ile çalışır. Dosya sistemi ve ağ erişimi yok.
- **Erasure Coding** — Reed-Solomon 5+4 kodlama. 9 parçadan 4'ünü kaybedin, yine de tam veriyi kurtarın.
- **Kriptografik Çitler** — HKDF türetilmiş fence token'ları, lider değişikliğinden sonra eski executor'ların sonuçları üzerine yazmasını engeller.

### Gelecek Vizyon

Zenith şu anda Linux üzerinde çalışmaktadır. İlerleyen fazlarda **Windows** ve **Android** desteği eklenerek tam çapraz platform (cross-platform) mesh ağı kurulacaktır. Ev bilgisayarı + telefon + sunucu = tek birleşik grid.

---

## Mimari

```
┌──────────────────────────────────────────────────────┐
│                    zenith-node                       │
│           Orkestratör · CLI · REPL                   │
├──────────┬──────────┬──────────┬─────────────────────┤
│zenith-api│zenith-net│ zenith-  │   zenith-system     │
│  Axum    │  TCP/TLS │consensus │                     │
│  REST    │  mTLS    │  Raft    │ Zamanlayıcı · KV    │
│  JWT     │  MsgPack │  Lider   │ HashRing · Phi      │
│  Rate    │  NAT     │  Log     │ İtibar Sistemi      │
│  Limit   │  Havuz   │  Anlık   │ Tahminlemeli YZ     │
├──────────┴──────────┴──────────┴─────────────────────┤
│  zenith-core     │  zenith-security  │ zenith-storage │
│  Görev · Olay    │  GridKey · mTLS   │ Chunk · EC     │
│  NodeId · Ytnk   │  HKDF · Çitler   │ Reed-Solomon   │
├──────────────────┴───────────────────┴────────────────┤
│                    zenith-infra                       │
│              Yapılandırma · TOML · Loglama            │
└───────────────────────────────────────────────────────┘
```

### Crate Haritası

| Crate | Amaç |
|---|---|
| `zenith-core` | Görev modeli, NodeId, olaylar, yetenek sistemi |
| `zenith-consensus` | Raft lider seçimi, log replikasyonu, anlık görüntüler |
| `zenith-net` | TCP/mTLS taşıma, MessagePack çerçeveleme, UDP keşif, NAT traversal, bağlantı havuzu |
| `zenith-security` | Grid anahtar türetme (HKDF), mTLS sertifikaları, kriptografik çitler |
| `zenith-storage` | Chunk deposu, Reed-Solomon erasure coding, replikasyon |
| `zenith-system` | Küme kaydı, zamanlayıcı, KV deposu, hash ring, phi dedektörü, tahminlemeli YZ |
| `zenith-api` | Axum REST API, JWT kimlik doğrulama, hız sınırlama |
| `zenith-node` | Orkestratör, WASM sandbox, görev yürütücü, REPL |
| `zenith-infra` | TOML yapılandırma, loglama kurulumu |
| `zenith-cli` | Komut satırı arayüzü |

---

## Özellikler

### Konsensüs ve Replikasyon
- Lider seçimi, log replikasyonu ve kalp atışı ile Raft konsensüs
- Yüksek verimli komut işleme için toplu teklif (batch propose)
- Anlık görüntü + log sıkıştırma (1000 girişten sonra otomatik tetiklenir)
- SQLite ile kalıcı Raft durumu

### Ağ İletişimi
- MessagePack tel protokolü ile TCP taşıma (JSON'a göre ~5-10x bant genişliği tasarrufu)
- mTLS karşılıklı kimlik doğrulama (geliştirme modunda otomatik sertifika)
- UDP eş keşfi (LAN yayını)
- NAT traversal: STUN bağlama, buluşma sunucusu, UDP hole punching
- Semafor tabanlı geri basınç ile bağlantı havuzu
- Gossip v2 anti-entropi (Merkle özet senkronizasyonu)

### Görev Yürütme
- 11 yerleşik fonksiyon: `ping`, `echo`, `sha256`, `upcase`, `env`, `b64enc`, `b64dec`, `wordcount`, `rev`, `timestamp`, `wasm`
- Çalışma zamanında özel fonksiyon kaydı
- Pipeline yürütme (zincirleme fonksiyon bileşimi)
- wasmtime ile WASM sandbox (cranelift JIT, epoch kesintisi)
- Kriptografik fence token'ları eski yazmaları engeller

### Depolama
- İçerik adresli chunk deposu (SHA-256 anahtarlı)
- Reed-Solomon erasure coding (5 veri + 4 parite parçası)
- Eşlere otomatik replikasyon
- Dosya transfer protokolü (chunk gönder/al)

### Dağıtık Sistemler
- WATCH (değişiklik aboneliği) ile dağıtık KV deposu
- Tutarlı karma (150 sanal düğüm, minimum bozulma)
- Phi birikimli arıza dedektörü (uyarlanabilir, CDF tabanlı)
- Checkout/checkin ve geri basınç ile bağlantı havuzu
- Dinamik küme üyeliği (yeniden başlatmadan katıl/ayrıl)
- Kapanışta zarif boşaltma (graceful drain)

### Güvenlik
- Kapsam tabanlı yetkilendirme ile JWT kimlik doğrulama
- IP başına token bucket hız sınırlama (100 patlama, 10/sn yenileme)
- Görev başına fence token'lar için HKDF grid anahtar türetme
- Tüm node-to-node iletişim için mTLS

### Yapay Zeka ve Tahmin
- Metrik halka tamponu (360 örnek, 10sn aralıkla 1 saat)
- Holt'un çift üstel düzleştirmesi (α=0.3, β=0.1)
- Node başına 5 dakikalık yük tahmini
- Tahminli yüke dayalı proaktif veri yerleşimi

---

## Hızlı Başlangıç

### Tek Node

```bash
cargo build --release
./target/release/zenith-node --config config/node.toml
```

### 3 Node'lu Docker Kümesi

```bash
docker compose up --build
```

Kümeyi doğrula:

```bash
# Sağlık kontrolü
curl http://localhost:3001/health

# Görev gönder
curl -X POST http://localhost:3001/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{"function":"ping","input":""}'

# KV deposu
curl -X PUT http://localhost:3001/v1/kv/merhaba -d 'dünya'
curl http://localhost:3001/v1/kv/merhaba
```

---

## API Referansı

| Metot | Endpoint | Açıklama |
|---|---|---|
| `GET` | `/health` | Sağlık kontrolü (herkese açık) |
| `GET` | `/metrics` | Prometheus metrikleri (herkese açık) |
| `POST` | `/v1/tasks` | Görev gönder |
| `GET` | `/v1/tasks/{id}` | Görev durumu |
| `GET` | `/v1/tasks/{id}/result` | Görev sonucu |
| `GET` | `/v1/functions` | Mevcut fonksiyonları listele |
| `POST` | `/v1/pipelines` | Pipeline gönder (zincirleme görevler) |
| `GET` | `/v1/kv/{key}` | KV girişi oku |
| `PUT` | `/v1/kv/{key}` | KV girişi yaz |
| `DELETE` | `/v1/kv/{key}` | KV girişi sil |
| `GET` | `/v1/kv?prefix=` | KV girişlerini listele |
| `POST` | `/v1/cluster/join` | Kümeye node ekle |
| `POST` | `/v1/cluster/leave` | Kümeden node çıkar |

---

## Test

```bash
# Tüm 277 testi çalıştır
cargo test --workspace

# Clippy (sıfır uyarı)
cargo clippy --workspace -- -D warnings

# Format kontrolü
cargo fmt --all -- --check
```

---

## CI/CD

GitHub Actions ile 5 iş:

| İş | Açıklama |
|---|---|
| `test` | `cargo test --workspace` |
| `clippy` | `cargo clippy -- -D warnings` |
| `fmt` | `cargo fmt -- --check` |
| `cross-arm64` | `cargo build --target aarch64-unknown-linux-gnu` |
| `docker` | Build + 3 node'lu küme duman testi |

---

## Yol Haritası

- [x] **Faz 1** — Çekirdek altyapı (Raft, TCP, erasure coding, görev sistemi)
- [x] **Faz 2** — Gerçek dünya (dosya transferi, JWT auth, Prometheus, CLI)
- [x] **Faz 3** — Güvenlik + Sandbox (mTLS, WASM, kriptografik çitler)
- [x] **Faz 4** — Ölçeklendirme (Raft toplu işlem, MessagePack, ARM64, Gossip v2)
- [x] **Faz 5** — Üretim sağlamlaştırma (anlık görüntüler, hız sınırlama, zarif boşaltma)
- [x] **Faz 6** — İleri dağıtık (KV deposu, tutarlı karma, phi dedektörü)
- [ ] **Faz 7** — Görünürlük + dağıtım (blog serisi, K8s operatör, AWS rehberi)
- [x] **Faz 8** — Devrim (NAT traversal mesh, YZ tahminlemeli zamanlayıcı)
- [ ] **Faz 9** — Çapraz platform (Windows + Android desteği, evrensel mesh)

---

## Teknoloji Yığını

- **Dil:** Rust (stable)
- **Konsensüs:** Özel Raft implementasyonu
- **Taşıma:** TCP + MessagePack (rmp-serde)
- **TLS:** rustls + rcgen (otomatik geliştirme sertifikaları)
- **WASM:** wasmtime v29 + cranelift JIT
- **Depolama:** SQLite (rusqlite) + bellek içi chunk deposu
- **API:** Axum + Tower middleware
- **Kimlik Doğrulama:** JWT (jsonwebtoken) + HMAC
- **Erasure Coding:** reed-solomon-erasure
- **Kripto:** sha2 + HKDF anahtar türetme
- **Platform:** Şu anda Linux — ileride Windows + Android

---

## Lisans

**Community Edition**: Apache 2.0 — ticari kullanım dahil ücretsiz.

**Enterprise Edition**: Ticari lisans — ölçekli üretim için gelişmiş özellikler.

Detaylar için [LICENSING.md](LICENSING.md) dosyasına bakın.

---

*Rust ile sıfırdan inşa edildi. Framework yok, kısa yol yok — saf dağıtık sistemler mühendisliği.*