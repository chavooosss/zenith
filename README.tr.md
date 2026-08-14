# Zenith Grid OS

**Zaten sahip olduğun cihazları tek bir dayanıklı kişisel bulut'a dönüştür.** Zenith, eski laptop ve masaüstü bilgisayarlarının CPU, RAM ve depolamasını tek bir grid'de birleştirir: dosyalar erasure coding ile cihazlara dağılır — bir makine ölse hiçbir şey kaybolmaz — ve ağır işler en boştaki node'da çalışır.

**426 test · 13 crate · ~28.133 satır Rust · clippy temiz**

👉 İlk kez mi kuruyorsunuz? [Başlangıç Kılavuzu](QUICKSTART.md)

```bash
# 60 saniyelik kanıt — Docker gerekmez:
./scripts/killer-demo.sh
# 3 node'luk grid kurar, dosya yükler, bir node'u ÖLDÜRÜR
# (shard'ları gider) — ve dosyayı yine de
# kalan 6 shard'dan bit-perfect indirir, SHA-256 doğrulamalı.
```

---

## Zenith Nedir?

Zenith, herhangi bir makine koleksiyonunu — çekmecede tozlanan eski laptop'lar dahil — birleşik bir hesaplama ve depolama grid'ine dönüştüren eşler arası (P2P) dağıtık platformdur. Node'lar birbirini otomatik keşfeder, Raft konsensüs ile lider seçer ve görevleri gerçek zamanlı yetenek ve tahminli gelecek yüke göre dağıtır.

Datacenter orkestratörlerinin (Kubernetes, Nomad) aksine Zenith, insanların evde gerçekten sahip olduğu makineler için tasarlandı: karışık işletim sistemleri ve mimariler, güvenilmez erişilebilirlik, ev router'ları. QUIC üzerinde gerçek mTLS ile çalışmasının, uyarlanabilir arıza tespiti, peer itibar sistemi ve erasure-coded depolamanın sebebi bu — bir raf dolusu güvenilir sunucu varsayımı yok. NAT traversal (STUN public-adres keşfi + hole punching için tek paylaşımlı QUIC soketi) bağlandı; iki ayrı NAT arkasındaki makine, ağ yolu izin verdiğinde çalışıyor (bkz. `scripts/` iki-laptop notları).

### Zenith'i Benzersiz Yapan Özellikler

- **Yapay Zeka Destekli Zamanlama** — Holt'un çift üstel düzleştirme algoritması node yükünü 5 dakika önceden tahmin eder; yeterli veri birikince görevler anlık yüke değil *öngörülen* yüke göre yerleştirilir.
- **Phi Birikimli Arıza Tespiti** — Uyarlanabilir dedektör (Hayashibara et al.): ölü node sabit 120 sn yerine saniyeler içinde tespit edilir; sabit zaman aşımı yedek olarak kalır.
- **WASM Sandbox** — Güvenilmeyen iş yükleri wasmtime içinde CPU zaman limiti (10s) ve bellek sınırı (64MB) ile çalışır. Dosya sistemi ve ağ erişimi yok.
- **Erasure Coding** — Yüklenen her dosya Reed-Solomon RS(6,3) ile 9 shard'a bölünür (6 veri + 3 parite) ve node'lara dağılır. Herhangi 6 shard dosyayı kurtarır: node ölsün, shard silinsin — veri yaşar. Her indirmede SHA-256 bütünlük doğrulaması yapılır.
- **Kriptografik Çitler** — HKDF türetilmiş fence token'ları, lider değişikliğinden sonra eski executor'ların sonuçları üzerine yazmasını engeller.

### Gelecek Vizyon

Zenith bugün **Linux ve Windows** üzerinde çalışıyor; her ikisi de sürekli tümleştirmede (CI) derleniyor ve gösteri betikleri iki platformda da koşuyor. ARM64 için çapraz derleme yapılıyor. Sırada **Android** var: ev bilgisayarı + telefon + sunucu = tek birleşik grid.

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
| `zenith-net` | TCP + QUIC taşıma, MessagePack çerçeveleme, HMAC-doğrulamalı UDP keşif, bağlantı havuzu, RFC 5389 STUN |
| `zenith-security` | Grid anahtar türetme (HKDF), mTLS sertifikaları, kriptografik çitler |
| `zenith-storage` | Chunk deposu, Reed-Solomon erasure coding, replikasyon |
| `zenith-system` | Küme kaydı, zamanlayıcı, KV deposu, hash ring, phi dedektörü, tahminlemeli YZ |
| `zenith-api` | Axum REST API, JWT kimlik doğrulama, hız sınırlama |
| `zenith-node` | Orkestratör, WASM sandbox, görev yürütücü, REPL |
| `zenith-infra` | TOML yapılandırma, loglama kurulumu |
| `zenith-cli` | Komut satırı arayüzü |
| `zenith-gateway` | gRPC gateway — kümenin REST API'sine tek giriş noktası |

Ayrıca `sdk/python` altında sıfır bağımlılıklı **Python SDK** var (görev, KV, dosya yükleme/indirme, plugin, metrik).

---

## Özellikler

### Konsensüs ve Replikasyon
- Lider seçimi, log replikasyonu ve kalp atışı ile Raft konsensüs
- Yüksek verimli komut işleme için toplu teklif (batch propose)
- Anlık görüntü + log sıkıştırma (1000 girişten sonra otomatik tetiklenir)
- Kalıcı Raft durumu (term/oy/log tam küme yeniden başlatmasını atlatır)

### Ağ İletişimi
- MessagePack tel protokolü ile TCP taşıma (JSON'a göre ~5-10x bant genişliği tasarrufu)
- mTLS karşılıklı kimlik doğrulama (geliştirme modunda otomatik sertifika)
- UDP eş keşfi (LAN yayını) + inbound handshake kaydı (geri dönen node UDP yayını olmadan da yeniden keşfedilir)
- Semafor tabanlı geri basınç ile bağlantı havuzu
- Gossip v2 anti-entropi (SHA-256 özet senkronizasyonu)
- Phi birikimli arıza tespiti (saniyeler) + 120 sn sabit zaman aşımı yedeği

### Görev Yürütme
- 18 yerleşik fonksiyon: `ping`, `echo`, `sha256`, `upcase`, `base64`, `base64dec`, `len`, `wordcount`, `reverse`, `sleep`, `version`, `wasm`, `sysinfo`, `hostname`, `time`, `env`, `http`, `calc` (+ `exec`, varsayılan KAPALI — `ZENITH_ENABLE_EXEC=1` gerektirir)
- Çalışma zamanında özel fonksiyon kaydı
- Pipeline yürütme (zincirleme fonksiyon bileşimi)
- wasmtime ile WASM sandbox (cranelift JIT, epoch kesintisi)
- Kriptografik fence token'ları eski yazmaları engeller

### Depolama
- İçerik adresli chunk deposu (SHA-256 anahtarlı)
- Reed-Solomon RS(6,3) erasure coding (6 veri + 3 parite shard'ı, herhangi 6'sı yeterli)
- İndirmede shard'lar lokal store'dan ya da peer'lardan şifreli node-to-node protokolüyle toplanır, decode edilir, SHA-256 doğrulanır
- Eşlere otomatik shard replikasyonu
- Dosya transfer protokolü (chunk gönder/al)

### Dağıtık Sistemler
- Raft replikasyonlu dağıtık KV deposu (1MB değer limiti; follower'a gelen yazma lidere forward edilir)
- Tutarlı karma (150 sanal düğüm, minimum bozulma)
- Phi birikimli arıza dedektörü (uyarlanabilir, CDF tabanlı)
- Checkout/checkin ve geri basınç ile bağlantı havuzu
- Dinamik küme üyeliği (yeniden başlatmadan katıl/ayrıl)
- Kapanışta zarif boşaltma (graceful drain)

### Güvenlik
- Kapsam tabanlı yetkilendirme ile JWT kimlik doğrulama
- IP başına token bucket hız sınırlama (1000 patlama, 200/sn yenileme)
- Görev başına fence token'lar için HKDF grid anahtar türetme
- Node'lar arası tüm trafik wire protokolünden gider; TLS/QUIC yapılandırıldığında şifreli ve karşılıklı doğrulanmış (mTLS) olur. İstemci-node HTTP API'sinde henüz TLS yok.

### Yapay Zeka ve Tahmin
- Metrik halka tamponu (360 örnek, 10sn aralıkla 1 saat)
- Holt'un çift üstel düzleştirmesi (α=0.3, β=0.1)
- Node başına 5 dakikalık yük tahmini
- Tahmin güveni ≥ 0.3 olunca (≈90 sn veri) görev yerleşimi öngörülen yüke göre; altında anlık yüke düşer

---

## Hızlı Başlangıç

### Killer Demo (önerilen ilk çalıştırma)

Tek komut, Docker gerekmez. Localhost'ta 3 node'luk grid kurar, 2MB dosya yükler (9 shard'a erasure-code edilip node'lara dağıtılır), bir node'u öldürür — o node'un shard'ları gider — ve dosyayı kalan 6 shard'dan geri indirir, bit-perfect, SHA-256 doğrulamalı:

```bash
./scripts/killer-demo.sh
```

### Tek Node

```bash
cargo build --release
./target/release/zenith-node start --config config/node.toml
```

### 3 Node'lu Docker Kümesi

```bash
docker compose up --build
```

Kümeyi doğrula:

```bash
# Sağlık kontrolü
curl -k https://localhost:9081/health

# Görev gönder
TOKEN=... # node loglarındaki başlangıç token'ı
curl -k -X POST https://localhost:9081/v1/tasks \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"command": "ping merhaba"}'

# KV deposu
curl -k -X PUT https://localhost:9081/v1/kv/merhaba \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" -d '{"value": "dünya"}'
curl -k https://localhost:9082/v1/kv/merhaba -H "Authorization: Bearer $TOKEN"
```

---

## API Referansı

| Metot | Endpoint | Açıklama |
|---|---|---|
| `GET` | `/health` | Sağlık kontrolü (herkese açık) |
| `GET` | `/v1/cluster` | Küme durumu + yaşayan node'lar |
| `POST` | `/v1/auth/token` | Viewer/operator token üret (sadece admin) |
| `POST` | `/v1/tasks` | Görev gönder |
| `GET` | `/v1/tasks/{id}` | Görev durumu + sonucu |
| `GET` | `/v1/functions` | Mevcut fonksiyonları listele |
| `POST` | `/v1/pipelines` | Pipeline gönder (en fazla 10 adım) |
| `GET` | `/v1/kv/{key}` | KV girişi oku |
| `PUT` | `/v1/kv/{key}` | KV girişi yaz (Raft replikasyonlu, max 1MB; follower lidere forward eder) |
| `DELETE` | `/v1/kv/{key}` | KV girişi sil (Raft replikasyonlu) |
| `GET` | `/v1/kv?prefix=` | KV girişlerini listele |
| `GET` | `/v1/audit` | Denetim kaydı (sadece admin) |
| `PUT` | `/v1/files/{path}` | Dosya yükle (max 100MB) |
| `GET` | `/v1/files/{path}` | Dosya metadata'sı |
| `GET` | `/v1/files/{path}/download` | Dosya indir |

---

## Test

```bash
# Tüm 426 testi çalıştır
cargo test --workspace

# Clippy (sıfır uyarı)
cargo clippy --workspace -- -D warnings

# Format kontrolü
cargo fmt --all -- --check
```

---

## CI/CD

GitHub Actions ile `ubuntu-latest` üzerinde 7 iş (+ Windows):

| İş | Açıklama |
|---|---|
| `test` | `cargo test --workspace` |
| `clippy` | `cargo clippy -- -D warnings` |
| `fmt` | `cargo fmt -- --check` |
| `cross-arm64` | `cargo build --target aarch64-unknown-linux-gnu` |
| `windows` | Windows derlemesi (`continue-on-error`) |
| `killer-demo` | Uçtan uca kanıt: 3 node, yükle, node öldür, bit-perfect kurtar (main push) |
| `docker` | İmaj build + 3 node'lu compose duman testi (main push) |

---

## Yol Haritası

- [x] **Faz 1** — Çekirdek altyapı (Raft, TCP, erasure coding, görev sistemi)
- [x] **Faz 2** — Gerçek dünya (dosya transferi, JWT auth, Prometheus, CLI)
- [x] **Faz 3** — Güvenlik + Sandbox (mTLS, WASM, kriptografik çitler)
- [x] **Faz 4** — Ölçeklendirme (Raft toplu işlem, MessagePack, ARM64, Gossip v2)
- [x] **Faz 5** — Üretim sağlamlaştırma (anlık görüntüler, hız sınırlama, zarif boşaltma)
- [x] **Faz 6** — İleri dağıtık (KV deposu, tutarlı karma, phi dedektörü)
- [ ] **Faz 7** — Görünürlük + dağıtım (blog serisi, K8s operatör, AWS rehberi)
- [x] **Faz 8** — YZ tahminlemeli zamanlayıcı (Holt tahmini görev yerleşimini yönetiyor) + phi arıza tespiti
- [x] **Faz 8.5** — QUIC taşıma + gerçek mTLS (grid-secret CA) + RFC 5389 STUN + PreVote + HMAC'li discovery
- [x] İki-laptop LAN doğrulandı (QUIC + mTLS + dosya + fault tolerance, gerçek WiFi)
- [~] İki ayrı NAT arası hole punching (paketler geçiyor; uçtan uca NAT tipine bağlı — sürüyor)
- [x] Windows desteği (CI'da derleniyor, killer-demo.ps1 çalışıyor)
- [ ] **Faz 9** — Android desteği (evrensel mesh)

---

## Teknoloji Yığını

- **Dil:** Rust (stable)
- **Konsensüs:** Özel Raft implementasyonu
- **Taşıma:** TCP + MessagePack (rmp-serde)
- **TLS:** rustls + rcgen (otomatik geliştirme sertifikaları)
- **WASM:** wasmtime v29 + cranelift JIT
- **Depolama:** SQLite (rusqlite: KV/dosya metadata/görevler) + disk üstü chunk deposu; Raft durumu diskte JSON
- **API:** Axum + Tower middleware
- **Kimlik Doğrulama:** JWT (jsonwebtoken) + HMAC
- **Erasure Coding:** reed-solomon-erasure
- **Kripto:** sha2 + HKDF anahtar türetme
- **Platform:** Linux ve Windows (ikisi de CI'da derleniyor), ARM64 çapraz derleme — ileride Android

---

## Lisans

Apache 2.0 — tek lisans, deponun tamamı. Bkz. [LICENSE](LICENSE).

Daha önce depo, ücretsiz bir "Community Edition" ile `enterprise/` altındaki
ticari bir "Enterprise Edition" olarak ikiye ayrılmıştı. Bu ayrım tutarsızdı:
Apache lisanslı crate'ler ticari crate'e zorunlu bağımlıydı, yani "Community
Edition" tek başına derlenip dağıtılamıyordu. Ayrıca `enterprise/` klasörü
tanıtılan özellik listesini değil, yalnızca rol yönetimi ve kayıt tutma
kodunu içeriyordu. Ayrım kaldırıldı; o modüller artık
`crates/zenith-enterprise` altında, diğer her şeyle aynı Apache 2.0 lisansıyla.

Lisans soruları: veliercann10@gmail.com

---

*Rust ile sıfırdan inşa edildi. Framework yok, kısa yol yok — saf dağıtık sistemler mühendisliği.*