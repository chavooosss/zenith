# Zenith Grid OS

[![CI](https://github.com/chavooosss/zenith/actions/workflows/ci.yml/badge.svg)](https://github.com/chavooosss/zenith/actions/workflows/ci.yml) · [English](README.md) · [Başlangıç kılavuzu](QUICKSTART.md) · [Etkileşimli model](https://chavooosss.github.io/tr.html#zenith)

Zenith, Rust ile geliştirdiğim deneysel bir dağıtık hesaplama platformu. Aynı kümedeki bilgisayarlar lider seçer, anahtar-değer kayıtlarını çoğaltır, birbirlerine görev gönderir ve dosya parçalarını aralarında paylaşır.

## Bir düğüm kapanırsa dosya kurtarılabilir mi?

Sonuç, erişilebilen parçalara bağlı. [Reed–Solomon kodlayıcısı](crates/zenith-storage/src/erasure.rs) altı veri ve üç parite parçası üretir. Dosyayı yeniden oluşturmak için birbirinden farklı herhangi altı sağlam parça yeterlidir. [Yerleşim algoritması](crates/zenith-node/src/replicator.rs) her parçayı ayrı ayrı bir düğüme atar.

| A / B / C dağılımı | Kapalı düğüm | Kalan parça | Kurtarma |
| --- | --- | --- | --- |
| 4 / 3 / 2 | B | 6 | Mümkün |
| 4 / 3 / 2 | A | 5 | Parça yetersiz |

[Üç düğümlü deneyde](https://github.com/chavooosss/zenith/issues/13) bu dağılım gözlendi. [Yerel demo](scripts/killer-demo.sh) özellikle en fazla üç parça tutan bir düğümü durdurur. Ardından kurtarılan dosyanın SHA-256 özetini aslıyla karşılaştırır. [Otomatik onarım](https://github.com/chavooosss/zenith/issues/14) henüz uygulanmadı. Önemli verilerin ayrı bir yedeğini saklayın.

## Kod ve doğrulama

- **Raft** · [Entegrasyon testleri](crates/zenith-consensus/tests/multi_node_integration.rs) lider seçimini, kayıt çoğaltmayı ve takipçi düğümlerden gelen önerileri kapsıyor.
- **Docker** · [CI iş akışı](.github/workflows/ci.yml) üç düğümü, anahtar-değer kayıtlarının çoğaltılmasını ve görev gönderimini kontrol ediyor.
- **Görev zamanlama** · Düğümler birbirlerine görev gönderebiliyor. [Yük dağılımı testinde](https://github.com/chavooosss/zenith/issues/15) görevler tek makinede toplandı.
- **Ölçümler** · [Teknik denetim](docs/denetim-2026-08.md) · [Çalışma alanı](Cargo.toml) · [Python istemcisi](sdk/python/README.md)

### Çalışma zamanı bileşenleri

- **Phi Birikimli Arıza Tespiti** — Uyarlanabilir dedektör (Hayashibara et al.): ölü node sabit 120 sn yerine saniyeler içinde tespit edilir; sabit zaman aşımı yedek olarak kalır.
- **WASM Sandbox** — Güvenilmeyen iş yükleri wasmtime içinde CPU zaman limiti (10s) ve bellek sınırı (64MB) ile çalışır. Dosya sistemi ve ağ erişimi yok.
- **Depolama** — RS(6,3) kodlaması ve indirmede SHA-256 doğrulaması kullanılır.
- **Kriptografik Çitler** — HKDF türetilmiş fence token'ları, lider değişikliğinden sonra eski executor'ların sonuçları üzerine yazmasını engeller.

### Platformlar

CI, Linux üzerinde testleri çalıştırır, Windows için derleme yapar ve ARM64 için çapraz derlemeyi denetler. [Karma işletim sistemli küme testi](https://github.com/chavooosss/zenith/issues/18) açık.

---

## Mimari

```mermaid
flowchart TD
    Client["Python SDK"] --> API["REST API"]
    API -->|Görevler| Worker["Görev yürütme"]
    API -->|Anahtar-değer kayıtları| Raft["Raft günlüğü"]
    API -->|Dosyalar| Encoder["Reed–Solomon kodlaması"]
    Encoder --> Placement["Parça yerleşimi"]
```

### Çalışma alanındaki paketler

| Crate | Amaç |
|---|---|
| `zenith-core` | Görev modeli, NodeId, olaylar, yetenek sistemi |
| `zenith-consensus` | Raft lider seçimi, log replikasyonu, anlık görüntüler |
| `zenith-net` | TCP + QUIC taşıma, MessagePack çerçeveleme, HMAC-doğrulamalı UDP keşif, bağlantı havuzu, RFC 5389 STUN |
| `zenith-security` | Grid anahtar türetme (HKDF), mTLS sertifikaları, kriptografik çitler |
| `zenith-storage` | Chunk deposu, Reed-Solomon erasure coding, replikasyon |
| `zenith-system` | Küme kaydı, zamanlayıcı, KV deposu, hash ring, phi dedektörü, yük tahmini |
| `zenith-api` | Axum REST API, JWT kimlik doğrulama, hız sınırlama |
| `zenith-node` | Orkestratör, WASM sandbox, görev yürütücü, REPL |
| `zenith-infra` | TOML yapılandırma, loglama kurulumu |
| `zenith-cli` | Komut satırı arayüzü |
| `zenith-gateway` | gRPC gateway — kümenin REST API'sine tek giriş noktası |
| `zenith-enterprise` | Rol tabanlı erişim ve denetim kayıtları |
| `zenith-bench` | Performans ölçüm aracı |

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
- Parçaları tutarlı karma ile düğümlere yerleştirme. [Dosya listesi](https://github.com/chavooosss/zenith/issues/20) düğümler arasında farklılık gösterebilir.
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
- Korumalı uçlarda IP başına istek sınırlama
- Görev başına fence token'lar için HKDF grid anahtar türetme
- Düğümler arasında TLS/QUIC ve karşılıklı doğrulama. Docker örneğindeki istemci API’si HTTPS kullanır.

### Yük tahmini
- Metrik halka tamponu (360 örnek, 10sn aralıkla 1 saat)
- Holt'un çift üstel düzleştirmesi (α=0.3, β=0.1)
- Node başına 5 dakikalık yük tahmini
- Zamanlayıcının yük tahmini ile [gerçek görev dağılımı](https://github.com/chavooosss/zenith/issues/15) ayrı ölçülür.

---

## Hızlı Başlangıç

### Üç düğümlü kurtarma deneyi

Betik aynı bilgisayarda üç düğüm başlatır. 2 MB dosyayı yükler, en fazla üç parçayı devre dışı bırakacak bir düğüm seçer ve kalan parçalarla dosyayı kurtarmayı dener.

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
# Çalışma alanındaki testleri çalıştır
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
| `killer-demo` | Üç düğümde seçili bir arıza senaryosu ve SHA-256 karşılaştırması |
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
- [x] **Faz 8** — Holt yöntemiyle yük tahmini ve phi arıza tespiti
- [x] **Faz 8.5** — QUIC taşıma + gerçek mTLS (grid-secret CA) + RFC 5389 STUN + PreVote + HMAC'li discovery
- [x] İki bilgisayarla yerel ağ deneyi ([deney notları](https://github.com/chavooosss/zenith/pull/26))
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

Projenin tamamı için belirtilen lisans Apache 2.0.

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
