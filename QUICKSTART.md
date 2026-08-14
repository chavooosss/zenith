# Zenith — Başlangıç Kılavuzu

Bu belgedeki her komut Windows ve Linux'ta çalıştırılıp doğrulandı.

Sırayla ilerleyin: **tek makine → aynı makinede çok node → gerçek birden fazla
makine.** Her adım bir öncekinin çalıştığını varsayar.

---

## 0. Gerekenler

| | |
|---|---|
| Rust | 1.88 veya üstü — [rustup.rs](https://rustup.rs) |
| Disk | ~2 GB (derleme sırasında) |
| RAM | Node başına ~15 MB |

Derleme ilk seferde 3-10 dakika sürer.

```bash
cargo build --release -p zenith-node
```

Ortaya çıkan dosya: `target/release/zenith-node` (Windows'ta `.exe`).
Tek dosyadır, başka hiçbir şeye ihtiyaç duymaz — veritabanı, çalışma zamanı,
harici servis yok.

---

## 1. Tek node (30 saniye)

Boş bir klasöre `zenith-node` dosyasını koyup **çalıştırın**. Windows'ta
çift tıklamak yeter:

```bash
./zenith-node
```

Başka hiçbir şey hazırlamanıza gerek yok:

- `config/node.toml` ilk çalıştırmada **kendiliğinden oluşturulur** (makine
  adınız, güvenli bir `jwt_secret`, yerel dinleme)
- `data/` klasörü oluşturulur
- **Panel varsayılan tarayıcınızda açılır:** http://127.0.0.1:8080/dashboard
- Panel kendi node'una otomatik bağlanır — token yapıştırmanız gerekmez

Tarayıcının açılmasını istemiyorsanız `--no-open` ekleyin. Hazır bir
yapılandırma dosyanız varsa `--config yol/node.toml` ile gösterebilirsiniz.

> **Not — panel neden token istemiyor?** Node, oturum anahtarını yalnızca
> **aynı makineden** (loopback) gelen isteğe verir. Başka bir bilgisayardan
> panele bağlanırsanız anahtar sorulur; bu bilinçli, aksi hâlde porta erişen
> herkes tam yetkili olurdu.

### ⚠️ İlk 15 saniye

Node açılışta **~10 saniye bekler.** Bunun sebebi şu: henüz komşu görmemişken
hemen kendini lider ilan ederse, aynı anda açılan diğer makineler de aynısını
yapar ve küme ikiye bölünür. Bu bekleme onu engeller.

Bu süre içinde yazma istekleri şu cevabı alır:

```json
{"error":"cluster is still starting up — no leader has been elected yet"}
```

**Bu bir hata değil.** 15 saniye bekleyip tekrar deneyin.

### Çalıştığını doğrulayın

Başka bir terminalde:

```bash
curl http://127.0.0.1:8080/health
```

Beklenen:

```json
{"health":{"node_id":"...","state":"running","uptime_secs":5,"ready":true}}
```

### Erişim anahtarı

Node açılırken bir yönetici anahtarı üretip **veri klasörüne** yazar:

```bash
cat data/zenith_token
```

Bu anahtar 24 saat geçerlidir ve tam yetkilidir. Linux'ta dosya yalnızca
sizin okuyabileceğiniz şekilde kısıtlanır.

### Veri yazıp okuyun

```bash
TOKEN=$(cat data/zenith_token)

curl -X PUT http://127.0.0.1:8080/v1/kv/merhaba \
  -H "Authorization: Bearer $TOKEN" -d "dunya"

curl http://127.0.0.1:8080/v1/kv/merhaba \
  -H "Authorization: Bearer $TOKEN"
```

### Görev çalıştırın

```bash
curl -X POST http://127.0.0.1:8080/v1/tasks \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"command":"sha256 test"}'
```

Yerleşik fonksiyonların listesi için: `GET /v1/functions`

### Panel

Tarayıcıda `http://127.0.0.1:8080/dashboard`

---

## 2. Aynı makinede birden fazla node (5 dakika)

Gerçek makinelere geçmeden önce her şeyin çalıştığını burada görün.

**Windows:**

```powershell
.\scripts\scale-test.ps1 -Nodes 3 -Duration 10
```

**Linux/macOS:**

```bash
./scripts/killer-demo.sh
```

`killer-demo.sh` şunu yapar: 3 node başlatır, bir dosya yükler (9 parçaya
bölünüp dağıtılır), **bir node'u öldürür**, dosyayı hâlâ indirebildiğini ve
birebir aynı olduğunu doğrular.

---

## 3. Gerçek birden fazla makine

Buradan itibaren iki şey kritik: **ortak anahtar** ve **güvenlik duvarı.**

### 3a. Ortak anahtar üretin

```bash
openssl rand -base64 48
```

Bu değer **kümedeki tüm makinelerde aynı** olmalı. Sadece bir şifre değil,
**küme üyeliğinin tanımıdır**: keşif duyuruları bununla imzalanır ve şifreli
bağlantının sertifika kökü bundan türetilir. Anahtarı bilmeyen katılamaz.

> Anahtarı vermeden dış ağa açılmaya çalışırsanız node **başlamayı reddeder.**
> Bu kasıtlıdır — sessizce korumasız çalışmaktansa hata vermesi daha iyidir.

### 3b. Config (her makinede)

```toml
node_name = "makine-1"          # her makinede FARKLI
api_port = 8080
comm_port = 7000
discovery_port = 5005

bind_addr = "0.0.0.0"           # dışarıdan erişim için
advertise_addr = "192.168.1.10" # BU makinenin gerçek IP'si

jwt_secret = "ürettiğiniz-ortak-anahtar"

# Diğer makineler
seed_peers = ["192.168.1.11:7000", "192.168.1.12:7000"]

[tls]
mode = "dev"
```

> **`bind_addr = "0.0.0.0"` yaptığınız anda panel ve API `https`'e geçer.**
> Tek makinede (`127.0.0.1`) düz HTTP kalır; dışarı açıldığında operator
> token'ı ve dosya içeriği ağda açıkta gitmesin diye şifreleme zorunlu olur.
> Sertifika `jwt_secret`'tan türetilir, ayrıca dosya dağıtmanız gerekmez:
>
> - **Panel:** `https://192.168.1.10:8080/dashboard` — tarayıcı bir kez
>   "bağlantınız gizli değil" uyarısı gösterir. Sertifikayı tanıyan resmi bir
>   otorite olmadığı için normaldir; *Gelişmiş → Devam et* deyin.
> - **CLI:** `zenith --node https://192.168.1.10:8080 --grid-secret "<jwt_secret>" cluster`
>   (secret'i verirseniz sunucu gerçekten doğrulanır; vermezseniz bağlanamazsınız.)
> - **curl:** `curl -k https://...`

**Makineler farklı ağlardaysa** (NAT arkası) şunu ekleyin:

```toml
transport = "quic"
```

### 3c. Güvenlik duvarı

**En sık takılınan yer burası.** Windows gelen bağlantıları varsayılan olarak
engeller ve **hiçbir hata vermez** — node'lar birbirini sessizce bulamaz.

Windows'ta önce teşhis edin (yönetici gerekmez, hiçbir şeyi değiştirmez):

```powershell
.\scripts\windows-lab.ps1 -Check -Peer 192.168.1.11
```

Gerekirse portları açın (yönetici PowerShell):

```powershell
.\scripts\windows-lab.ps1 -AllowFirewall
```

Test bitince geri alın:

```powershell
.\scripts\windows-lab.ps1 -RemoveFirewall
```

Linux'ta:

```bash
sudo ufw allow 7000/tcp && sudo ufw allow 7000/udp
sudo ufw allow 8080/tcp && sudo ufw allow 5005/udp
```

### 3d. Doğrulama

Tüm node'ları başlattıktan sonra, herhangi birinde:

```bash
curl -sk https://127.0.0.1:8080/v1/cluster -H "Authorization: Bearer $TOKEN"
```

`alive_nodes` makine sayınıza eşit olmalı. Değilse → güvenlik duvarı ya da
`advertise_addr` yanlış.

---

## 4. Kaç makineye kadar?

Kümedeki **oy kullanan** makine sayısı arttıkça, her karar için gereken onay
sayısı da artar ve lider seçimi yavaşlar. 7'den fazla makine kuruyorsanız
yalnızca 3 veya 5 tanesinde oy hakkı bırakın:

```toml
raft_voter = false   # bu makine veri ve görev alır ama oy kullanmaz
```

Ölçülen davranış (tek makine, yapay ağ gecikmesiyle, 8 sn'de lider seçim turu
sayısı — 1 = kararlı):

| Gecikme | Makine | Herkes oy kullanıyor | Yalnızca 5 oy kullanıyor |
|---|---|---|---|
| 0 ms | 10 | 1 | — |
| 300 ms | 10 | 6 | 3 |
| 300 ms | 20 | 12–14 | 4 |

Oy kullananları sınırlamak, kararlılığı küme boyutundan bağımsız hâle getirir.

> Bu ölçüm **gecikme enjeksiyonuyla** yapıldı, gerçek ağ simülasyonu değil:
> paket kaybı ve dalgalanma modellenmedi.

---

## Sık karşılaşılan sorunlar

**"cluster is still starting up"**
Normal. Açılışta ~10 sn beklenir. 15 saniye sonra tekrar deneyin.

**Node'lar birbirini bulamıyor**
Sırayla kontrol edin: güvenlik duvarı → `advertise_addr` gerçek IP mi →
`jwt_secret` tüm makinelerde aynı mı → `seed_peers` doğru mu.

**"güvensiz kurulum reddedildi"**
`bind_addr` localhost değil ama `jwt_secret` yok. Anahtar ekleyin.
(Bilinçli olarak korumasız çalıştırmak isterseniz: `allow_insecure = true`)

**"not the leader"**
Bu node lider değil. Yazmalar otomatik olarak lidere yönlendirilir; hata
alıyorsanız lider henüz belirlenmemiş olabilir — birkaç saniye bekleyin.

**Port dolu**
Aynı makinede birden çok node çalıştırıyorsanız her birine farklı
`api_port`, `comm_port` ve `discovery_port` verin.

---

## Bilinen sınırlar

Dürüst olmak gerekirse, bilmeniz gerekenler:

- **Üretimde çalışmadı.** Test edilen en büyük kurulum: tek makinede 20 süreç
  ve gerçek ağda 2 makine.
- **İstemci ile node arasındaki API şifresiz.** Node'lar arası trafiğin
  tamamı wire protokolünden gider ve TLS/QUIC yapılandırıldığında şifrelenir;
  ancak CLI, ağ geçidi ve `curl` gibi istemcilerin konuştuğu HTTP API'sinde
  TLS yok.
- **Şifreleme yapılandırmaya bağlı.** `tls.mode = "disabled"` ile node'lar
  arası taşıma da düz metin. Gösteri betikleri bu modda çalışır.
- **Durum fotoğrafı bellekte biriktirilir.** Aktarım 1 MiB'lık parçalar
  hâlinde yapılıyor, ama alıcı node parçaları belleğe topluyor; diske
  akıtmalı aktarım yok.
- **Konteyner çalıştıramaz.** İş yükleri WASM modülü veya yerleşik
  fonksiyonlar olmalı.
- **Jepsen benzeri bir tutarlılık testinden geçmedi.**

---

## Sırada ne var?

- API'nin tamamı: [README.md](README.md#api-reference)
- Değişiklik geçmişi: [CHANGELOG.md](CHANGELOG.md)
- Ölçek testi: `scripts/scale-test.ps1 -Nodes 3,5,10`
