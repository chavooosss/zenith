# İddia Denetimi — Ağustos 2026

Bu belge, Zenith'in kullanıcıya ve jüriye **söylediği** şeylerin gerçekten
yapılıp yapılmadığını kayıt altına alır. Yöntem tek kural üzerine kurulu:

> Hiçbir iddia "herhalde çalışıyordur" diye geçilmez. Ya çalıştırılıp
> gösterilir, ya "doğrulanmadı" diye işaretlenir.

Denetim sürüyor; tablo doldukça güncellenir.

---

## Özet

| # | İddia | Durum |
|---|---|---|
| 1 | Bir cihaz ölse bile dosya kurtulur | ❌ **çürütüldü** — koşullu doğru |
| 2 | Onarım kuyruğu kayıp parçaları yeniden üretir | ❌ **mekanizma yok** |
| 3 | Belgelerdeki sayılar (test/satır/crate) | ⚠️ **eski** |
| 4 | Windows'ta çalışır | ✅ doğrulandı |
| 5 | Linux'ta çalışır | ✅ CI'da doğrulanıyor |
| 6 | Karışık işletim sistemi kümesi | ⚠️ **doğrulanmadı** |
| 7 | Görevler çalışır ve uzak makineye gönderilir | ✅ doğrulandı |
| 8 | Yük dengeleme ("en boş makinede çalışır") | ❌ **çalışmıyor** |
| 9 | RAM kullanımı raporlanır | ❌ **boş geliyor** |
| 10 | `exec` varsayılan kapalı | ✅ doğrulandı |
| 11 | Kimliksiz istek reddedilir | ✅ 401 |
| 12 | KV 1 MB sınırı | ✅ 400 |
| 13 | Pipeline 10 adım sınırı | ✅ 400 |
| 14 | Audit logging | ✅ kayıt tutuyor |
| 15 | RBAC — viewer kısıtlı | ✅ 403 (okur, yazamaz) |
| 16 | RBAC — operator admin olamaz | ❌ **yetki yükseltme açığı** |
| 17 | QUIC taşıma + mTLS grid üyeliği | ✅ doğrulandı |
| 18 | Follower'a yazma lidere iletilir | ✅ doğrulandı |
| 19 | KV replikasyonu ve silme | ✅ 3/3 düğüm |
| 20 | Tam küme restart'ta veri kalıcı | ✅ doğrulandı |
| 21 | 100 MB dosya sınırı | ✅ 413 |
| 22 | Dosya listesi tüm düğümlerde görünür | ❌ **sadece yükleyende** |
| 23 | Python SDK | ✅ 7/7 |
| 24 | Phi accrual hata tespiti (saniyeler içinde) | ✅ 6 saniye |
| 25 | Ölü düğüm 2 dk'da kayıttan silinir | ❌ **150 sn sonra hâlâ listede** |
| 26 | Rate limiting (1000 burst) — korumalı uçlar | ✅ ilk 429 → 1036. istek |
| 27 | Rate limiting — public uçlar | ❌ **hiç yok** |
| 28 | Plugin listeleme + geçersiz WASM reddi | ✅ |
| 29 | gRPC gateway ayağa kalkıyor | ✅ (proxy'leme sınanmadı) |
| 30 | Helm chart sağlık kontrolü | ❌ **bugünkü TLS değişikliği kırdı** (düzeltildi) |
| 31 | İki gerçek makine, gerçek ağda küme | ✅ **doğrulandı** (2026-08-15) |
| 32 | seed_peers ulaşılamazken uyarı | ❌ **sessizce yalnız kalıyor** |

---

## 1. "Bir cihaz ölse bile dosya kurtulur" — ÇÜRÜTÜLDÜ

**Nerede iddia ediliyor**

- `docs/tubitak-2204a-proje-raporu.md`: *"bir makine tamamen kaybolsa dahi
  dosya kalan parçalardan bit düzeyinde aynı şekilde geri getirilmiştir"*
- `README.md`: *"lose a node, delete shards, the data survives"*
- `README.tr.md`, `blog/`, panel metinleri

**Gerçek**

Dosya RS(6,3) ile 9 parçaya bölünüyor ve kurtarmak için **en az 6 parça**
gerekiyor — yani en fazla 3 parça kaybı tolere edilebilir.

Ama parça yerleşimi bunu gözetmiyor. `crates/zenith-node/src/replicator.rs`
içindeki `select_owner`, **her parçayı bağımsız olarak** hash ring'e sorup bir
sahibe atıyor. Aynı dosyanın parçalarının düğümlere dengeli dağılacağına dair
hiçbir garanti yok.

Ölçüm — 3 düğümlü küme, 2 MB dosya, 6 bağımsız koşum:

| koşum | dağılım | en çok parçalı düğüm ölürse kalan |
|---|---|---|
| 1 | 4/1/4 | 5 → kurtarılamaz |
| 2 | 4/4/1 | 5 → kurtarılamaz |
| 3 | 3/4/2 | 5 → kurtarılamaz |
| 4 | 4/3/2 | 5 → kurtarılamaz |
| 5 | 2/3/4 | 5 → kurtarılamaz |
| 6 | 1/8/0 | 1 → kurtarılamaz |

**6 koşumun 6'sı riskli.** Hiçbirinde dengeli 3/3/3 çıkmadı.

Doğrudan kanıt (`scratchpad/kanit-testi.ps1`): dağılım 2/4/3, 4 parçalı düğüm
öldürüldü, geriye 5 parça kaldı ve dosya **hiçbir düğümden indirilemedi (404)**.

**killer-demo bunu neden yakalamıyor**

`scripts/killer-demo.ps1` (ve `.sh`) öldüreceği düğümü **seçiyor**:

```powershell
# RS(6,3) tam 3 parca kaybina dayanir. Oldurulecek node en fazla 3 parca
# tutmali; origin (node2, dosyayi yukleyen) uygunsa en carpici senaryo odur.
if ($shards[2] -le 3) { $kill = 2 } else { en az parçalıyı seç }
...
if ($alive -lt 6) { Fail "6'dan az parca kaldi - kurtarilamaz (beklenmedik dagilim)" }
```

Yani gösteri "bir cihaz ölse bile" değil, **"uygun cihaz ölse bile"** diyor.
Her CI koşusunda geçiyor ama gerçek senaryoyu sınamıyor.

**Düzeltme yönü**

Kural basit: hiçbir düğüm 3'ten fazla parça tutmamalı (RS(6,3)'te parity
sayısı kadar). 3 düğümde tam 3/3/3 → herhangi biri ölse 6 parça kalır ve
iddia gerçekten garanti olur.

Bunun için yerleşim parça bazından **dosya bazına** taşınmalı: bir dosyanın 9
parçası birlikte planlanmalı, tek tek hash'lenmemeli.

Ayrıca `killer-demo` dürüstleşmeli — rastgele (ya da en kötü) düğümü öldürmeli.

---

## 2. Onarım kuyruğu — MEKANİZMA YOK

**Nerede iddia ediliyor**

Panel (`crates/zenith-api/src/dashboard.html`), "Onarım" sekmesi:

> *"Kayıp parçalar kalan parçalardan yeniden üretilip başka bir makineye
> yazılır. Dosya bu süreçte okunabilir kalır."*

**Gerçek**

Kodda onarım/yeniden üretim mekanizması yok. `zenith-storage` ve
`zenith-node` içinde RS `reconstruct` yalnızca **indirme sırasında** bellekte
kullanılıyor; kayıp parçayı yeniden üretip başka düğüme yazan bir yol yok.

Panelin kendi kodu bunu zaten söylüyor (`dashboard.html:1457`):

```js
/* Yalnız örnek veride ilerler; gerçek modda API onarım durumunu
   bildirene kadar "beklemede" */
if (!S.demo || document.hidden) return;
```

İlerleme çubuğu yalnızca örnek veri modunda hareket ediyor. Gerçek kullanımda
onarım kuyruğu dolar ve sonsuza kadar "beklemede" kalır.

**Sonucu**

Bir makine kaybedildiğinde sistem yedek payını geri kazanmıyor. İlk kayıp
tolere edilse bile ikinci kayıp dosyayı götürür ve arada onarım olmaz.

**Düzeltme yönü**

Ya onarım gerçekten yazılmalı (kayıp parçayı kalanlardan üret → sağlam bir
düğüme yaz), ya da panel bu vaadi vermemeli. İkisinin arasında bir yer yok.

---

## 3. Belgelerdeki sayılar — ESKİ

| iddia | belgede | ölçülen |
|---|---|---|
| Otomatik test | 426 | **449** |
| Rust satırı | 28.133 | **29.550** |
| Crate | 13 | 12 crate + 1 araç |

Geçtiği yerler: `README.md`, `README.tr.md`, `docs/teknik-rapor.md`,
`docs/tubitak-2204a-proje-raporu.md`, `blog/01-...md`.

Sayılar her kod değişikliğinde kayıyor. Ya ölçüm betiğine bağlanmalı ya da
belgede kesin sayı yerine aralık verilmeli.

---

## 4-6. Platform desteği

**Windows** ✅ — bu oturumda gerçek çalıştırma ile doğrulandı: exe çalışıyor,
panel açılıyor, 3 düğümlü küme kuruluyor, dosya yükleme/indirme çalışıyor.

**Linux** ✅ — CI'da her koşuda: `docker compose` ile 3 düğümlü gerçek küme,
KV replikasyonu, görev çalıştırma, killer-demo.

**İki gerçek Windows makine, gerçek ağ** ✅ — 2026-08-15 tarihinde doğrulandı.

Bu, denetimin en büyük boşluklarından biriydi: o güne kadar her şey **tek
bilgisayarda aynı programın kopyalarıyla** test edilmişti.

| ölçüm | sonuç |
|---|---|
| İki fiziksel makine (192.168.1.44 ↔ 192.168.1.43) | ✅ birbirini buldu |
| Her iki panelde "2 makineden 2'si çevrimiçi" | ✅ |
| Tek lider, her iki tarafta aynı | ✅ split-brain yok |
| Gerçek ağ üzerinde HTTPS (grid secret'tan sertifika) | ✅ |
| Node adları bilgisayar adından otomatik | ✅ |

İlk denemede küme kurulmadı ve **iki ayrı lider oluştu**: config'teki IP'ler
örnek değerlerde kalmıştı ve Windows güvenlik duvarı gelen bağlantıları
engelliyordu. Zenith bu durumu sessizce geçti — bu ayrı bir bulgu olarak
kaydedildi ([#25](https://github.com/chavooosss/zenith/issues/25)).

Kurulum sonrası her iki makine de aynı kümeyi ve aynı lideri gördü.

**Karışık küme (Windows + Linux aynı grid'de)** ⚠️ — **doğrulanmadı.**
`README.md` *"heterogeneous OSes and architectures"* diyor. Kod her iki
platformda derleniyor ve protokol platformdan bağımsız (MessagePack + TCP/QUIC),
ama Windows ve Linux düğümlerinin **aynı kümede** konuştuğu hiç test edilmedi.
Test için bu makinede WSL de Docker da yok; okulda karışık makinelerle
yapılabilir.

Aynı şekilde ARM64 yalnızca **çapraz derleniyor** (CI), gerçek ARM donanımda
çalıştırılmadı.

Not: iki gerçek makine testi (yukarıda) **Windows + Windows** idi. Karışık
işletim sistemi iddiası hâlâ açık — ama artık "gerçek ağda hiç çalışmadı"
değil, "farklı işletim sistemleriyle denenmedi" durumundayız.

---

## 7-9. Hesaplama dağıtımı

**Nerede iddia ediliyor**

- `README.md`: *"merges the CPU, RAM, and storage of your old laptops and
  desktops into a single grid… heavy tasks run on whichever node is most idle"*
- `README.md`: *"distribute tasks across the cluster based on real-time
  capability and predicted future load"*

**Çalışan kısım** ✅

3 düğümlü kümede 15 görev gönderildi:

- 15/15 tamamlandı, çıktılar doğru
- Görevler **uzak makinede** çalıştı: `origin` ile `assigned_to` farklı
- Yani görev gönderme, atama, uzak çalıştırma ve sonuç toplama işliyor

**Çalışmayan kısım** ❌ — yük dengeleme

| ölçüm | sonuç |
|---|---|
| 15 kısa görev (`sha256`) | **15'i de aynı makinede** |
| 6 uzun görev (`sleep 4000`) | **6'sı da aynı makinede** |
| kullanılan makine sayısı | **1 / 3** |

Scheduler'ın mantığı doğru yazılmış (`task_scheduler.rs:250`, en düşük
`cpu_percent`'i seçiyor) ama pratikte tek makineye yığıyor. Üç sebep:

1. **Yük bilgisi bayat.** Gossip ile yayılan CPU değeri, görev atama hızından
   çok daha yavaş güncelleniyor. Arka arkaya gelen görevler aynı eski
   bilgiyle atanıyor.
2. **Bekleyen görevler sayılmıyor.** Scheduler az önce kendi atadığı görevleri
   hesaba katmıyor; 6 görevi de "en boş" gördüğü makineye veriyor.
3. **Bazı makineler `0.0%` raporluyor.** Ölçüm sırasında sıfır gösteren makine
   değişti (`n3=0.0` → sonra `n2=0.0`). Sıfır raporlayan makine her zaman
   "en boş" kazandığı için görevleri o topluyor.

**RAM raporlanmıyor** ❌ — `/v1/cluster` yanıtında `load.ram_percent` boş
geliyor. README "CPU, RAM ve depolamayı birleştirir" derken RAM tarafının
ölçümü hiç görünmüyor.

**Düzeltme yönü**

Scheduler'a "bu makineye şu an kaç görev atadım" sayacı eklenmeli (in-flight
task). Bu tek başına yığılmayı çözer ve bayat yük bilgisine bağımlılığı azaltır.
Ayrıca `0.0%` raporlama incelenmeli — gerçek boşluk mu, ölçüm hatası mı.

---

## 10-16. Güvenlik ve sınırlar

Tek düğümlü kurulumda ölçüldü.

**Çalışanlar** ✅

| iddia | sonuç |
|---|---|
| `exec` varsayılan kapalı (`ZENITH_ENABLE_EXEC=1` gerekir) | çıktı boş, çalışmadı |
| Kimliksiz istek reddedilir | HTTP 401 |
| KV değer sınırı 1 MB | 1 MB üzeri → HTTP 400 |
| Pipeline en fazla 10 adım | 15 adım → HTTP 400 |
| Audit logging | kayıt tutuyor |
| RBAC — viewer okur, yazamaz | KV yazma, görev gönderme, token üretme → 403 |
| RBAC — operator yazabilir | KV yazma başarılı |

**Açık** ❌ — yetki yükseltme ([#19](https://github.com/chavooosss/zenith/issues/19))

Operator rolündeki kullanıcı kendine **admin** scope'lu token üretebiliyor.
Tek istekle operator → admin. RBAC'ın tamamı anlamsızlaşıyor.

Kök sebep `handlers.rs:1760`:

```rust
// Güvenlik: admin scope'u olan token sadece admin üretebilir,
// bu zaten RBAC middleware tarafından kontrol ediliyor.
```

Kontrol edilmiyor. RBAC katmanı POST isteklerini `Write` sayıyor, operator de
`Write` yetkisine sahip. Handler çağıranın scope'una hiç bakmıyor. Güvenlik
başka bir katmana devredilmiş, o katman bu özel durumu bilmiyor.

---

## 17-23. Taşıma, dayanıklılık, SDK

**QUIC taşıma + mTLS** ✅ — 3 düğüm `transport = "quic"` ile kuruldu:

| test | sonuç |
|---|---|
| QUIC aktif (UDP) | ✅ |
| Küme kuruldu | ✅ 3/3 |
| Dosya yüklendi | ✅ |
| Başka düğümden indirildi, bit-perfect | ✅ |
| **Yanlış secret'li düğüm giremedi** | ✅ |

Sonuncusu README'nin *"a node without the secret is rejected at handshake"*
iddiasını doğruluyor.

**Dayanıklılık** ✅

| test | sonuç |
|---|---|
| Follower'a yazma lidere iletiliyor | ✅ |
| KV 3/3 düğüme replike | ✅ |
| KV silme 3/3 düğüme yayıldı | ✅ |
| Tam küme restart sonrası KV duruyor | ✅ |
| Restart sonrası dosya metadata duruyor | ✅ |
| 101 MB dosya reddedildi (limit 100 MB) | ✅ HTTP 413 |

**Dosya listesi replikasyonu** ❌ ([#20](https://github.com/chavooosss/zenith/issues/20))

`README.md`: *"File metadata replicated via Raft (all nodes see uploaded files)"*

Ayrım önemli — **indirme çalışıyor, listeleme çalışmıyor**:

```
node1  listede=True   indirilebildi=True
node2  listede=False  indirilebildi=True     (30 sn sonra da aynı)
node3  listede=False  indirilebildi=True
```

Veri erişilebilir durumda; sorun kullanıcının başka bir makineye bağlandığında
dosyalarını görememesi.

**Python SDK** ✅ — 7/7

`import`, `health()`, `run()`, `kv_put/kv_get()`, `metrics()`,
`file_upload/file_download()` — hepsi gerçek düğüme karşı çalıştı.

Not: sunucu, mutlak Windows yolunu (`C:\...`) dosya adı olarak reddetti —
path traversal koruması çalışıyor.

---

## 24-30. Hata tespiti, sınırlar, dağıtım

**Phi accrual hata tespiti** ✅ — node3 öldürüldü, **6 saniyede** tespit edildi
(`alive_nodes` düştü). İddia "saniyeler içinde, 120 sn hard-timeout" —
doğrulandı.

**Ölü düğüm temizliği** ❌ ([#22](https://github.com/chavooosss/zenith/issues/22))
— 150 saniye sonra düğüm hâlâ `nodes` listesinde. İddia "2 dakika sonra
silinir". Veri/görev yolu etkilenmiyor (alive sayısı doğru), yalnızca liste
yanıltıcı.

**Rate limiting** — kısmen ✅ / ❌ ([#21](https://github.com/chavooosss/zenith/issues/21))

| uç | 1500 istek (~7.800/sn) | sonuç |
|---|---|---|
| `/v1/cluster` (korumalı) | 1050 OK / 450 × 429 | ✅ ilk 429 → 1036. istek |
| `/health` (public) | 1500 OK / 0 × 429 | ❌ sınır yok |

Korumalı uçta davranış iddiayla birebir (1000 burst). Ama middleware yalnızca
`protected` router'a bağlı; `/health`, `/metrics`, `/dashboard` kimlik de
istemediği için sınırsız.

**Plugin sistemi** ✅ — listeleme çalışıyor, geçersiz WASM HTTP 400 ile
reddediliyor. (Geçerli bir WASM ile uçtan uca çalıştırma sınanmadı.)

**gRPC gateway** ✅ kısmi — süreç ayağa kalkıyor, gRPC portunu dinliyor,
hatasız başlıyor. Gerçek bir gRPC çağrısıyla proxy'leme **sınanmadı**
(`grpcurl` yok).

**Helm chart** ❌ → düzeltildi

Denetim sırasında bulundu ve **bugünkü TLS değişikliğinin kaçırılmış bir
etkisiydi**: `configmap.yaml` `bind_addr = "0.0.0.0"` + `jwt_secret` üretiyor,
yani API HTTPS dinliyor. Ama `statefulset.yaml` sağlık kontrolleri şema
belirtmiyordu; Kubernetes varsayılanı HTTP olduğu için probe'lar TLS portuna
düz istek atacak, sürekli başarısız olacak ve pod'lar sonsuz yeniden
başlayacaktı.

Docker Compose healthcheck'i aynı gün düzeltilmişti; Helm tarafı gözden
kaçmıştı ve Kubernetes kurulu olmadığı için hiç ortaya çıkmayacaktı.
`scheme: HTTPS` eklendi.

---

## Henüz test edilmeyenler

Dürüstlük için: aşağıdaki iddialar bu denetimde **sınanmadı**. Çalışmadıkları
anlamına gelmez — doğrulanmadıkları anlamına gelir.

Denetim sonunda geriye **dört** doğrulanmamış iddia kaldı. Üçü ortam
kısıtından, biri bağımlılıktan sınanamadı:

| iddia | neden sınanmadı |
|---|---|
| NAT traversal / STUN public adres keşfi | iki ayrı ev ağı gerekiyor, tek makinede simüle edilemez |
| Kubernetes Helm chart (uçtan uca) | Kubernetes/helm kurulu değil — yalnızca dosya incelemesi yapıldı (ve bir hata bulundu) |
| Öngörülü yerleşim (Holt, 5 dk ufuk, güven ≥ 0.3) | yük dengeleme zaten çalışmıyor ([#15](https://github.com/chavooosss/zenith/issues/15)); o düzelmeden bu katman anlamlı ölçülemez |
| gRPC proxy'leme (çağrı düzeyinde) | `grpcurl` yok; gateway'in ayağa kalktığı doğrulandı, çağrı iletimi değil |

Kısmen sınananlar:

- **WASM sandbox sınırları** (10 sn CPU, 64 MB) — birim testleri gerçek
  wasmtime ile koşuyor (`epoch_limit_kills_infinite_loop`,
  `memory_cap_blocks_oversized_module`) ve geçiyor; uçtan uca plugin
  çalıştırmayla sınanmadı.
- **Plugin sistemi** — listeleme ve geçersiz WASM reddi doğrulandı; geçerli
  bir WASM modülünün yüklenip çalıştırılması sınanmadı.
- **Karışık işletim sistemi kümesi** — ortam yok
  ([#18](https://github.com/chavooosss/zenith/issues/18)).

---

## Yöntem notu

Ölçüm betikleri geçici çalışma alanındadır (`scratchpad/`), depoya
alınmamıştır:

- `dagilim-testi.ps1` — parça dağılımını 6 bağımsız koşumda ölçer
- `kanit-testi.ps1` — en çok parçalı düğümü öldürüp indirmeyi dener

Kalıcı hâle getirilmeleri, düzeltme yapıldıktan sonra regresyon testi olarak
anlamlı olur.
