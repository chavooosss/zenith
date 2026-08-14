# Zenith Grid OS — Teknik Rapor

**Sürüm:** 0.2.0 (yayınlanmadı) · **Tarih:** Ağustos 2026
**Geliştirici:** Veli Ercan · **Dil:** Rust · **Lisans:** Apache 2.0

---

## 1. Özet

Zenith, elde bulunan sıradan bilgisayarları (eski dizüstüler, masaüstüler, tek
kart bilgisayarlar) tek bir hesaplama ve depolama havuzuna dönüştüren dağıtık
bir sistemdir. Amaç, veri merkezi donanımı varsaymadan; birbirinden farklı,
güvenilmez ve ev tipi ağların arkasındaki makinelerden dayanıklı bir küme
kurmaktır.

Sistem Rust ile sıfırdan yazılmıştır: 28.133 satır, 13 modül, 426 otomatik
test. Harici hiçbir servise bağımlı değildir — veritabanı sunucusu, konteyner
altyapısı veya bulut servisi gerektirmez. Tek bir çalıştırılabilir dosyadır.

**Temel iddia ve kanıtı:** Bir dosya yüklendiğinde 9 parçaya bölünüp
makinelere dağıtılır; makinelerden biri tamamen kaybolsa bile dosya kalan
parçalardan bit düzeyinde aynı şekilde geri getirilir. Bu, hem otomatik
testlerle hem de her sürekli tümleştirme (CI) koşusunda uçtan uca
doğrulanmaktadır.

---

## 2. Problem tanımı

Dağıtık sistem yazılımlarının büyük çoğunluğu (Kubernetes, Nomad, etcd) veri
merkezi varsayımlarıyla tasarlanmıştır:

| Varsayım | Gerçek hayattaki karşılığı |
|---|---|
| Makineler aynı tip ve mimaridir | Elimizdeki cihazlar Windows, Linux, x86, ARM karışıktır |
| Makineler sürekli açıktır | Ev/okul bilgisayarları kapanır, uyur, taşınır |
| Sabit IP ve doğrudan erişim vardır | Ev ağları NAT arkasındadır |
| Sertifika altyapısı (PKI) kurulmuştur | Kimse evde sertifika otoritesi işletmez |
| Sahada teknik ekip vardır | Yoktur |

Bu varsayımların hiçbiri, "elimdeki üç eski bilgisayarı birleştireyim" senaryosu
için geçerli değildir. Zenith bu boşluğu hedefler.

---

## 3. Mimari

Sistem 13 modülden oluşur. Katmanlar:

```
                    zenith-node
              (yaşam döngüsü, WASM, REPL)
   ┌──────────┬──────────┬───────────┬──────────────┐
   │zenith-api│zenith-net│  zenith-  │ zenith-system│
   │ REST/JWT │ TCP/QUIC │ consensus │  zamanlayıcı │
   │          │  mTLS    │   Raft    │   KV, hash   │
   ├──────────┴──────────┴───────────┴──────────────┤
   │ zenith-core │ zenith-security │ zenith-storage │
   │  tip/olay   │  anahtar/mTLS   │  parça, RS     │
   ├─────────────┴─────────────────┴────────────────┤
   │                 zenith-infra                   │
   │              yapılandırma, günlük              │
   └────────────────────────────────────────────────┘
```

### 3.1 Consensus (zenith-consensus)

Raft algoritması sıfırdan uygulanmıştır. Kümedeki makinelerden biri lider
seçilir; tüm yazma işlemleri liderden geçer ve çoğunluğun onayı olmadan
kalıcı sayılmaz.

Uygulanan Raft bileşenleri:

- **Lider seçimi + PreVote (§9.6).** PreVote turu, quorum'a ulaşamayan bir
  adayın dönem (term) sayacını şişirmesini engeller.
- **Log replikasyonu ve commit kuralı (§5.4.2).** Lider, yalnızca kendi
  döneminden bir kayıt çoğunluğa ulaştığında commit ilerletir.
- **Log sıkıştırma ve durum fotoğrafı transferi (§7).** Çok geride kalan bir
  makineye tek tek kayıt yerine durumun tamamı gönderilir.
- **Kalıcılık.** Dönem, oy ve kayıtlar diske yazılır; her yazmada `fsync`
  çağrılır.

**Ölçek uyarlaması — voter/learner ayrımı.** Raft 3-7 üye için tasarlanmıştır:
üye sayısı arttıkça quorum büyür ve seçim penceresine sığmaz. Zenith'te
makineler ikiye ayrılabilir — oy kullananlar (3 veya 5 makine) ve learner'lar.
Learner'lar veriyi ve görevleri alır, replikasyonla senkron kalır, ancak oy
kullanmaz. Bu ayrımın ölçülen etkisi bölüm 5'tedir.

### 3.2 Depolama (zenith-storage)

Reed-Solomon RS(6,3) silinti kodlaması: her dosya 6 veri + 3 eşlik parçası
olmak üzere 9 parçaya bölünür. Herhangi 6 parça orijinali kurtarmaya yeter.

Parçalar tutarlı karma (consistent hashing, 150 sanal düğüm) ile makinelere
dağıtılır. Üyelik değiştiğinde yerleşimlerin tamamı değil yalnızca ~1/N'i
taşınır.

İndirme sırasında parçalar önce yerel diskten, bulunamazsa diğer makinelerden
toplanır; birleştirme sonrası SHA-256 doğrulaması yapılır.

### 3.3 Ağ (zenith-net)

- **Taşıma:** TCP veya QUIC (yapılandırmayla seçilir). QUIC her zaman
  şifrelidir ve NAT arkasında çalışabilir.
- **Karşılıklı kimlik doğrulama (mTLS):** Sertifika kökü, kümenin paylaşılan
  gizli anahtarından HKDF ile türetilir. Anahtarı bilmeyen el sıkışamaz.
  Böylece sertifika otoritesi işletmeye gerek kalmaz.
- **Keşif:** UDP yayını, aynı gizli anahtarla HMAC'lenir; yabancı duyuru
  listeye giremez.
- **NAT geçişi:** RFC 5389 STUN ile genel adres keşfi, QUIC soketiyle aynı
  UDP soketi üzerinden yapılır (NAT eşlemesi korunur).
- **Çerçeveleme:** MessagePack, uzunluk önekli, 16 MiB üst sınırlı.

### 3.4 İş yükü çalıştırma (zenith-node)

Güvenilmeyen kod `wasmtime` üzerinde WASM olarak çalıştırılır:

- CPU kesintisi (sonsuz döngü koruması, epoch tabanlı)
- Bellek üst sınırı
- Dosya sistemi ve ağ erişimi **yok**

Bu, üçüncü tarafın kodunu makinede çalıştırmayı güvenli hale getirir.

### 3.5 Arıza tespiti

Phi accrual arıza dedektörü (Hayashibara ve ark.) kullanılır: sabit zaman
aşımı yerine, geçmiş yanıt sürelerinin dağılımına bakarak uyarlanabilir karar
verir. Ev ağlarındaki gecikme dalgalanmasında yanlış alarmı azaltır.

---

## 4. Uçtan uca doğrulama

Ana iddia her CI koşusunda ve yerel olarak otomatik doğrulanır:

```
1. Aynı makinede 3 düğümlü küme kurulur
2. Dosya yüklenir  -> RS(6,3) ile 9 parçaya bölünür, düğümlere dağılır
3. BİR DÜĞÜM ÖLDÜRÜLÜR (dosyayı yükleyen düğüm tercih edilir)
4. Dosya kalan düğümlerden indirilir -> 6 parçadan geri birleştirilir
5. SHA-256 karşılaştırılır
```

Ölçülen iki koşu:

| Dosya | Öldürülen | Kaybolan parça | Kalan | Sonuç |
|---|---|---|---|---|
| 2 MB | yükleyen düğüm | 3 | **6** (teorik alt sınır) | bit düzeyinde aynı |
| 8 MB | yükleyen düğüm | 2 | 7 | bit düzeyinde aynı |

İlk koşu, RS(6,3)'ün tolere edebileceği azami kayıpta gerçekleşmiştir: bir
parça daha kaybedilse kurtarma matematiksel olarak imkânsız olurdu.

Betikler: `scripts/killer-demo.ps1` (Windows), `scripts/killer-demo.sh` (Linux).

---

## 5. Ölçek davranışı

### 5.1 Yöntem

Ölçüm düzeneği (`scripts/scale-test.ps1`) N düğüm başlatır ve şunları ölçer:
lider seçim süresi, lider kararlılığı (gözlem penceresinde seçim turu sayısı),
küme yakınsaması, yazma gecikmesi (p50/p95) ve saniyedeki mesaj sayısı.

Tüm düğümler tek makinede çalıştığından aralarında ağ gecikmesi yoktur. Oysa
incelenmek istenen bozulma mekanizması tam olarak gecikmeye bağlıdır. Bu
nedenle sisteme yapay gecikme enjeksiyonu eklenmiştir
(`simulated_latency_ms`): alınan her çerçeveye sabit bir gecikme uygulanır.

> **Yöntem sınırı:** Bu bir gecikme enjeksiyonudur, ağ simülasyonu değildir.
> Paket kaybı, gecikme dalgalanması (jitter), bant genişliği sınırı ve yeniden
> sıralama modellenmemiştir. Yalnızca yayılma gecikmesi değişkeni izole
> edilmiştir.

### 5.2 Hipotez

Raft'ta her karar için üyelerin yarısından fazlasının onayı gerekir: 3 üyede 2,
21 üyede 11 onay. Seçim için tanınan süre ise koddaki sabit bir aralıktır
(400–800 ms). Üye sayısı arttıkça bu pencerede yeterli onay toplamak
zorlaşacağı, dolayısıyla seçimin tekrarlanacağı öngörülmüştür.

### 5.3 Sonuçlar

8 saniyelik gözlem penceresinde gerçekleşen lider seçim turu sayısı (1 =
kararlı):

| Yapay gecikme | Düğüm | Tüm düğümler oy kullanıyor | Yalnızca 5 düğüm oy kullanıyor |
|---|---|---|---|
| 0 ms | 10 | 1 | — |
| 200 ms | 10 | 3 | — |
| 200 ms | 20 | 6–7 | — |
| 300 ms | 10 | 6 | 3 |
| 300 ms | 20 | **12–14** | **4** |

**Bulgu 1 — hipotez doğrulandı.** Tüm düğümler oy kullandığında kararsızlık
hem gecikmeyle hem düğüm sayısıyla birlikte büyümektedir. 300 ms gecikmede
düğüm sayısı ikiye katlandığında seçim turu sayısı da yaklaşık ikiye
katlanmıştır (6 → 12–14).

**Bulgu 2 — voter sınırı etkilidir.** Oy kullanan düğüm sayısı 5'te
sabitlendiğinde kararsızlık küme boyutundan bağımsız hale gelmektedir: 10
düğümde 3, 20 düğümde 4 tur. Yani sistem, oy kullanmayan düğüm ekleyerek
büyütülebilir.

**Bulgu 3 — mesaj trafiği doğrusaldır.** Ölçülen aralıkta trafik düğüm
sayısıyla doğrusal büyümüştür (düğüm başına ~25 mesaj/sn). Yük duyurusunun
karesel bileşeni bu ölçekte baskın hale gelmemiştir.

---

## 6. Geliştirme sürecinde bulunan ve düzeltilen kritik hatalar

Bu bölüm, sistemin doğruluk denetiminden geçirilmesi sırasında ortaya çıkan
ve düzeltilen hataları belgeler. Hepsi sessiz hatalardı: hata mesajı
üretmiyor, sistem sağlıklı görünmeye devam ediyordu.

### 6.1 Yetenek bilgisi yayılmıyordu — consensus fiilen çalışmıyordu

Düğümler birbirinin "oy hakkı var mı" bilgisini yalnızca UDP keşif
duyurusundan öğrenebiliyordu. Doğrudan bağlantıyla (seed, NAT, Docker) kurulan
kümelerde bu bilgi hiç ulaşmıyor, her düğüm diğerlerinin tamamını oy hakkısız
sanıyordu. Sonuç: quorum 1'e düşüyor, lider tek başına karar veriyordu — yani
gerçek anlamda consensus yoktu.

Ölçek testinde tespit edildi (20 düğümün tamamı oy hakkına sahipken günlükte
`voters=1` görülmesi). Çözüm: yetenek bilgisi el sıkışma mesajına eklendi.

### 6.2 Log sıkıştırma sonrası tüm log erişilemez hale geliyordu

Kayıt listesi konumsal olarak indeksleniyordu; sıkıştırma listenin başından
eleman sildiğinde oluşan kaymanın hesaba katılmaması nedeniyle 1000 kayıttan
sonra replikasyon sessizce duruyor ve commit edilmiş kayıtlar kayboluyordu.
Merkezi bir indeks çeviricisiyle giderildi.

### 6.3 Raft §5.4.2 ihlali — onaylanmış yazma geri alınabiliyordu

Lider, önceki dönemlerden kalan kayıtları kopya sayarak commit ediyordu. Raft
makalesinin Şekil 8 senaryosunda bu, istemciye onaylanmış bir yazmanın geri
alınmasına yol açar. Commit kuralı düzeltildi; kuralın yarattığı canlılık
boşluğu, liderin göreve başlarken kendi döneminde boş bir kayıt eklemesiyle
kapatıldı.

### 6.4 Diske yazılamayan veri "yazıldı" sayılıyordu

Kalıcılık hataları yalnızca uyarı üretiyor, işlem başarılı kabul ediliyordu.
İki sonucu vardı: (a) oyunu diske yazamayan düğüm yeniden başladığında aynı
dönemde ikinci kez oy verebilir — aynı dönemde iki lider; (b) kaydı diske
yazamayan düğüm lidere "aldım" der, lider bunu quorum'a sayar, o düğüm
çökerse onaylanmış yazma kaybolur. Artık kalıcılık hatası işlemi iptal eder.

### 6.5 Geride kalan düğüm kümeye yetişemiyordu

Sıkıştırma sonrası geride kalan bir düğümün ihtiyaç duyduğu kayıtlar silinmiş
oluyordu; yetişmesi matematiksel olarak imkânsızdı. Raft §7 durum fotoğrafı
transferi uygulandı.

### 6.6 gRPC ağ geçidi kimlik doğrulamıyordu

Ağ geçidi, arkadaki düğümlere yönetici yetkisiyle bağlanıyor ancak gelen
çağrılarda kimlik sormuyordu. Portuna erişen herkes küme üzerinde tam yetki
kazanıyordu. Kimlik doğrulama ve rol denetimi eklendi; yapılandırma eksikse
ağ geçidi başlamayı reddediyor.

### 6.7 Diğer

- Kalıcı kayıt dosyası her eklemede baştan yazılıyordu (O(N²)); yalnızca
  ekleme yapılan ayrı bir dosyaya taşındı ve `fsync` eklendi.
- Düğümler arası iç çağrılar gereksiz yere yönetici yetkisi kullanıyordu; en
  az yetki ilkesine çekildi.
- Gizli anahtar verilmeden dış arayüze açılan kurulum sessizce korumasız
  çalışıyordu; artık reddediliyor.
- WASM çalıştırmalarında çalıştırma başına bir iş parçacığı sızıyordu.

**Toplam:** Bu çalışma sırasında test sayısı 349'dan 405'e çıkarılmıştır;
eklenen testlerin tamamı yukarıdaki hataların tekrarını engellemeye yöneliktir.

---

## 7. Bilinen sınırlar

Bu bölüm bilinçli olarak ayrıntılıdır; sistemin ne olmadığını bilmek ne
olduğunu bilmek kadar önemlidir.

- **Üretimde çalışmamıştır.** Test edilen en büyük kurulum: tek makinede 20
  süreç, gerçek ağda 2 makine.
- **Konteyner çalıştıramaz.** İş yükleri WASM modülü veya yerleşik fonksiyon
  olmalıdır; mevcut bir uygulama olduğu gibi taşınamaz.
- **İstemci ile düğüm arasındaki API şifresizdir.** Düğümler arası trafiğin
  tamamı (consensus, parça yazma, parça okuma, KV yönlendirme) tek bir wire
  protokolünden gider ve TLS/QUIC yapılandırıldığında şifrelenir. Ancak
  komut satırı aracı, ağ geçidi ve `curl` gibi istemcilerin konuştuğu HTTP
  API'sinde TLS yoktur; bu bağlantılar düz metindir.
- **Şifreleme yapılandırmaya bağlıdır.** `tls.mode = "disabled"` ile
  düğümler arası taşıma da düz metindir. Gösteri betikleri bu modda çalışır;
  şifreli yol ayrı testlerle (QUIC + mTLS) doğrulanmaktadır.
- **Durum fotoğrafı bellekte biriktirilir.** Aktarım 1 MiB'lık parçalar
  hâlinde yapılır (üst sınır 256 MiB), ancak alıcı düğüm parçaları belleğe
  toplar; diske akıtmalı (streaming) aktarım yoktur.
- **KV okumaları anlık tutarlı değildir.** Yazmalar consensus'tan geçer,
  okumalar yerel kopyadan yanıtlanır.
- **Jepsen benzeri bir tutarlılık testinden geçmemiştir.** Doğruluk iddiaları
  birim/tümleştirme testlerine ve kod incelemesine dayanmaktadır.
- **Ölçek ölçümleri tek makinededir.** Gerçek ağ koşulları (paket kaybı,
  dalgalanma) modellenmemiştir.
- **Tek geliştirici tarafından yazılmıştır**, bağımsız güvenlik denetiminden
  geçmemiştir.

---

## 8. Sonuç ve gelecek çalışmalar

Zenith, veri merkezi varsayımları olmadan dayanıklı bir küme kurulabileceğini
göstermektedir. Ana iddia — bir makinenin tamamen kaybolmasına rağmen verinin
bit düzeyinde korunması — otomatik olarak ve tekrarlanabilir biçimde
doğrulanmıştır.

Ölçek çalışması, consensus tabanlı sistemlerde yaygın bir tasarım sınırını
ölçülebilir hale getirmiştir: oy kullanan üye sayısı arttıkça kararlılık
bozulur; bu sayıyı sabitlemek, sistemin oy kullanmayan düğümlerle
büyütülebilmesini sağlar.

Öncelikli gelecek çalışmalar:

1. İstemci-düğüm HTTP API'sinin TLS'e taşınması
2. Durum fotoğrafının diske akıtmalı aktarımı (bellekte biriktirmeden)
3. Gerçek ağda çok makineli ölçüm (paket kaybı ve dalgalanma dâhil)
4. Bağımsız güvenlik denetimi
5. Jepsen benzeri tutarlılık testi

---

## Ekler

- Başlangıç kılavuzu: [QUICKSTART.md](../QUICKSTART.md)
- Değişiklik kaydı: [CHANGELOG.md](../CHANGELOG.md)
- Ölçüm betiği: `scripts/scale-test.ps1`
- Gösteri betikleri: `scripts/killer-demo.ps1`, `scripts/killer-demo.sh`
