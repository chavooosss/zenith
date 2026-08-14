# Sıradan Bilgisayarlardan Kurulan Kümelerde Consensus Kararlılığı

**Düğüm sayısı arttıkça bozulan lider seçimi ve oy hakkı sınırlamasının etkisi**

**Alan:** Yazılım
**Öğrenci:** Veli Ercan
**Tarih:** Ağustos 2026

> **Poster:** Bu raporun poster hâli [`tubitak-2204a-poster.html`](tubitak-2204a-poster.html)
> dosyasındadır. Tarayıcıda açılır, Ctrl+P ile 70×100 cm dikey poster olarak
> yazdırılır. Rapordaki sayılar değişirse poster de güncellenmelidir.

---

## 1. Özet

Birden fazla bilgisayarın birlikte tek bir sistem gibi davranabilmesi için,
hangi makinenin karar vereceği konusunda anlaşmaları gerekir. Bu anlaşmaya
*consensus* denir ve en yaygın yöntemlerden biri Raft algoritmasıdır.

Bu çalışmada şu soru araştırılmıştır: **kümeye bilgisayar eklendikçe bu
anlaşma süreci nasıl bozulur, ve bu bozulma küme büyüklüğünden
ayrıştırılabilir mi?**

Soruyu ölçebilmek için Rust dili ile sıfırdan dağıtık bir sistem yazılmış
(28.133 satır, 13 modül, 426 otomatik test), içine denetimli gecikme
enjekte edilebilen bir ölçüm düzeneği eklenmiştir.

**Temel bulgu:** Tüm düğümler oy kullandığında kararsızlık hem gecikmeyle hem
düğüm sayısıyla birlikte büyümektedir; 300 ms gecikmede düğüm sayısı ikiye
katlandığında lider seçim turu sayısı da yaklaşık ikiye katlanmıştır (6 →
12–14). Buna karşılık **oy kullanan düğüm sayısı 5'te sabitlendiğinde
kararsızlık küme boyutundan bağımsız hâle gelmiştir** (10 düğümde 3 tur, 20
düğümde 4 tur). Yani sistem, oy kullanmayan düğüm ekleyerek kararlılığını
bozmadan büyütülebilmektedir.

İkincil olarak, verinin dayanıklılığı ölçülmüştür: dosya 9 parçaya bölünüp
dağıtıldığında, bir makine tamamen kaybolsa dahi dosya kalan parçalardan bit
düzeyinde aynı şekilde geri getirilmiştir.

**Anahtar kelimeler:** dağıtık sistemler, consensus, Raft, lider seçimi,
silinti kodlaması, hata toleransı

---

## 2. Giriş

### 2.1 Problemin ortaya çıkışı

Evlerde ve okullarda kullanılmayan bilgisayarlar birikmektedir: eski
dizüstüler, yenilenmiş masaüstüler, tek kart bilgisayarlar. Bunların
tek tek işlem gücü düşüktür, ancak birleştirildiklerinde anlamlı bir
hesaplama ve depolama havuzu oluştururlar.

Mevcut dağıtık sistem yazılımlarının büyük çoğunluğu (Kubernetes, Nomad,
etcd) veri merkezi varsayımlarıyla tasarlanmıştır:

| Varsayım | Ev/okul ortamındaki gerçek |
|---|---|
| Makineler aynı tip ve mimaridir | Windows, Linux, x86, ARM karışıktır |
| Makineler sürekli açıktır | Kapanır, uyur, taşınır |
| Sabit IP ve doğrudan erişim vardır | Ev ağları NAT arkasındadır |
| Sertifika altyapısı kurulmuştur | Kimse evde sertifika otoritesi işletmez |
| Sahada teknik ekip vardır | Yoktur |

Bu ortamda en kritik fark **ağ gecikmesidir**. Veri merkezinde makineler
arası gecikme milisaniyenin altındayken, ev ağlarında ve internet üzerinden
onlarca ila yüzlerce milisaniyeye çıkabilir.

### 2.2 Araştırma sorusu

Raft algoritmasında her karar için üyelerin yarısından fazlasının onayı
gerekir (3 üyede 2, 21 üyede 11). Lider seçimi için tanınan süre ise sabit
bir aralıktır. Buradan şu soru doğar:

> **Araştırma sorusu:** Ağ gecikmesi altında, kümeye düğüm eklendikçe lider
> seçiminin kararlılığı nasıl değişir? Bu bozulma küme büyüklüğünden
> ayrıştırılabilir mi?

### 2.3 Hipotez

**H1.** Üye sayısı arttıkça, tanınan seçim penceresi içinde yeterli onayı
toplamak zorlaşacak, dolayısıyla seçim tekrarlanacaktır. Kararsızlık hem
gecikmeyle hem düğüm sayısıyla artacaktır.

**H2.** Kararsızlığın kaynağı toplam düğüm sayısı değil, *oy kullanan* düğüm
sayısıdır. Oy kullanan düğüm sayısı sabitlenirse, küme büyüse bile
kararlılık korunacaktır.

### 2.4 Amaç

1. Soruyu ölçebilecek bir dağıtık sistem ve ölçüm düzeneği geliştirmek.
2. H1 ve H2 hipotezlerini denetimli koşullarda sınamak.
3. Bulgudan, sıradan bilgisayarlardan küme kurmak isteyenler için uygulanabilir
   bir tasarım önerisi çıkarmak.

---

## 3. Yöntem

### 3.1 Araştırma aracı

Soruyu ölçmek için hazır bir sistem kullanılmamış, araç sıfırdan yazılmıştır.
Bunun nedeni, ölçüm için gereken iki yeteneğin hazır sistemlerde
bulunmamasıdır: (a) oy kullanan düğüm sayısını toplam düğüm sayısından
bağımsız ayarlayabilmek, (b) ağ katmanına denetimli gecikme enjekte
edebilmek.

Geliştirilen sistemin özellikleri:

| Özellik | Değer |
|---|---|
| Dil | Rust |
| Kod boyutu | 28.133 satır |
| Modül sayısı | 13 |
| Otomatik test | 426 |
| Consensus | Raft (sıfırdan yazıldı) |
| Veri dayanıklılığı | Reed–Solomon RS(6,3) silinti kodlaması |
| Düğümler arası taşıma | QUIC / TLS, karşılıklı sertifika doğrulaması |
| Harici bağımlılık | Yok (tek çalıştırılabilir dosya) |

### 3.2 Ölçüm düzeneği

Ölçüm betiği (`scripts/scale-test.ps1`) N düğüm başlatır ve şunları ölçer:

- lider seçim süresi
- **lider kararlılığı**: gözlem penceresinde gerçekleşen seçim turu sayısı
  (1 = kararlı, çok tur = kararsız)
- küme yakınsaması
- yazma gecikmesi (p50 / p95)
- saniyedeki mesaj sayısı

Gözlem penceresi 8 saniyedir.

### 3.3 Değişkenler

| Tür | Değişken | Değerler |
|---|---|---|
| Bağımsız | Yapay ağ gecikmesi | 0, 200, 300 ms |
| Bağımsız | Düğüm sayısı | 10, 20 |
| Bağımsız | Oy kullanan düğüm sayısı | Tümü / 5 ile sınırlı |
| Bağımlı | Lider seçim turu sayısı | ölçülen |
| Kontrol | Donanım, seçim penceresi, gözlem süresi | sabit |

### 3.4 Gecikme enjeksiyonu

Tüm düğümler tek makinede çalıştığından aralarında doğal ağ gecikmesi yoktur.
Oysa incelenen bozulma mekanizması tam olarak gecikmeye bağlıdır. Bu nedenle
sisteme yapay gecikme enjeksiyonu eklenmiştir (`simulated_latency_ms`):
alınan her ağ çerçevesine sabit bir gecikme uygulanır.

### 3.5 Yöntemin sınırları

Bu bölüm bilinçli olarak açıktır; ölçümün ne olmadığını bilmek ne olduğunu
bilmek kadar önemlidir.

- Yapılan işlem bir **gecikme enjeksiyonudur, ağ simülasyonu değildir.**
  Paket kaybı, gecikme dalgalanması (jitter), bant genişliği sınırı ve
  yeniden sıralama modellenmemiştir. Yalnızca yayılma gecikmesi değişkeni
  izole edilmiştir.
- Ölçümler **tek makinede** yapılmıştır; düğümler süreç düzeyinde ayrıdır,
  fiziksel olarak değil. Gerçek ağda test edilen en büyük kurulum 2 makinedir.
- Sonuçlar tek bir donanım üzerinde alınmıştır; farklı işlemci hızlarında
  mutlak değerler değişebilir. İncelenen şey mutlak değerler değil, **eğilimdir.**
- Jepsen benzeri biçimsel bir tutarlılık testi uygulanmamıştır.

---

## 4. Bulgular

### 4.1 Lider kararlılığı

8 saniyelik gözlem penceresinde gerçekleşen lider seçim turu sayısı
(1 = kararlı):

| Yapay gecikme | Düğüm | Tüm düğümler oy kullanıyor | Yalnızca 5 düğüm oy kullanıyor |
|---|---|---|---|
| 0 ms | 10 | 1 | — |
| 200 ms | 10 | 3 | — |
| 200 ms | 20 | 6–7 | — |
| 300 ms | 10 | 6 | 3 |
| 300 ms | 20 | **12–14** | **4** |

**Bulgu 1 — H1 doğrulandı.** Tüm düğümler oy kullandığında kararsızlık hem
gecikmeyle hem düğüm sayısıyla birlikte büyümektedir. 300 ms gecikmede düğüm
sayısı ikiye katlandığında seçim turu sayısı da yaklaşık ikiye katlanmıştır
(6 → 12–14).

**Bulgu 2 — H2 doğrulandı.** Oy kullanan düğüm sayısı 5'te sabitlendiğinde
kararsızlık küme boyutundan neredeyse bağımsız hâle gelmektedir: 10 düğümde
3 tur, 20 düğümde 4 tur. Düğüm sayısı iki katına çıkarken kararsızlık artışı
%33'te kalmıştır (karşılaştırma: tüm düğümler oy kullanırken yaklaşık %100).

**Bulgu 3 — mesaj trafiği doğrusaldır.** Ölçülen aralıkta trafik düğüm
sayısıyla doğrusal büyümüştür (düğüm başına ~25 mesaj/sn). Yük duyurusunun
karesel bileşeni bu ölçekte baskın hâle gelmemiştir.

### 4.2 Veri dayanıklılığı

İkincil bulgu olarak, sistemin ana işlevsel iddiası ölçülmüştür: bir makine
tamamen kaybolduğunda veri korunuyor mu?

Yöntem:

```
1. 3 düğümlü küme kurulur
2. Dosya yüklenir -> RS(6,3) ile 9 parçaya bölünür, düğümlere dağılır
3. Bir düğüm öldürülür (dosyayı yükleyen düğüm tercih edilir)
4. Dosya kalan düğümlerden indirilir -> 6 parçadan geri birleştirilir
5. SHA-256 karşılaştırılır
```

| Dosya | Kaybolan parça | Kalan | Sonuç |
|---|---|---|---|
| 2 MB | 3 | **6** (teorik alt sınır) | bit düzeyinde aynı |
| 8 MB | 2 | 7 | bit düzeyinde aynı |

İlk koşu, RS(6,3)'ün tolere edebileceği azami kayıpta gerçekleşmiştir: bir
parça daha kaybedilse kurtarma matematiksel olarak imkânsız olurdu.

Bu doğrulama her sürekli tümleştirme (CI) koşusunda otomatik olarak
tekrarlanmaktadır; yani sonuç tek seferlik bir gösteri değil, sürekli
denetlenen bir iddiadır.

---

## 5. Sonuç ve Tartışma

### 5.1 Sonuç

Her iki hipotez de doğrulanmıştır. Ağ gecikmesi altında Raft tabanlı bir
kümede lider seçimi, düğüm sayısı arttıkça kararsızlaşmaktadır. Ancak bu
bozulmanın kaynağı **toplam düğüm sayısı değil, oy kullanan düğüm sayısıdır.**

Bunun pratik karşılığı şudur: sıradan bilgisayarlardan kurulan bir küme,
küçük ve sabit bir çekirdek grup karar verirken, geri kalan makineler yalnızca
depolama ve hesaplama katkısı sunacak biçimde büyütülebilir. Kararlılık
maliyeti ödenmeden ölçek kazanılır.

Bu sonuç literatürdeki genel Raft bilgisiyle uyumludur; bu çalışmanın katkısı,
söz konusu ilişkiyi **ev/okul ortamına yakın gecikme değerlerinde ölçmesi ve
oy hakkı sınırlamasının etkisini sayısallaştırmasıdır.**

### 5.2 Tartışma ve zayıf noktalar

- Ölçümler tek makinede yapıldığından, gerçek ağın paket kaybı ve jitter
  bileşenleri sonuca dahil değildir. Gerçek ağda kararsızlığın daha yüksek
  çıkması beklenir; yani bulgu **iyimser taraftadır.**
- 10 ve 20 düğüm iki veri noktasıdır; eğilimi göstermek için yeterli, eğrinin
  biçimini belirlemek için değil.
- Oy kullanan düğüm sayısı 5 olarak seçilmiştir; en uygun değerin ne olduğu
  bu çalışmada araştırılmamıştır.

### 5.3 Öneriler ve gelecek çalışmalar

1. Ölçümleri gerçek bir yerel ağda, en az 5 fiziksel makineyle tekrarlamak.
2. Paket kaybı ve jitter enjeksiyonu ekleyerek modeli gerçeğe yaklaştırmak.
3. Oy kullanan düğüm sayısının en uygun değerini (küme boyutuna göre)
   araştırmak.
4. Seçim penceresini sabit tutmak yerine ölçülen gecikmeye göre uyarlayan bir
   mekanizma denemek ve kararsızlığı bu yolla azaltmayı sınamak.

---

## 6. Kaynaklar

1. Ongaro, D. & Ousterhout, J. (2014). *In Search of an Understandable
   Consensus Algorithm (Extended Version)*. Stanford University.
   — Raft algoritmasının özgün tanımı; lider seçimi (§5.2), log eşleşmesi
   (§5.3), güvenlik kısıtı (§5.4.2) ve anlık görüntü aktarımı (§7) bu
   kaynaktan uygulanmıştır.
2. Reed, I. S. & Solomon, G. (1960). *Polynomial Codes Over Certain Finite
   Fields*. Journal of the Society for Industrial and Applied Mathematics.
   — RS(6,3) silinti kodlamasının matematiksel temeli.
3. Lamport, L. (1998). *The Part-Time Parliament*. ACM Transactions on
   Computer Systems. — Consensus probleminin klasik tanımı.
4. Iyengar, J. & Thomson, M. (2021). *RFC 9000: QUIC — A UDP-Based Multiplexed
   and Secure Transport*. IETF. — Düğümler arası taşıma katmanı.

---

## Ekler

**Ek A — Kaynak kod ve ölçüm düzeneği**
Ölçüm betiği: `scripts/scale-test.ps1`
Dayanıklılık gösterisi: `scripts/killer-demo.ps1` (Windows),
`scripts/killer-demo.sh` (Linux)

**Ek B — Ayrıntılı teknik rapor**
Mimari, modül ayrımı, geliştirme sürecinde bulunan ve düzeltilen kritik
hatalar ve bilinen sınırlar için: `docs/teknik-rapor.md`
