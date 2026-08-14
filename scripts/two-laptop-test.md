# Zenith — İki Laptop Gerçek Dünya Testi

Bugünkü kod (QUIC transport + mTLS + phi + predictive + kalıcı Raft + rejoin
+ HashRing) iki fiziksel makine arasında, gerçek WiFi üzerinde test edilir.
Haziran'daki test eski koddu (TCP, bu düzeltmeler yoktu) — bu, yeni sistemin
ilk gerçek-donanım doğrulaması.

## Senaryo A — Aynı WiFi (LAN, en basit başlangıç)

Her iki laptop aynı router'a bağlı. NAT traversal'a gerek yok; QUIC + mTLS
doğrudan LAN üzerinde test edilir.

### PC1 (bu makine — 192.168.1.110)

```bash
cd ~/KODLAR/zenith
git pull                       # en güncel kod
cargo build --release -p zenith-node

mkdir -p /tmp/ztest && cat > /tmp/ztest/pc1.toml <<'EOF'
jwt_secret = "iki-laptop-ortak-secret-minimum-32-karakter"
node_name = "pc1"
api_port = 8080
comm_port = 7000
discovery_port = 5005
bind_addr = "0.0.0.0"
advertise_addr = "192.168.1.110"
transport = "quic"
seed_peers = []

[tls]
mode = "dev"
EOF

./target/release/zenith-node --config /tmp/ztest/pc1.toml start
# Loglardan başlangıç JWT token'ını not al (token=eyJ...)
```

### PC2 (ikinci Zorin laptop)

`<PC2_IP>` = PC2'nin `ip addr` çıktısındaki WiFi adresi. `advertise_addr`'ı
ona göre değiştir. `seed_peers`'a PC1'in adresini yaz.

```bash
cd ~/KODLAR/zenith
git pull
cargo build --release -p zenith-node

mkdir -p /tmp/ztest && cat > /tmp/ztest/pc2.toml <<'EOF'
jwt_secret = "iki-laptop-ortak-secret-minimum-32-karakter"
node_name = "pc2"
api_port = 8080
comm_port = 7000
discovery_port = 5005
bind_addr = "0.0.0.0"
advertise_addr = "<PC2_IP>"
transport = "quic"
seed_peers = ["192.168.1.110:7000"]

[tls]
mode = "dev"
EOF

./target/release/zenith-node --config /tmp/ztest/pc2.toml start
```

### Doğrulama (herhangi bir laptopta)

```bash
TOKEN=<loglardan-alınan-token>

# İki node da görünüyor mu?
curl -sk https://localhost:8080/v1/cluster -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# Dosya: PC1'e yükle, PC2'den indir (QUIC + erasure coding gerçek ağda)
head -c 2000000 /dev/urandom > /tmp/ztest/foto.bin
sha256sum /tmp/ztest/foto.bin
curl -k -X PUT https://192.168.1.110:8080/v1/files/foto.bin \
  -H "Authorization: Bearer $TOKEN" --data-binary @/tmp/ztest/foto.bin
# PC2'de:
curl -k https://localhost:8080/v1/files/foto.bin/download \
  -H "Authorization: Bearer $TOKEN" -o /tmp/ztest/inen.bin
sha256sum /tmp/ztest/inen.bin   # aynı SHA olmalı

# Fault tolerance: PC2'yi kapat, PC1 lider kalmalı, ~5sn'de phi ile "dead"
# görmeli (loglarda "phi eşiği aşıldı"). PC2'yi geri aç → rejoin (livelock yok).
```

### Yanlış secret testi (mTLS kanıtı)

PC2'de `jwt_secret`'ı değiştirip başlat → grid'e GİREMEMELİ (PC1 3/3 yerine
2/2... aslında PC1 tek kalır, PC2 kendi başına). Bu, "secret = grid üyeliği"
mTLS modelinin gerçek donanımdaki kanıtı.

## Senaryo B — İki ayrı ağ (gerçek NAT traversal)

PC2'yi telefon hotspot'una bağla (PC1 ev WiFi'ında kalsın) → iki ayrı NAT.
Config'lere `nat_traversal = true` ekle. Node açılışta loglarda
`STUN: public endpoint keşfedildi` yazmalı. İki NAT arkasında bağlantı
kurulursa hole punching çalışıyor demektir.

> Not: Ev NAT'ının tipine bağlı (full-cone çalışır, symmetric zorlanabilir).
> Bu senaryo hole-punch mekanizmasının gerçek dünyadaki sınırını gösterir.

## Toplanacak gözlemler

- Lider seçim süresi, WiFi'da handshake gecikmesi
- phi false-positive var mı (WiFi jitter'ında) — bugün localhost'ta kalibre edildi
- QUIC'in paket kaybındaki davranışı (TCP'ye göre)
- Dosya transfer hızı (gerçek WiFi bant genişliği)
