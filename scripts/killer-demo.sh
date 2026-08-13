#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
#  Zenith — Killer Demo
#
#  Tek komutla kanıt: dosyan cihazlara dağılır, cihaz ölse de yaşar.
#
#  1. Lokalde 3 node'luk grid kurulur (Docker gerekmez)
#  2. 2MB'lık dosya yüklenir → RS(6,3) ile 9 shard'a bölünür, node'lara dağılır
#  3. Dosyayı yükleyen node ÖLDÜRÜLÜR → o node'un ~3 shard'ı yok olur
#  4. Cluster'da 6/9 shard kalır (RS(6,3): 3 shard kaybına tolerans)
#  5. Dosya kalan 6 shard'dan bit-perfect indirilir — SHA-256 doğrulamalı
#
#  Kullanım: ./scripts/killer-demo.sh
# ═══════════════════════════════════════════════════════════════
set -euo pipefail

CYAN='\033[0;36m'; GREEN='\033[0;32m'; RED='\033[0;31m'
YELLOW='\033[1;33m'; BOLD='\033[1m'; NC='\033[0m'

step() { echo -e "\n${CYAN}━━━ $* ━━━${NC}"; }
ok()   { echo -e "  ${GREEN}✓${NC} $*"; }
die()  { echo -e "  ${RED}✗ $*${NC}"; echo -e "  loglar: $WORK"; exit 1; }

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Taşıma protokolü: tcp (varsayılan) veya quic — ZENITH_TRANSPORT ile seçilir.
TRANSPORT="${ZENITH_TRANSPORT:-tcp}"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/zenith-demo.XXXXXX")"
API_BASE=18080   # node1=18080 node2=18081 node3=18082
COMM_BASE=17000
DISC_BASE=15005
PIDS=()

cleanup() {
    for pid in "${PIDS[@]:-}"; do kill -9 "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT

# --- Binary: release ve debug'dan en yenisini seç (bayat binary tuzağı) ---
BIN=""
REL="$ROOT/target/release/zenith-node"
DBG="$ROOT/target/debug/zenith-node"
if [ -x "$REL" ] && [ -x "$DBG" ]; then
    [ "$REL" -nt "$DBG" ] && BIN="$REL" || BIN="$DBG"
elif [ -x "$REL" ]; then BIN="$REL"
elif [ -x "$DBG" ]; then BIN="$DBG"
fi
if [ -z "$BIN" ]; then
    step "Derleniyor (ilk sefer birkaç dakika sürebilir)"
    (cd "$ROOT" && cargo build -p zenith-node)
    BIN="$DBG"
fi

# En yenisini seçmek yetmez: iki binary de kaynaktan eski olabilir. O durumda
# gösteri, test edilmemiş bir değişiklikle YEŞİL yanar — yanıltıcı sonuç.
# Sadece binary'ye giren kaynaklar: crates/*/src altındaki .rs ve Cargo.toml.
# tests/ ve benches/ hariç — onları değiştirmek node binary'sini değiştirmez,
# sayarsak yanlış alarm verir ve uyarı ciddiye alınmaz hale gelir.
NEWEST_SRC=$(find "$ROOT/crates" -type d \( -name tests -o -name benches \) -prune -o \
                  -type f \( -name '*.rs' -o -name 'Cargo.toml' \) -newer "$BIN" -print -quit \
                  2>/dev/null || true)
if [ -z "$NEWEST_SRC" ] && [ "$ROOT/Cargo.toml" -nt "$BIN" ]; then
    NEWEST_SRC="$ROOT/Cargo.toml"
fi
if [ -n "$NEWEST_SRC" ]; then
    echo ""
    echo "BAŞARISIZ: binary kaynak koddan eski — gösteri yanıltıcı olurdu."
    echo "  binary : $BIN"
    echo "  kaynak : $NEWEST_SRC (daha yeni)"
    echo ""
    echo "Önce derleyin:"
    echo "  cargo build --release -p zenith-node"
    echo ""
    exit 1
fi

echo -e "${BOLD}"
echo "═══════════════════════════════════════════════════════════"
echo "  Zenith Killer Demo (transport: $TRANSPORT)"
echo "  \"Cihaz ölür, dosya yaşar\" — Reed-Solomon RS(6,3)"
echo "═══════════════════════════════════════════════════════════"
echo -e "${NC}"

# --- Port ön-kontrolü: kirli ortamda başlamak yanıltıcı sonuç üretir ---
for p in $API_BASE $((API_BASE+1)) $((API_BASE+2)) \
         $COMM_BASE $((COMM_BASE+1)) $((COMM_BASE+2)); do
    if ss -tln 2>/dev/null | grep -q ":$p\b"; then
        echo -e "${RED}✗ port $p dolu — eski bir zenith-node kalmış olabilir.${NC}"
        echo "  temizlemek için: pkill -x zenith-node"
        exit 1
    fi
done

# --- 1. Grid kur ---
step "1/5 — 3 node'luk lokal grid kuruluyor"
for i in 1 2 3; do
    mkdir -p "$WORK/node$i"
    seeds=""
    for j in 1 2 3; do
        [ "$i" -eq "$j" ] && continue
        [ -n "$seeds" ] && seeds="$seeds, "
        seeds="$seeds\"127.0.0.1:$((COMM_BASE + j - 1))\""
    done
    cat > "$WORK/node$i/node.toml" <<EOF
jwt_secret = "zenith-killer-demo-secret-key-minimum-32-chars"
node_name = "demo-node-$i"
api_port = $((API_BASE + i - 1))
comm_port = $((COMM_BASE + i - 1))
discovery_port = $((DISC_BASE + i - 1))
bind_addr = "127.0.0.1"
advertise_addr = "127.0.0.1"
drain_timeout_ms = 500
transport = "$TRANSPORT"
seed_peers = [$seeds]

[tls]
mode = "disabled"
EOF
    (
        cd "$WORK/node$i"
        RUST_LOG="zenith_node=info,zenith_api=info,zenith_consensus=info" \
            nohup "$BIN" --config node.toml start > node.log 2>&1 &
        echo $! > pid
    )
    PIDS+=("$(cat "$WORK/node$i/pid")")
    ok "node$i başladı (api: $((API_BASE + i - 1)))"
done

step "2/5 — Lider seçimi bekleniyor (bootstrap grace ~10s)"
for _ in $(seq 1 30); do
    if cat "$WORK"/node*/node.log 2>/dev/null | grep -q "became leader"; then break; fi
    sleep 2
done
cat "$WORK"/node*/node.log | grep -q "became leader" || die "lider seçilemedi"
LEADERS=$(cat "$WORK"/node*/node.log | grep -c "became leader")
[ "$LEADERS" -eq 1 ] || die "birden fazla lider ($LEADERS) — split-brain!"
ok "tek lider seçildi (quorum ile)"
sleep 3
# Token: node açılışta veri dizinine yazar. Bulunamazsa log'dan ayıkla —
# demo'nun token yüzünden düşmesi anlamsız olur.
TOKEN=$(cat "$WORK/node1/data/zenith_token" 2>/dev/null || true)
if [ -z "$TOKEN" ]; then
    TOKEN=$(grep -o 'token=eyJ[^[:space:]]*' "$WORK"/node1/node.log | head -1 | cut -d= -f2)
fi
[ -n "$TOKEN" ] || die "token ne dosyadan ne log'dan alınabildi"

# --- 3. Dosya yükle ---
step "3/5 — 2MB dosya yükleniyor (node2 üzerinden)"
head -c 2097152 /dev/urandom > "$WORK/anilar.bin"
ORIG=$(sha256sum "$WORK/anilar.bin" | awk '{print $1}')
echo "  orijinal SHA-256: ${ORIG:0:16}…"
RESP=$(curl -s -m 60 -X PUT -H "Authorization: Bearer $TOKEN" \
    --data-binary @"$WORK/anilar.bin" \
    "http://127.0.0.1:$((API_BASE + 1))/v1/files/anilar.bin")
echo "$RESP" | grep -q "$ORIG" || die "yükleme başarısız: $RESP"
ok "yüklendi → RS(6,3) ile 9 shard'a bölündü (6 veri + 3 parity)"
sleep 4
for i in 1 2 3; do
    n=$(find "$WORK/node$i" -name chunk.data 2>/dev/null | wc -l)
    echo "  node$i diskinde $n shard"
done

# --- 4. Node öldür ---
# Tek-kopya RS(6,3) tam 3 shard kaybına dayanır. 9 shard 3 node'a dağıldığında
# en az bir node ≤3 shard tutar (ortalama 3). O node'u öldürürüz — origin
# (node2, dosyayı yükleyen) uygunsa onu tercih ederiz (en çarpıcı senaryo).
step "4/5 — Bir node ÖLDÜRÜLÜYOR 💀"
declare -A SHARDS
for i in 1 2 3; do SHARDS[$i]=$(find "$WORK/node$i" -name chunk.data 2>/dev/null | wc -l); done
if [ "${SHARDS[2]}" -le 3 ]; then
    KILL=2; KILL_DESC="dosyayı yükleyen node2"
else
    # node2 dengesiz biçimde >3 tutuyor — en az shard tutan node'u seç.
    KILL=1; [ "${SHARDS[3]}" -lt "${SHARDS[$KILL]}" ] && KILL=3
    KILL_DESC="node$KILL"
fi
LOST=${SHARDS[$KILL]}
kill -9 "$(cat "$WORK/node$KILL/pid")"
sleep 2
SURV=""; for i in 1 2 3; do [ "$i" -ne "$KILL" ] && SURV="$SURV $i"; done
ALIVE=0; for i in $SURV; do ALIVE=$((ALIVE + SHARDS[$i])); done
ok "$KILL_DESC öldü — $(pgrep -x zenith-node | wc -l) node hayatta"
ok "öldürülen node'un tuttuğu $LOST shard yok oldu — cluster genelinde $ALIVE/9 shard yaşıyor"
[ "$ALIVE" -ge 6 ] || die "6'dan az shard kaldı — kurtarılamaz (beklenmedik dağılım)"

# --- 5. İndir ve doğrula ---
step "5/5 — Dosya kalan node'lardan indiriliyor (6 shard'la RS decode)"
FAIL=0
for i in $SURV; do
    OUT="$WORK/indirilen-node$i.bin"
    # -f YOK ama HTTP kodunu ayrıca alıyoruz: curl'ü çıplak bırakırsak sunucu
    # 404 + JSON hata gövdesi döndüğünde o gövdenin hash'i alınır ve sonuç
    # "hash uyuşmuyor" diye görünür. Bu iki bambaşka arızayı (indirme
    # başarısız / veri bozuk) aynı mesaja indirger ve teşhisi yanıltır.
    CODE=$(curl -s -m 60 -o "$OUT" -w '%{http_code}' \
        -H "Authorization: Bearer $TOKEN" \
        "http://127.0.0.1:$((API_BASE + i - 1))/v1/files/anilar.bin/download" \
        || echo "000")

    if [ "$CODE" != "200" ]; then
        echo -e "  ${RED}✗ node$i: indirme başarısız (HTTP $CODE)${NC}"
        echo "      sunucu yanıtı: $(head -c 200 "$OUT" 2>/dev/null)"
        FAIL=1
        continue
    fi

    H=$(sha256sum "$OUT" | awk '{print $1}')
    if [ "$H" = "$ORIG" ]; then
        ok "node$i: dosya bit-perfect indirildi (SHA-256 birebir)"
    else
        echo -e "  ${RED}✗ node$i: VERİ BOZUK — indirme başarılı ama hash farklı${NC}"
        echo "      beklenen: $ORIG"
        echo "      gelen   : $H"
        echo "      boyut   : $(wc -c < "$OUT") bayt"
        FAIL=1
    fi
done
[ "$FAIL" -eq 0 ] || die "demo başarısız"

echo -e "\n${GREEN}${BOLD}"
echo "═══════════════════════════════════════════════════════════"
echo "  ✓ KANIT TAMAM"
echo "  1 node (cluster'ın 1/3'ü) öldü, shard'ları gitti →"
echo "  dosya kalan 6 shard'dan bit-perfect kurtarıldı."
echo "  Eski cihazların artık tek bir dayanıklı grid."
echo "═══════════════════════════════════════════════════════════"
echo -e "${NC}"
rm -rf "$WORK"
