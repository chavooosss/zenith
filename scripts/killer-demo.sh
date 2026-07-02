#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
#  Zenith — Killer Demo
#
#  Tek komutla kanıt: dosyan cihazlara dağılır, cihaz ölse de yaşar.
#
#  1. Lokalde 3 node'luk grid kurulur (Docker gerekmez)
#  2. 2MB'lık dosya yüklenir → RS(6,3) ile 9 shard'a bölünür
#  3. Dosyayı yükleyen node ÖLDÜRÜLÜR
#  4. Kalan node'un diskinden 3 shard SİLİNİR (cluster'da 6/9 kalır)
#  5. Dosya yine bit-perfect indirilir — SHA-256 doğrulamalı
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

echo -e "${BOLD}"
echo "═══════════════════════════════════════════════════════════"
echo "  Zenith Killer Demo"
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
step "1/6 — 3 node'luk lokal grid kuruluyor"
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

step "2/6 — Lider seçimi bekleniyor (bootstrap grace ~10s)"
for _ in $(seq 1 30); do
    if cat "$WORK"/node*/node.log 2>/dev/null | grep -q "became leader"; then break; fi
    sleep 2
done
cat "$WORK"/node*/node.log | grep -q "became leader" || die "lider seçilemedi"
LEADERS=$(cat "$WORK"/node*/node.log | grep -c "became leader")
[ "$LEADERS" -eq 1 ] || die "birden fazla lider ($LEADERS) — split-brain!"
ok "tek lider seçildi (quorum ile)"
sleep 3
TOKEN=$(cat /tmp/zenith_token)

# --- 3. Dosya yükle ---
step "3/6 — 2MB dosya yükleniyor (node2 üzerinden)"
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
step "4/6 — Dosyayı yükleyen node2 ÖLDÜRÜLÜYOR 💀"
kill -9 "$(cat "$WORK/node2/pid")"
sleep 2
ok "node2 öldü — $(pgrep -x zenith-node | wc -l) node hayatta"

# --- 5. Shard sil ---
step "5/6 — Hayatta kalan node'un diskinden 3 shard SİLİNİYOR 🔥"
# Replicator shard kopyalarını hangi survivor'a dağıttıysa oradan sil —
# amaç cluster genelinde 9 shard'dan yalnızca 6'sını bırakmak.
TARGET=""; BEST=0
for i in 1 3; do
    n=$(find "$WORK/node$i" -name chunk.data 2>/dev/null | wc -l)
    if [ "$n" -gt "$BEST" ]; then BEST=$n; TARGET=$i; fi
done
[ -n "$TARGET" ] || die "hiçbir survivor'da shard yok — replikasyon çalışmamış"
find "$WORK/node$TARGET" -name chunk.data 2>/dev/null | head -3 | while read -r f; do
    rm -rf "$(dirname "$f")"
done
ALIVE=$(find "$WORK/node1" "$WORK/node3" -name chunk.data 2>/dev/null | wc -l)
ok "node$TARGET diskinden 3 shard silindi — cluster genelinde $ALIVE/9 shard yaşıyor"
[ "$ALIVE" -ge 6 ] || die "6'dan az shard kaldı — demo kurgusu bozuldu"

# --- 6. İndir ve doğrula ---
step "6/6 — Dosya kalan node'lardan indiriliyor"
FAIL=0
for i in 1 3; do
    H=$(curl -s -m 60 -H "Authorization: Bearer $TOKEN" \
        "http://127.0.0.1:$((API_BASE + i - 1))/v1/files/anilar.bin/download" \
        | sha256sum | awk '{print $1}')
    if [ "$H" = "$ORIG" ]; then
        ok "node$i: dosya bit-perfect indirildi (SHA-256 birebir)"
    else
        echo -e "  ${RED}✗ node$i: hash uyuşmuyor${NC}"; FAIL=1
    fi
done
[ "$FAIL" -eq 0 ] || die "demo başarısız"

echo -e "\n${GREEN}${BOLD}"
echo "═══════════════════════════════════════════════════════════"
echo "  ✓ KANIT TAMAM"
echo "  1 node öldü + 3 shard silindi → dosya hâlâ sağlam."
echo "  Eski cihazların artık tek bir dayanıklı grid."
echo "═══════════════════════════════════════════════════════════"
echo -e "${NC}"
rm -rf "$WORK"
