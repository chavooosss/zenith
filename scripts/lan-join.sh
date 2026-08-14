#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
#  Zenith — LAN Join (tek komut)
#
#  Bir Zenith node'unu aynı WiFi'daki mevcut grid'e katar:
#  kendi LAN IP'sini otomatik bulur, release binary'yi derler,
#  config yazar, (gerekirse) firewall açar ve node'u başlatır.
#
#  Kullanım:
#    ./scripts/lan-join.sh <node-adı> <seed-ip:port>
#  Örnek (PC2, PC1'e katılır):
#    ./scripts/lan-join.sh pc2 192.168.1.110:7000
#
#  Seed'i boş bırakırsan ilk (seed) node olur:
#    ./scripts/lan-join.sh pc1 ""
# ═══════════════════════════════════════════════════════════════
set -euo pipefail

NAME="${1:-$(hostname)}"
SEED="${2:-}"
SECRET="${ZENITH_SECRET:-iki-laptop-ortak-secret-minimum-32-karakter}"
COMM_PORT="${ZENITH_COMM_PORT:-7000}"
API_PORT="${ZENITH_API_PORT:-8080}"
DISC_PORT="${ZENITH_DISC_PORT:-5005}"

CYAN='\033[0;36m'; GREEN='\033[0;32m'; RED='\033[0;31m'; BOLD='\033[1m'; NC='\033[0m'
step() { echo -e "\n${CYAN}━━━ $* ━━━${NC}"; }
ok()   { echo -e "  ${GREEN}✓${NC} $*"; }
die()  { echo -e "  ${RED}✗ $*${NC}"; exit 1; }

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# ── 1. Kendi IP'sini bul — internete çıkan interface'in adresi ──
# `ip route get` default route'un kaynak IP'sini verir: Docker/libvirt
# köprülerini (172.17-31.x) değil, gerçek WiFi/hotspot adresini seçer.
step "1/5 — IP tespit ediliyor (internet çıkışı)"
MY_IP="$(ip -4 route get 1.1.1.1 2>/dev/null | grep -oP 'src \K[\d.]+' | head -1)"
[ -n "$MY_IP" ] || MY_IP="$(ip -4 addr show 2>/dev/null | grep -oP 'inet \K[\d.]+' \
    | grep -E '^(192\.168|10\.)\.' | head -1)"
[ -n "$MY_IP" ] || die "IP bulunamadı — ağa bağlı mısın?"
ok "bu makine: $MY_IP (internet çıkış interface'i)"

# ── 2. Derle ──
step "2/5 — release binary derleniyor (ilk sefer birkaç dakika)"
cargo build --release -p zenith-node 2>&1 | tail -1
BIN="$ROOT/target/release/zenith-node"
[ -x "$BIN" ] || die "binary derlenemedi"
ok "binary hazır"

# ── 3. Config yaz ──
step "3/5 — config yazılıyor"
CFG="/tmp/ztest-$NAME.toml"
mkdir -p /tmp/ztest
seed_line="seed_peers = []"
[ -n "$SEED" ] && seed_line="seed_peers = [\"$SEED\"]"
# ZENITH_NAT=1 → nat_traversal (STUN public adres keşfi, farklı ağlar için).
nat_line="nat_traversal = false"
[ "${ZENITH_NAT:-0}" = "1" ] && nat_line="nat_traversal = true"
cat > "$CFG" <<EOF
jwt_secret = "$SECRET"
node_name = "$NAME"
api_port = $API_PORT
comm_port = $COMM_PORT
discovery_port = $DISC_PORT
bind_addr = "0.0.0.0"
advertise_addr = "$MY_IP"
transport = "quic"
$nat_line
$seed_line

[tls]
mode = "dev"
EOF
ok "config: $CFG (advertise=$MY_IP, seed=${SEED:-yok})"

# ── 4. Firewall (yalnızca ufw aktifse) ──
step "4/5 — firewall kontrolü"
if command -v ufw >/dev/null && sudo ufw status 2>/dev/null | grep -qi "etkin\|active"; then
    sudo ufw allow "$COMM_PORT/udp" >/dev/null 2>&1 || true
    sudo ufw allow "$API_PORT/tcp" >/dev/null 2>&1 || true
    ok "ufw'de $COMM_PORT/udp + $API_PORT/tcp açıldı"
else
    ok "ufw pasif — firewall engeli yok"
fi

# ── 5. Başlat ──
step "5/5 — node başlatılıyor"
pkill -x zenith-node 2>/dev/null || true
sleep 1
LOG="/tmp/ztest-$NAME.log"
RUST_LOG="zenith_node=info,zenith_net=info,zenith_consensus=info" \
    nohup "$BIN" --config "$CFG" start > "$LOG" 2>&1 &
sleep 8

TOKEN="$(sed 's/\x1b\[[0-9;]*m//g' "$LOG" | grep -o 'token=eyJ[A-Za-z0-9._-]*' | head -1 | cut -d= -f2-)"
echo -e "${GREEN}${BOLD}"
echo "═══════════════════════════════════════════════════════════"
echo "  ✓ $NAME başladı — $MY_IP:$COMM_PORT (QUIC)"
echo "═══════════════════════════════════════════════════════════${NC}"
echo "  API   : https://$MY_IP:$API_PORT"
echo "  Log   : tail -f $LOG"
echo "  Token : $TOKEN"
echo
echo "  Cluster durumu:"
echo "    curl -sk https://127.0.0.1:$API_PORT/v1/cluster -H \"Authorization: Bearer \$TOKEN\" | python3 -m json.tool"
