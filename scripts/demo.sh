#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
#  Zenith Grid OS — Interactive Demo
#  Distributed computing platform from scratch in Rust.
#
#  Prerequisite: docker compose up -d && sleep 45
#  Usage: ./scripts/demo.sh
# ═══════════════════════════════════════════════════════════════
set -euo pipefail

CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BOLD='\033[1m'
NC='\033[0m'

NODE1="https://localhost:9081"
NODE2="https://localhost:9082"

step()  { echo -e "\n${CYAN}━━━ $* ━━━${NC}"; }
info()  { echo -e "${BOLD}$*${NC}"; }
pause() { echo -e "${YELLOW}[Enter'a bas]${NC}"; read -r; }

# --- Token ---
TOKEN=$(docker logs zenith-node-1 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep "token=" | awk -F'token=' '{print $2}' | awk '{print $1}' | head -1)
if [ -z "$TOKEN" ]; then
    echo "Token bulunamadı. Önce cluster'ı başlat: docker compose up -d"
    exit 1
fi

acurl() { curl -sk -H "Authorization: Bearer $TOKEN" "$@"; }

echo -e "${BOLD}"
echo "═══════════════════════════════════════════════════════════"
echo "  Zenith Grid OS — Interactive Demo"
echo "  Distributed Computing Platform"
echo "═══════════════════════════════════════════════════════════"
echo -e "${NC}"

# --- 1. Cluster Health ---
step "1/7 — Cluster Health"
info "3 node'lu cluster'ın durumunu kontrol ediyoruz..."
echo
for port in 9081 9082 9083; do
    resp=$(curl -sk "https://localhost:${port}/health")
    echo "  Node :${port} → $(echo "$resp" | python3 -m json.tool 2>/dev/null || echo "$resp")"
done
pause

# --- 2. Functions ---
step "2/7 — Available Functions"
info "Cluster'daki tüm çalıştırılabilir fonksiyonlar:"
echo
acurl "$NODE1/v1/functions" | python3 -m json.tool 2>/dev/null || acurl "$NODE1/v1/functions"
pause

# --- 3. Task Execution ---
step "3/7 — Task Execution"
info "Ping görevi gönderiyoruz..."
echo
echo "  Request:  POST /v1/tasks {\"command\":\"ping\",\"input\":\"\"}"
RESP=$(acurl -X POST "$NODE1/v1/tasks" -H "Content-Type: application/json" -d '{"command":"ping","input":""}')
echo "  Response: $RESP"
echo
info "SHA256 hash hesaplatıyoruz..."
echo "  Request:  POST /v1/tasks {\"command\":\"sha256\",\"input\":\"hello zenith\"}"
RESP=$(acurl -X POST "$NODE1/v1/tasks" -H "Content-Type: application/json" -d '{"command":"sha256","input":"hello zenith"}')
echo "  Response: $RESP"
echo
info "Metin büyütme..."
echo "  Request:  POST /v1/tasks {\"command\":\"upcase\",\"input\":\"distributed computing\"}"
RESP=$(acurl -X POST "$NODE1/v1/tasks" -H "Content-Type: application/json" -d '{"command":"upcase","input":"distributed computing"}')
echo "  Response: $RESP"
pause

# --- 4. KV Store ---
step "4/7 — Distributed KV Store"
info "Key-value deposuna veri yazıyoruz..."
echo
echo "  PUT /v1/kv/greeting → 'Hello from Zenith Grid OS!'"
acurl -X PUT "$NODE1/v1/kv/greeting" -d 'Hello from Zenith Grid OS!'
echo "  ✓ Yazıldı"
echo
echo "  PUT /v1/kv/config/db → 'postgresql://localhost:5432'"
acurl -X PUT "$NODE1/v1/kv/config/db" -d 'postgresql://localhost:5432'
echo "  ✓ Yazıldı"
echo
echo "  PUT /v1/kv/config/cache → 'redis://localhost:6379'"
acurl -X PUT "$NODE1/v1/kv/config/cache" -d 'redis://localhost:6379'
echo "  ✓ Yazıldı"
echo
info "Veriyi okuyoruz..."
echo "  GET /v1/kv/greeting →"
acurl "$NODE1/v1/kv/greeting" | python3 -m json.tool 2>/dev/null || acurl "$NODE1/v1/kv/greeting"
echo
info "Prefix ile listeliyoruz..."
echo "  GET /v1/kv?prefix=config/ →"
acurl "$NODE1/v1/kv?prefix=config/" | python3 -m json.tool 2>/dev/null || acurl "$NODE1/v1/kv?prefix=config/"
echo
info "Temizlik — key siliyoruz..."
acurl -X DELETE "$NODE1/v1/kv/greeting" > /dev/null
acurl -X DELETE "$NODE1/v1/kv/config/db" > /dev/null
acurl -X DELETE "$NODE1/v1/kv/config/cache" > /dev/null
echo "  ✓ 3 key silindi"
pause

# --- 5. Multi-Node ---
step "5/7 — Multi-Node Verification"
info "Farklı node'lara görev gönderiyoruz..."
echo
echo "  Node 1 (9081) → echo"
R1=$(acurl -X POST "$NODE1/v1/tasks" -H "Content-Type: application/json" -d '{"command":"echo","input":"from node 1"}')
echo "    $R1"
echo
echo "  Node 2 (9082) → wordcount"
R2=$(acurl -X POST "$NODE2/v1/tasks" -H "Content-Type: application/json" -d '{"command":"wordcount","input":"zenith grid os distributed computing"}')
echo "    $R2"
pause

# --- 6. Metrics ---
step "6/7 — Prometheus Metrics"
info "Node 1 metrikleri (ilk 15 satır):"
echo
curl -sk "$NODE1/metrics" | head -15
echo "  ..."
pause

# --- 7. Summary ---
step "7/7 — Summary"
echo
echo -e "${GREEN}Zenith Grid OS Demo Tamamlandı!${NC}"
echo
echo "  Bu demo'da gördükleriniz:"
echo "    ✓ 3-node distributed cluster (Docker)"
echo "    ✓ JWT authenticated REST API"
echo "    ✓ 11 built-in task functions"
echo "    ✓ Distributed KV store (put/get/delete/list)"
echo "    ✓ Multi-node task execution"
echo "    ✓ Prometheus metrics"
echo
echo "  Ayrıca arka planda çalışan:"
echo "    • Raft consensus (leader election)"
echo "    • mTLS encrypted transport"
echo "    • UDP peer discovery"
echo "    • Gossip anti-entropy sync"
echo "    • AI predictive scheduler"
echo "    • Reed-Solomon erasure coding"
echo "    • Phi accrual failure detection"
echo "    • Consistent hash ring"
echo "    • Connection pooling + backpressure"
echo
echo "  github.com/chavooosss/zenith"
echo