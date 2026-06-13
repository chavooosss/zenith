#!/usr/bin/env bash
set -euo pipefail

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

ok()   { echo -e "${GREEN}✓${NC} $*"; PASS=$((PASS + 1)); }
fail() { echo -e "${RED}✗${NC} $*"; FAIL=$((FAIL + 1)); }
warn() { echo -e "${YELLOW}⚠${NC} $*"; }

PASS=0
FAIL=0

echo "═══════════════════════════════════════════════════"
echo "  Zenith Grid OS — Cluster Smoke Test"
echo "═══════════════════════════════════════════════════"
echo

# --- 1. Health ---
echo "─── Health check ─────────────────────────────────"
for port in 9081 9082 9083; do
    s=$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:${port}/health" 2>/dev/null || echo "000")
    if [ "$s" = "200" ]; then ok "node:${port} /health"; else fail "node:${port} /health ($s)"; fi
done
echo

# --- 2. Metrics ---
echo "─── Metrics ────────────────────────────────────────"
for port in 9081 9082 9083; do
    s=$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:${port}/metrics" 2>/dev/null || echo "000")
    if [ "$s" = "200" ]; then ok "node:${port} /metrics"; else fail "node:${port} /metrics ($s)"; fi
done
echo

# --- 3. JWT Token ---
echo "─── Authentication ────────────────────────────────"
TOKEN=""
for c in zenith-node-1 zenith-node-2 zenith-node-3; do
    TOKEN=$(docker logs "$c" 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep "token=" | awk -F'token=' '{print $2}' | awk '{print $1}' | head -1)
    if [ -n "$TOKEN" ]; then break; fi
done

if [ -n "$TOKEN" ]; then
    ok "JWT token alındı (${#TOKEN} chars)"
else
    warn "JWT token bulunamadı"
fi
echo

# --- Curl helpers ---
acurl() {
    if [ -n "$TOKEN" ]; then
        curl -s -H "Authorization: Bearer $TOKEN" "$@"
    else
        curl -s "$@"
    fi
}

acurl_code() {
    if [ -n "$TOKEN" ]; then
        curl -s -o /dev/null -w "%{http_code}" -H "Authorization: Bearer $TOKEN" "$@"
    else
        curl -s -o /dev/null -w "%{http_code}" "$@"
    fi
}

NODE1="http://localhost:9081"

# --- 4. Functions ---
echo "─── Functions ──────────────────────────────────────"
FUNCS=$(acurl "$NODE1/v1/functions" 2>/dev/null || echo "")
if echo "$FUNCS" | grep -q "ping"; then
    ok "functions listesi (ping mevcut)"
else
    fail "functions listesi alınamadı"
fi
echo

# --- 5. Task Submit ---
echo "─── Task submission ────────────────────────────────"
TRESP=$(acurl -X POST "$NODE1/v1/tasks" -H "Content-Type: application/json" -d '{"function":"ping","input":""}' 2>/dev/null || echo "")
if echo "$TRESP" | grep -qE "task_id|id"; then
    ok "task submit başarılı"
else
    fail "task submit: $TRESP"
fi
echo

# --- 6. KV Store ---
echo "─── KV store ─────────────────────────────────────"
KP=$(acurl_code -X PUT "$NODE1/v1/kv/smoke-test" -d 'zenith-works' 2>/dev/null || echo "000")
if [ "$KP" = "200" ]; then ok "kv put"; else fail "kv put ($KP)"; fi

KG=$(acurl "$NODE1/v1/kv/smoke-test" 2>/dev/null || echo "")
if echo "$KG" | grep -q "zenith-works"; then ok "kv get — değer doğru"; else fail "kv get: $KG"; fi

KD=$(acurl_code -X DELETE "$NODE1/v1/kv/smoke-test" 2>/dev/null || echo "000")
if [ "$KD" = "200" ]; then ok "kv delete"; else fail "kv delete ($KD)"; fi
echo

# --- Sonuç ---
echo "═══════════════════════════════════════════════════"
echo -e "  ${GREEN}${PASS} passed${NC}"
if [ $FAIL -gt 0 ]; then
    echo -e "  ${RED}${FAIL} failed${NC}"
    echo "═══════════════════════════════════════════════════"
    exit 1
fi
echo "  Cluster smoke test başarılı!"
echo "═══════════════════════════════════════════════════"