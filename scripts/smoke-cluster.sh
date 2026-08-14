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
    s=$(curl -sk -o /dev/null -w "%{http_code}" "https://localhost:${port}/health" 2>/dev/null || echo "000")
    if [ "$s" = "200" ]; then ok "node:${port} /health"; else fail "node:${port} /health ($s)"; fi
done
echo

# --- 2. Metrics ---
echo "─── Metrics ────────────────────────────────────────"
for port in 9081 9082 9083; do
    s=$(curl -sk -o /dev/null -w "%{http_code}" "https://localhost:${port}/metrics" 2>/dev/null || echo "000")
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
        curl -sk -H "Authorization: Bearer $TOKEN" "$@"
    else
        curl -sk "$@"
    fi
}

acurl_code() {
    if [ -n "$TOKEN" ]; then
        curl -sk -o /dev/null -w "%{http_code}" -H "Authorization: Bearer $TOKEN" "$@"
    else
        curl -sk -o /dev/null -w "%{http_code}" "$@"
    fi
}

NODE1="https://localhost:9081"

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
TRESP=$(acurl -X POST "$NODE1/v1/tasks" -H "Content-Type: application/json" -d '{"command":"ping","input":""}' 2>/dev/null || echo "")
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

# --- 7. File System ---
echo "─── File system ──────────────────────────────────"
FU=$(acurl_code -X PUT "$NODE1/v1/files/smoke.txt" -H "Content-Type: text/plain" -d 'Hello Zenith!' 2>/dev/null || echo "000")
if [ "$FU" = "200" ]; then ok "file upload"; else fail "file upload ($FU)"; fi

FG=$(acurl "$NODE1/v1/files/smoke.txt" 2>/dev/null || echo "")
if echo "$FG" | grep -q '"checksum"'; then ok "file metadata"; else fail "file metadata: $FG"; fi

FD=$(acurl "$NODE1/v1/files/smoke.txt/download" 2>/dev/null || echo "")
if [ "$FD" = "Hello Zenith!" ]; then ok "file download — içerik doğru"; else fail "file download: $FD"; fi

FRM=$(acurl_code -X DELETE "$NODE1/v1/files/smoke.txt" 2>/dev/null || echo "000")
if [ "$FRM" = "200" ]; then ok "file delete"; else fail "file delete ($FRM)"; fi

FPT=$(acurl_code -X PUT "$NODE1/v1/files/../etc/passwd" -d 'evil' 2>/dev/null || echo "000")
if [ "$FPT" = "400" ]; then ok "path traversal engellendi"; else fail "path traversal kabul edildi! ($FPT)"; fi
echo

# --- 8. Plugin System ---
echo "─── Plugin system ────────────────────────────────"
PL=$(acurl "$NODE1/v1/plugins" 2>/dev/null || echo "")
if echo "$PL" | grep -q '"plugins"'; then ok "plugin list endpoint"; else fail "plugin list: $PL"; fi

# Geçersiz WASM rd edilmeli
PB=$(acurl_code -X POST "$NODE1/v1/plugins" -H "Content-Type: application/json" \
  -d '{"name":"bad","description":"test","wasm_base64":"aW52YWxpZA=="}' 2>/dev/null || echo "000")
if [ "$PB" = "400" ]; then ok "geçersiz WASM reddedildi"; else fail "geçersiz WASM kabul edildi! ($PB)"; fi
echo

# --- 9. Audit Log ---
echo "─── Audit log ────────────────────────────────────"
AL=$(acurl "$NODE1/v1/audit" 2>/dev/null || echo "")
if echo "$AL" | grep -q '"entries"'; then ok "audit endpoint"; else fail "audit: $AL"; fi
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