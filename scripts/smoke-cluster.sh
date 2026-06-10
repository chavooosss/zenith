#!/usr/bin/env bash
# Üç node cluster'ını hızlıca doğrular.
# Kullanım: ./scripts/smoke-cluster.sh
set -euo pipefail

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

ok()   { echo -e "${GREEN}✓${NC} $*"; }
fail() { echo -e "${RED}✗${NC} $*"; exit 1; }

echo "=== Zenith Cluster Smoke Test ==="
echo

# Her node'un health endpoint'ini kontrol et.
for port in 9081 9082 9083; do
    echo -n "node:${port} /health ... "
    status=$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:${port}/health")
    if [ "$status" = "200" ]; then
        ok "HTTP $status"
    else
        fail "HTTP $status (beklenen 200)"
    fi
done

echo

# Metrics endpoint'ini kontrol et.
for port in 9081 9082 9083; do
    echo -n "node:${port} /metrics ... "
    status=$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:${port}/metrics")
    if [ "$status" = "200" ]; then
        ok "HTTP $status"
    else
        fail "HTTP $status (beklenen 200)"
    fi
done

echo

# /v1/status JWT olmadan 401 döndürmeli (auth aktifse).
# Auth devre dışıysa 200 döner — her ikisi de kabul edilir.
for port in 9081 9082 9083; do
    echo -n "node:${port} /v1/status ... "
    status=$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:${port}/v1/status")
    if [ "$status" = "200" ] || [ "$status" = "401" ]; then
        ok "HTTP $status (dev=$([[ $status == 200 ]] && echo 'auth-off' || echo 'auth-on'))"
    else
        fail "HTTP $status (beklenen 200 veya 401)"
    fi
done

echo
echo "=== Tüm kontroller geçti ==="