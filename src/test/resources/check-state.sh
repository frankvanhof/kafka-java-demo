#!/usr/bin/env bash
set -euo pipefail

# Gebruik:
#   ./check-state.sh [poort] [itemId]
# Ververst de lokale staat van een registerapp en toont het resultaat.

POORT="${1:-8082}"
ITEM_ID="${2:-}"

echo "=== Alle objecten in lokale staat (register op poort ${POORT}) ==="
curl -s "http://localhost:${POORT}/api/objecten" | head -c 2000
echo ""

if [[ -n "${ITEM_ID}" ]]; then
    echo "=== Object ${ITEM_ID} ==="
    curl -i "http://localhost:${POORT}/api/objecten/${ITEM_ID}"
    echo ""
fi
