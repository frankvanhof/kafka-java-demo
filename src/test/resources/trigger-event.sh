#!/usr/bin/env bash
set -euo pipefail

ITEM_ID="${1:-101}"
STATUS="${2:-Goedgekeurd}"

echo "Verstuur trigger voor item ${ITEM_ID} met status '${STATUS}'..."
curl -i -X POST "http://localhost:8081/trigger/${ITEM_ID}/${STATUS}"
echo ""
