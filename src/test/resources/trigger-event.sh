#!/usr/bin/env bash
set -euo pipefail

# Gebruik:
#   ./trigger-event.sh [itemId]          -> Stuurt wijziging (POST) voor itemId (standaard 101)
#   ./trigger-event.sh delete [itemId]   -> Stuurt verwijdering (DELETE) voor itemId

if [[ "${1:-}" == "delete" || "${1:-}" == "DELETE" ]]; then
    ITEM_ID="${2:-101}"
    echo "Verstuur verwijder-trigger (DELETE) voor item ${ITEM_ID}..."
    curl -i -X DELETE "http://localhost:8081/trigger/${ITEM_ID}"
else
    ITEM_ID="${1:-101}"
    echo "Verstuur wijzigings-trigger (POST) voor item ${ITEM_ID}..."
    curl -i -X POST "http://localhost:8081/trigger/${ITEM_ID}"
fi

echo ""
