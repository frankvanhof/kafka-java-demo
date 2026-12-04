#!/usr/bin/env bash
set -euo pipefail

# Gebruik:
#   ./trigger-event.sh [itemId] [status]          -> Stuurt wijziging (POST)
#   ./trigger-event.sh update [itemId] [status]   -> Stuurt wijziging (POST)
#   ./trigger-event.sh delete [itemId]            -> Stuurt verwijdering (DELETE)

ACTION="update"
ITEM_ID="101"
STATUS="Goedgekeurd"

if [[ "${1:-}" == "delete" || "${1:-}" == "DELETE" ]]; then
    ACTION="delete"
    ITEM_ID="${2:-101}"
elif [[ "${1:-}" == "update" || "${1:-}" == "POST" ]]; then
    ACTION="update"
    ITEM_ID="${2:-101}"
    STATUS="${3:-Goedgekeurd}"
else
    ITEM_ID="${1:-101}"
    STATUS="${2:-Goedgekeurd}"
fi

if [[ "${ACTION}" == "delete" ]]; then
    echo "Verstuur verwijder-trigger (DELETE) voor item ${ITEM_ID}..."
    curl -i -X DELETE "http://localhost:8081/trigger/${ITEM_ID}"
else
    echo "Verstuur wijzigings-trigger (POST) voor item ${ITEM_ID} met status '${STATUS}'..."
    curl -i -X POST "http://localhost:8081/trigger/${ITEM_ID}/${STATUS}"
fi

echo ""
