#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

systemctl --user start podman.socket
export DOCKER_HOST="unix:///run/user/$(id -u)/podman/podman.sock"

cd "${PROJECT_ROOT}/docker"
podman compose up -d

echo "Kafka draait op localhost:9092"
echo "Redpanda Console (UI) is bereikbaar op http://localhost:8080"
