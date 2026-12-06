#!/usr/bin/env bash
set -euo pipefail

# Gebruik:
#   ./start-registerapp.sh [register-naam] [server-poort]
# Voorbeeld:
#   ./start-registerapp.sh register-1 8082
#   ./start-registerapp.sh register-2 8083

REGISTER="${1:-register-1}"
POORT="${2:-8082}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

cd "${PROJECT_ROOT}"
./mvnw spring-boot:run -Dspring-boot.run.arguments="--spring.profiles.active=registerapp --server.port=${POORT} --register.naam=${REGISTER} --register.topic=notificaties.${REGISTER}"
