#!/bin/bash
# ============================================================
# LOGS SCRIPT — tail logs from any service
# Usage:
#   ./scripts/logs.sh              — all services
#   ./scripts/logs.sh backend      — Django only
#   ./scripts/logs.sh kafka        — Kafka broker
#   ./scripts/logs.sh cassandra    — Cassandra
#   ./scripts/logs.sh kafka-ui     — Kafka UI
# ============================================================

cd ..
SERVICE=${1:-""}
docker compose logs -f --tail=100 $SERVICE
