#!/bin/bash
# ============================================================
# STOP SCRIPT
# Usage:
#   ./scripts/stop.sh          — stop containers (keep data)
#   ./scripts/stop.sh --reset  — stop + wipe all volumes
# ============================================================

cd ..

if [ "$1" == "--reset" ]; then
    echo "🗑  Stopping containers and removing ALL data volumes..."
    docker compose down -v
    echo "✅ All containers stopped and data wiped."
else
    echo "⏹  Stopping containers (data preserved)..."
    docker compose down
    echo "✅ Containers stopped. Data volumes preserved."
    echo "   To also remove data: ./scripts/stop.sh --reset"
fi
