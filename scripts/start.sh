#!/bin/bash
# ============================================================
# START SCRIPT — one command to rule them all
# Usage:  ./scripts/start.sh
# ============================================================

set -e

echo ""
echo "╔══════════════════════════════════════════════════╗"
echo "║    Kafka + Cassandra Enterprise Platform         ║"
echo "║    Starting all services via Docker Compose...   ║"
echo "╚══════════════════════════════════════════════════╝"
echo ""

# Copy .env if it doesn't exist
if [ ! -f ../.env ]; then
    cp ../.env.example ../.env
    echo "✅ Created .env from .env.example"
fi

cd ..

echo "🐳 Building and starting containers..."
docker compose up --build -d

echo ""
echo "⏳ Waiting for services to become healthy..."
echo "   (Cassandra takes ~60s to start on first run)"
echo ""

# Wait for backend health
echo "Checking backend..."
for i in {1..30}; do
    if curl -s http://localhost:8000/api/monitoring/health/ > /dev/null 2>&1; then
        echo "✅ Backend is ready!"
        break
    fi
    echo "   Waiting... ($i/30)"
    sleep 5
done

echo ""
echo "╔══════════════════════════════════════════════════╗"
echo "║  All services started!                           ║"
echo "║                                                  ║"
echo "║  🌐 Frontend:     http://localhost:5173          ║"
echo "║  🔧 Backend API:  http://localhost:8000          ║"
echo "║  📋 Swagger UI:   http://localhost:8000/api/schema/swagger-ui/ ║"
echo "║  📊 Kafka UI:     http://localhost:8080          ║"
echo "║                                                  ║"
echo "╚══════════════════════════════════════════════════╝"
echo ""
echo "To stop:   docker compose down"
echo "To reset:  docker compose down -v  (removes all data)"
echo "Logs:      docker compose logs -f backend"
echo ""
