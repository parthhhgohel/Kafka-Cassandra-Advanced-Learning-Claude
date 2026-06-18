#!/bin/bash
# =============================================================
# ENTRYPOINT SCRIPT
# Waits for Kafka and Cassandra to be ready before starting Django
# This prevents startup race conditions in Docker Compose
# =============================================================

set -e

echo "================================================"
echo " Kafka + Cassandra Learning Platform - Backend"
echo "================================================"

# ─── Wait for Kafka ───────────────────────────────────────
echo "[1/4] Waiting for Kafka to be ready..."
until python -c "
from kafka import KafkaAdminClient
try:
    client = KafkaAdminClient(bootstrap_servers='kafka:9093', request_timeout_ms=5000)
    client.close()
    print('Kafka is ready!')
    exit(0)
except Exception as e:
    print(f'Kafka not ready: {e}')
    exit(1)
" 2>/dev/null; do
    echo "  → Kafka not ready yet, retrying in 5s..."
    sleep 5
done

# ─── Wait for Cassandra ───────────────────────────────────
echo "[2/4] Waiting for Cassandra to be ready..."
until python -c "
from cassandra.cluster import Cluster
try:
    cluster = Cluster(['cassandra'], port=9042, connect_timeout=5)
    session = cluster.connect()
    session.execute('SELECT now() FROM system.local')
    cluster.shutdown()
    print('Cassandra is ready!')
    exit(0)
except Exception as e:
    print(f'Cassandra not ready: {e}')
    exit(1)
" 2>/dev/null; do
    echo "  → Cassandra not ready yet, retrying in 5s..."
    sleep 5
done

# ─── Setup Cassandra Schema ───────────────────────────────
echo "[3/4] Setting up Cassandra keyspace and tables..."
python manage.py setup_cassandra

# ─── Setup Kafka Topics ───────────────────────────────────
echo "[3b/4] Creating Kafka topics..."
python manage.py create_kafka_topics

# ─── Start Background Consumer ────────────────────────────
echo "[4/4] Starting Kafka consumers in background..."
python manage.py start_consumers &

# ─── Start Django ─────────────────────────────────────────
echo ""
echo "✅ All services ready. Starting Django development server..."
echo "   API available at: http://localhost:8000"
echo "   API docs at:      http://localhost:8000/api/schema/swagger-ui/"
echo ""

exec python manage.py runserver 0.0.0.0:8000
