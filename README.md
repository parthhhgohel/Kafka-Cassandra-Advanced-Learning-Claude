# ⚡ Kafka + Cassandra Enterprise Learning Platform

A **complete, production-structured** web application covering **everything** about Apache Kafka and Apache Cassandra — built with Django REST Framework and React + Vite, orchestrated with Docker Compose.

---

## 🚀 Quick Start (3 commands)

```bash
# 1. Clone / unzip the folder
cd kafka-cassandra-app

# 2. Copy environment file
cp .env.example .env

# 3. Start everything
docker compose up --build
```

**First startup takes 3–5 minutes** (Cassandra needs ~60s to initialise).

---

## 🌐 Service URLs

| Service | URL | Description |
|---|---|---|
| **Frontend** | http://localhost:5173 | React dashboard |
| **Backend API** | http://localhost:8000 | Django REST Framework |
| **Swagger UI** | http://localhost:8000/api/schema/swagger-ui/ | Interactive API docs |
| **ReDoc** | http://localhost:8000/api/schema/redoc/ | API reference |
| **Kafka UI** | http://localhost:8080 | Visual Kafka browser |
| **Kafka broker** | localhost:9092 | External client access |
| **Cassandra CQL** | localhost:9042 | `cqlsh localhost 9042` |
| **ZooKeeper** | localhost:2181 | Kafka coordination |

---

## 📁 Project Structure

```
kafka-cassandra-app/
├── docker-compose.yml          ← All 6 services defined here
├── .env.example                ← Copy to .env
├── nginx/
│   └── nginx.conf              ← Reverse proxy config
├── scripts/
│   ├── start.sh                ← ./scripts/start.sh
│   ├── stop.sh                 ← ./scripts/stop.sh [--reset]
│   └── logs.sh                 ← ./scripts/logs.sh [service]
│
├── backend/                    ← Django REST Framework
│   ├── Dockerfile
│   ├── entrypoint.sh           ← Waits for Kafka+Cassandra, then starts Django
│   ├── requirements.txt
│   ├── manage.py
│   ├── core/
│   │   ├── settings.py         ← All config (Kafka + Cassandra params)
│   │   └── urls.py             ← Root URL routing
│   └── apps/
│       ├── kafka_manager/      ← Everything Kafka
│       │   ├── services.py     ← KafkaProducerService, KafkaConsumerService, KafkaAdminService
│       │   ├── views.py        ← All Kafka API endpoints
│       │   ├── serializers.py  ← Request/response validation
│       │   ├── urls.py
│       │   └── management/commands/
│       │       ├── create_kafka_topics.py  ← Auto-creates topics on startup
│       │       └── start_consumers.py      ← Background consumer threads
│       ├── cassandra_manager/  ← Everything Cassandra
│       │   ├── services.py     ← CassandraService (CRUD, TTL, LWT, batch, counters)
│       │   ├── views.py        ← All Cassandra API endpoints
│       │   ├── serializers.py
│       │   ├── urls.py
│       │   └── management/commands/
│       │       └── setup_cassandra.py  ← Creates keyspace + all tables
│       └── monitoring/         ← Health checks + metrics
│           ├── views.py
│           └── urls.py
│
└── frontend/                   ← React + Vite + Tailwind
    ├── Dockerfile
    ├── package.json
    ├── vite.config.js
    ├── tailwind.config.js
    └── src/
        ├── App.jsx             ← Sidebar layout + routing
        ├── api/index.js        ← All API calls (axios)
        └── pages/
            ├── Dashboard.jsx
            ├── Concepts.jsx        ← Interactive Kafka & Cassandra reference
            ├── KafkaTopics.jsx     ← Topic CRUD
            ├── KafkaProducer.jsx   ← Single / batch / async produce
            ├── KafkaConsumer.jsx   ← Poll + seek offsets
            ├── KafkaGroups.jsx     ← Consumer group browser
            ├── CassandraOrders.jsx ← Full CRUD + batch + LWT
            ├── CassandraSessions.jsx ← TTL demo
            ├── CassandraAudit.jsx  ← Time-series pattern
            ├── CassandraCounters.jsx ← Distributed counters
            ├── CassandraCQL.jsx    ← Raw CQL executor
            └── Monitoring.jsx      ← Health + consumer lag
```

---

## 🐳 Docker Services

| Container | Image | Purpose |
|---|---|---|
| `zookeeper` | confluentinc/cp-zookeeper:7.5.0 | Kafka cluster coordination |
| `kafka` | confluentinc/cp-kafka:7.5.0 | Message broker |
| `kafka-ui` | provectuslabs/kafka-ui | Visual Kafka dashboard |
| `cassandra` | cassandra:4.1 | Distributed NoSQL database |
| `backend` | (built from ./backend) | Django REST API |
| `frontend` | (built from ./frontend) | React Vite app |

---

## 📡 Kafka API Endpoints

### Topics
```
GET    /api/kafka/topics/                    List all topics
POST   /api/kafka/topics/                    Create topic
GET    /api/kafka/topics/{name}/             Describe topic
DELETE /api/kafka/topics/{name}/             Delete topic
GET    /api/kafka/topics/{name}/offsets/     Message counts per partition
```

### Producer
```
POST   /api/kafka/produce/                   Send single message
POST   /api/kafka/produce/batch/             Send batch of messages
POST   /api/kafka/produce/async/             Fire-and-forget (async)
```

### Consumer
```
POST   /api/kafka/consume/                   Poll messages
POST   /api/kafka/consume/seek/              Seek to specific offset
```

### Consumer Groups
```
GET    /api/kafka/consumer-groups/           List all groups
GET    /api/kafka/consumer-groups/{id}/      Describe group + offsets
```

### Reference
```
GET    /api/kafka/concepts/                  Kafka concepts JSON guide
```

---

## 🗄 Cassandra API Endpoints

### Schema & Cluster
```
GET    /api/cassandra/cluster/               Cluster info, nodes, keyspaces
GET    /api/cassandra/tables/{name}/         Table column definitions
GET    /api/cassandra/concepts/              Cassandra concepts JSON guide
```

### Orders CRUD
```
GET    /api/cassandra/orders/                List orders (full scan demo)
POST   /api/cassandra/orders/               Create order (+ optional TTL)
GET    /api/cassandra/orders/{id}/           Get by order_id (partition key lookup)
PATCH  /api/cassandra/orders/{id}/           Update status
DELETE /api/cassandra/orders/{id}/           Delete (tombstone demo)
GET    /api/cassandra/orders/user/{user_id}/ Orders by user (denormalized table)
PATCH  /api/cassandra/orders/{id}/lwt/       Compare-And-Set (Lightweight Transaction)
```

### Batch
```
POST   /api/cassandra/batch/orders/          Atomic logged batch insert
```

### TTL Sessions
```
POST   /api/cassandra/sessions/              Create auto-expiring session
GET    /api/cassandra/sessions/{id}/         Get session (404 if expired)
```

### Audit Log (Time-Series)
```
POST   /api/cassandra/audit/                 Append audit event
GET    /api/cassandra/audit/?entity_type=&entity_id=  Get history
```

### Counters
```
POST   /api/cassandra/counters/              Increment/decrement counter
GET    /api/cassandra/counters/?page_id=&counter_key=  Get value
```

### Kafka→Cassandra Pipeline
```
GET    /api/cassandra/kafka-events/          View Kafka msgs stored in Cassandra
```

### Raw CQL
```
POST   /api/cassandra/cql/                   Execute SELECT CQL statement
```

---

## 🔍 Monitoring Endpoints

```
GET    /api/monitoring/health/               Overall system health check
GET    /api/monitoring/kafka/                Kafka metrics + topic stats
GET    /api/monitoring/cassandra/            Cassandra cluster metrics
GET    /api/monitoring/consumer-lag/         Per-group consumer lag report
GET    /api/monitoring/reference/            Full API reference + quick start
```

---

## 📚 Kafka — Key Concepts

### What is Kafka?
Apache Kafka is a **distributed event streaming platform**. It stores streams of records (messages) in a fault-tolerant, durable, and highly scalable way.

### Core Architecture
```
PRODUCER → [TOPIC with N PARTITIONS] → CONSUMER GROUP
              │
              ├── Partition 0: [msg@0, msg@1, msg@2, ...]
              ├── Partition 1: [msg@0, msg@1, ...]
              └── Partition 2: [msg@0, msg@1, ...]
```

### Key Terms

| Term | Description |
|---|---|
| **Topic** | Named channel for messages. Like a database table or a pub/sub channel. |
| **Partition** | Ordered, immutable log within a topic. Unit of parallelism. |
| **Offset** | Auto-incrementing position of a message within a partition (starts at 0). |
| **Producer** | Client that sends messages to topics. |
| **Consumer** | Client that reads messages from topics. |
| **Consumer Group** | Set of consumers sharing work; each partition → exactly ONE consumer in group. |
| **Broker** | Kafka server node. Multiple brokers = cluster. |
| **Leader** | Broker handling reads/writes for a partition. |
| **ISR** | In-Sync Replicas: followers fully caught up with the leader. |
| **Replication Factor** | Number of copies of each partition (RF=3 for production). |
| **ZooKeeper** | Coordination service for broker metadata and leader election. |
| **Consumer Lag** | `end_offset - committed_offset` = how many messages behind. |

### Delivery Guarantees

| Mode | Setting | Guarantee |
|---|---|---|
| At-most-once | `acks=0`, no retries | May lose messages, never duplicates |
| At-least-once | `acks=1` or `all`, retries | No loss, may duplicate |
| Exactly-once | `acks=all`, `enable_idempotence=True` | No loss, no duplicates |

### Partitioning Strategy
```python
# No key → round-robin (balanced load, no order guarantee)
producer.send("topic", value=msg)

# With key → hash(key) % partitions (same key = same partition = ordered!)
producer.send("topic", key="user_123", value=msg)

# Explicit partition → bypass routing entirely
producer.send("topic", value=msg, partition=2)
```

### When to Use Kafka
- Real-time event streaming (clicks, purchases, logins)
- Log aggregation from many services
- Change Data Capture (stream DB changes)
- Microservices decoupling (async messaging)
- Activity feed / notification pipeline
- Event sourcing (immutable event log)

---

## 🗄 Cassandra — Key Concepts

### What is Cassandra?
Apache Cassandra is a **distributed wide-column NoSQL database** designed for:
- **High availability** (no single point of failure, always writable)
- **Horizontal scalability** (add nodes with zero downtime)
- **High write throughput** (append-only SSTable storage)

### CAP Theorem Position
Cassandra chooses **AP (Availability + Partition Tolerance)**.
Consistency is **tunable per query** (ONE → QUORUM → ALL).

### Data Model
```
Keyspace (= database namespace)
  └── Table (= column family)
        ├── Partition Key  → hashed → determines which node stores the row
        ├── Clustering Key → sorts rows within a partition
        └── Regular Columns → your data
```

### PRIMARY KEY Design
```sql
-- Simple: just partition key
PRIMARY KEY (order_id)

-- Compound: partition + clustering (enables range queries)
PRIMARY KEY (user_id, created_at)
--           ↑ partition  ↑ clustering (sorted by date within user)

-- Composite partition key (spreads data further)
PRIMARY KEY ((topic, partition), offset)
--           ↑ partition key      ↑ clustering
```

**Golden Rule: Design tables around your QUERIES, not your data model.**

### Consistency Levels

| Level | Replicas that must respond | Use case |
|---|---|---|
| `ONE` | 1 | Fastest reads (dashboards, caches) |
| `QUORUM` | majority (floor(RF/2)+1) | Balanced speed + consistency |
| `ALL` | All replicas | Strongest (slowest — avoid in production) |
| `LOCAL_QUORUM` | Quorum in local DC | Best for multi-datacenter |
| `LOCAL_ONE` | 1 in local DC | Fastest for multi-DC reads |

### Cassandra Features Covered in This App

| Feature | Endpoint | Description |
|---|---|---|
| CRUD | `/api/cassandra/orders/` | Basic create, read, update, delete |
| Denormalization | `/api/cassandra/orders/user/{id}/` | Same data in 2 tables for 2 queries |
| TTL | `/api/cassandra/sessions/` | Auto-expiring rows |
| Time-series | `/api/cassandra/audit/` | Wide rows sorted by timestamp |
| Logged Batch | `/api/cassandra/batch/orders/` | Atomic multi-row insert |
| LWT / CAS | `/api/cassandra/orders/{id}/lwt/` | Compare-and-swap with IF clause |
| Counters | `/api/cassandra/counters/` | Distributed atomic counters |
| Raw CQL | `/api/cassandra/cql/` | Execute SELECT statements |

### Cassandra Anti-Patterns (avoid these!)
1. `SELECT *` without a partition key → **full cluster scan**
2. `ALLOW FILTERING` on large tables → scans many partitions
3. Unbounded partitions → huge single-partition hot spots
4. Large batches across many partitions → slower than parallel async writes
5. Using `UPDATE` as an existence check → use `LWT: IF EXISTS` instead

---

## 🛠 Useful Commands

```bash
# View all running containers
docker compose ps

# Follow backend logs
docker compose logs -f backend

# Follow all logs
docker compose logs -f

# Open Cassandra shell (cqlsh)
docker exec -it cassandra cqlsh

# List tables in our keyspace
docker exec -it cassandra cqlsh -e "USE kafka_learn; DESCRIBE TABLES;"

# Open Kafka shell
docker exec -it kafka bash

# List Kafka topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Describe a topic
docker exec -it kafka kafka-topics --describe --topic platform.orders --bootstrap-server localhost:9092

# Produce a test message via CLI
docker exec -it kafka kafka-console-producer --topic platform.orders --bootstrap-server localhost:9092

# Consume from beginning via CLI
docker exec -it kafka kafka-console-consumer --topic platform.orders --from-beginning --bootstrap-server localhost:9092

# Stop all containers (preserve data)
docker compose down

# Stop + wipe all data volumes (full reset)
docker compose down -v

# Rebuild a single service
docker compose up --build backend
```

---

## 🔁 Kafka → Cassandra Pipeline

The app runs **background consumer threads** that automatically:

1. Read messages from `platform.orders` and `platform.notifications` topics
2. Store each message in Cassandra's `kafka_events` table
3. Run as daemon threads (live alongside the Django server)

**To see it in action:**
1. Go to **Kafka Producer** → send a message to `platform.orders`
2. Wait 1-2 seconds (consumer processes it)
3. Go to **Cassandra → Kafka Events** → query the stored event
4. Or call: `GET /api/cassandra/kafka-events/?topic=platform.orders&partition=0`

---

## 📦 Tech Stack

| Layer | Technology |
|---|---|
| Message Broker | Apache Kafka 7.5.0 (Confluent) |
| Database | Apache Cassandra 4.1 |
| Coordination | Apache ZooKeeper 7.5.0 |
| Backend | Python 3.11, Django 4.2, DRF 3.14 |
| Kafka Client | kafka-python 2.0.2 |
| Cassandra Driver | cassandra-driver 3.29.1 (DataStax) |
| API Docs | drf-spectacular (OpenAPI 3.0 / Swagger) |
| Frontend | React 18, Vite 5, Tailwind CSS 3 |
| HTTP Client | Axios |
| Containerisation | Docker + Docker Compose |
| Kafka UI | Provectus kafka-ui |

---

## 💡 Learning Path

**Recommended order to explore the app:**

1. **Concepts page** → read Kafka + Cassandra concepts with code examples
2. **Dashboard** → see all services health at a glance
3. **Kafka Topics** → create `my-first-topic` with 3 partitions
4. **Kafka Producer** → send messages with and without a key; observe which partition they go to
5. **Kafka Consumer** → poll messages; change `auto_offset_reset` to `latest` vs `earliest`
6. **Kafka Groups** → observe how consumer groups track offsets
7. **Cassandra Orders** → create orders, query by user (denormalization demo)
8. **Cassandra Sessions (TTL)** → create a 30-second session; watch it disappear
9. **Cassandra LWT** → try compare-and-swap; try updating with wrong expected status
10. **Cassandra Counters** → hammer the increment button; observe atomic counting
11. **Raw CQL** → try the example queries; explore system tables
12. **Monitoring** → check consumer lag; see metrics
13. **Kafka UI (port 8080)** → visually browse topics, produce messages, see consumer groups
14. **Swagger UI** → explore all endpoints interactively

---

## ❓ Troubleshooting

**Cassandra takes too long to start**
```bash
# Wait 60-90 seconds, then check:
docker compose logs cassandra | tail -20
# Look for: "Starting listening for CQL clients"
```

**Backend can't connect to Kafka/Cassandra**
```bash
# The entrypoint.sh retries automatically. Watch it:
docker compose logs -f backend
```

**Full reset (wipe all data and restart)**
```bash
docker compose down -v
docker compose up --build
```

**Port already in use**
```bash
# Check which process uses port 9092:
lsof -i :9092
# Or change the port in docker-compose.yml
```

**View Cassandra schema**
```bash
docker exec -it cassandra cqlsh -e "DESCRIBE KEYSPACE kafka_learn;"
```
