"""
============================================================
CASSANDRA SERVICE LAYER
============================================================

CASSANDRA ARCHITECTURE:
─────────────────────────────────────────────────────────────

  CLIENT
    │
    ▼
  COORDINATOR NODE  ──── picks which nodes to contact
    │                    based on partition key hash
    ├──▶ NODE 1 (owns token range 0-33%)
    ├──▶ NODE 2 (owns token range 33-66%)   ← Data distributed
    └──▶ NODE 3 (owns token range 66-100%)    by consistent hashing


CASSANDRA DATA MODEL (Wide-Column Store):
─────────────────────────────────────────

  Keyspace (like a database / schema)
    └─ Table (like a SQL table, but distributed)
         ├─ Row  ← identified by PRIMARY KEY
         │    ├─ Partition Key   → hashed → determines NODE
         │    ├─ Clustering Keys → sorts rows within a partition
         │    └─ Regular Columns → your data
         └─ Row ...

CRITICAL RULE: Design tables around your QUERIES, not your data!
Unlike SQL where you design tables and then write queries,
in Cassandra you design tables to match specific access patterns.

CAP THEOREM:
────────────
Cassandra prioritizes Availability + Partition Tolerance.
You tune consistency per-query:
  • ONE    → fastest (1 node responds), eventual consistency
  • QUORUM → majority responds, better consistency, slower
  • ALL    → all nodes respond, strongest consistency, slowest
  • LOCAL_QUORUM → QUORUM within local datacenter only

WRITE PATH:
──────────
1. Write goes to commit log (WAL - for crash recovery)
2. Write goes to Memtable (in-memory cache)
3. Memtable flushes to SSTable (immutable, sorted file on disk)
4. Periodic compaction merges SSTables, removes tombstones

READ PATH:
──────────
1. Check row cache (if enabled)
2. Check Memtable (in-memory latest writes)
3. Check Bloom filter (SSTable might have this key?)
4. Check SSTables (multiple, merged in memory)
5. Merge and return result

============================================================
"""

import logging
import uuid
import json
from datetime import datetime
from typing import Any, Dict, List, Optional

from django.conf import settings
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, RetryPolicy
from cassandra.query import (
    SimpleStatement,
    PreparedStatement,
    BatchStatement,
    BatchType,
    ConsistencyLevel,
)
from cassandra import ConsistencyLevel as CL
from cassandra.auth import PlainTextAuthProvider

logger = logging.getLogger(__name__)


# Map string names to cassandra ConsistencyLevel constants
CONSISTENCY_LEVELS = {
    "ONE": CL.ONE,
    "TWO": CL.TWO,
    "THREE": CL.THREE,
    "QUORUM": CL.QUORUM,
    "ALL": CL.ALL,
    "LOCAL_QUORUM": CL.LOCAL_QUORUM,
    "EACH_QUORUM": CL.EACH_QUORUM,
    "LOCAL_ONE": CL.LOCAL_ONE,
    "ANY": CL.ANY,
}


class CassandraService:
    """
    Enterprise Cassandra Service.

    Handles:
    - Connection management with pooling
    - Keyspace and table creation (schema management)
    - CRUD operations with CQL
    - Batch operations (logged and unlogged)
    - TTL (Time To Live) records
    - Lightweight transactions (LWT / CAS)
    - Consistency level tuning
    - Prepared statements (prevent CQL injection, better performance)
    """

    def __init__(self):
        self._cluster: Optional[Cluster] = None
        self._session = None
        self._keyspace: str = settings.CASSANDRA_CONFIG["KEYSPACE"]
        self._config = settings.CASSANDRA_CONFIG

        # Prepared statement cache: compile CQL once, reuse many times
        # This is critical for performance (like a PreparedStatement in JDBC)
        self._prepared_statements: Dict[str, PreparedStatement] = {}

    def get_session(self):
        """
        Get or create a Cassandra session.

        The Session object manages a connection POOL to the cluster.
        It automatically:
        - Routes queries to the correct node (based on partition key)
        - Retries on transient failures
        - Load-balances across nodes

        DRIVER INTERNALS:
        - One TCP connection per (host, shard) combination
        - Connection pool per host (configurable min/max connections)
        - Native protocol binary encoding (very fast)
        """
        if self._session is None:
            self._connect()
        return self._session

    def _connect(self):
        """Initialize cluster connection with production-grade settings."""
        cfg = self._config

        # LOAD BALANCING POLICY:
        # DCAwareRoundRobin: prefer local datacenter, round-robin within DC
        # This minimizes cross-datacenter latency in production
        load_balancing = DCAwareRoundRobinPolicy(
            local_dc="datacenter1"
        )

        # RETRY POLICY:
        # Automatically retry failed idempotent operations
        retry_policy = RetryPolicy()

        # EXECUTION PROFILE:
        # Default settings applied to every query unless overridden
        profile = ExecutionProfile(
            load_balancing_policy=load_balancing,
            retry_policy=retry_policy,
            consistency_level=CONSISTENCY_LEVELS.get(
                cfg.get("DEFAULT_CONSISTENCY", "ONE"), CL.ONE
            ),
            request_timeout=cfg.get("CONNECTION_TIMEOUT", 10),
        )

        self._cluster = Cluster(
            contact_points=cfg["HOSTS"],
            port=cfg["PORT"],
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
            protocol_version=cfg.get("PROTOCOL_VERSION", 4),

            # Connection pool settings per host
            # In production, tune these based on your query rate
        )

        # Connect without a keyspace first (we'll create it)
        self._session = self._cluster.connect()
        logger.info(f"Connected to Cassandra cluster: {self._cluster.metadata.cluster_name}")

        # Switch to our keyspace
        self._session.set_keyspace(self._keyspace)
        logger.info(f"Using keyspace: {self._keyspace}")

    def setup_schema(self):
        """
        Create keyspace and all tables.

        KEYSPACE REPLICATION STRATEGIES:

        SimpleStrategy (for learning/single DC):
          - Replication factor = N copies across any N nodes
          - No awareness of racks or datacenters

        NetworkTopologyStrategy (for production):
          - Specify replication per datacenter
          - Rack-aware placement (avoid same rack failures)
          - Example: {'dc1': 3, 'dc2': 2}
        """
        cfg = self._config

        # ── CREATE KEYSPACE ──────────────────────────────
        # IF NOT EXISTS prevents errors on restart
        create_keyspace_cql = f"""
        CREATE KEYSPACE IF NOT EXISTS {cfg['KEYSPACE']}
        WITH REPLICATION = {{
            'class': '{cfg['REPLICATION_STRATEGY']}',
            'replication_factor': {cfg['REPLICATION_FACTOR']}
        }}
        AND DURABLE_WRITES = true;
        """
        # Connect without keyspace to create it
        session = self._cluster.connect() if self._cluster else None
        if not session:
            temp_cluster = Cluster(contact_points=cfg["HOSTS"], port=cfg["PORT"])
            session = temp_cluster.connect()

        session.execute(create_keyspace_cql)
        logger.info(f"Keyspace '{cfg['KEYSPACE']}' ready")

        session.set_keyspace(cfg["KEYSPACE"])

        # ── TABLE 1: kafka_events ────────────────────────
        # Stores all Kafka messages consumed by the background consumers.
        #
        # PRIMARY KEY DESIGN:
        #   Partition Key: (topic, partition) → rows with same topic+partition on same node
        #   Clustering Key: offset DESC → most recent messages first
        #
        # QUERY: "Give me the latest 100 messages from topic X, partition Y"
        # This query is very efficient because all needed data is in ONE partition!
        session.execute("""
        CREATE TABLE IF NOT EXISTS kafka_events (
            topic       TEXT,
            partition   INT,
            offset      BIGINT,
            message_key TEXT,
            payload     TEXT,
            event_time  TIMESTAMP,
            PRIMARY KEY ((topic, partition), offset)
        ) WITH CLUSTERING ORDER BY (offset DESC)
          AND comment = 'Stores Kafka messages consumed by background processors'
          AND gc_grace_seconds = 864000;
        """)
        logger.info("Table 'kafka_events' ready")

        # ── TABLE 2: orders ──────────────────────────────
        # E-commerce order data with write-time TTL capability.
        #
        # PRIMARY KEY: order_id is unique → single partition per order
        # In production with huge scale, you'd use (user_id, order_id)
        # to spread across nodes AND query by user.
        session.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            order_id        UUID,
            user_id         TEXT,
            product_name    TEXT,
            quantity        INT,
            price           DECIMAL,
            status          TEXT,
            created_at      TIMESTAMP,
            updated_at      TIMESTAMP,
            metadata        TEXT,
            PRIMARY KEY (order_id)
        ) WITH comment = 'E-commerce orders. Demonstrates basic CRUD in Cassandra.';
        """)
        logger.info("Table 'orders' ready")

        # ── TABLE 3: orders_by_user ──────────────────────
        # DENORMALIZATION for query pattern: "get all orders for user X"
        #
        # In Cassandra, JOINs don't exist. To support a different query,
        # you create a separate table optimized for that access pattern.
        # This is called DENORMALIZATION or QUERY-DRIVEN DESIGN.
        #
        # PARTITION KEY: user_id → all orders for a user on same node
        # CLUSTERING KEY: created_at DESC → newest orders first
        session.execute("""
        CREATE TABLE IF NOT EXISTS orders_by_user (
            user_id         TEXT,
            created_at      TIMESTAMP,
            order_id        UUID,
            product_name    TEXT,
            quantity        INT,
            price           DECIMAL,
            status          TEXT,
            PRIMARY KEY (user_id, created_at, order_id)
        ) WITH CLUSTERING ORDER BY (created_at DESC, order_id ASC)
          AND comment = 'Orders indexed by user. Supports: SELECT WHERE user_id = ?';
        """)
        logger.info("Table 'orders_by_user' ready")

        # ── TABLE 4: user_sessions ───────────────────────
        # Demonstrates TTL (Time To Live).
        # Each row auto-expires after the TTL seconds.
        # Perfect for: sessions, caches, rate limiting, OTP codes.
        session.execute("""
        CREATE TABLE IF NOT EXISTS user_sessions (
            session_id  UUID,
            user_id     TEXT,
            ip_address  TEXT,
            user_agent  TEXT,
            created_at  TIMESTAMP,
            data        TEXT,
            PRIMARY KEY (session_id)
        ) WITH comment = 'User sessions. Rows auto-expire via TTL.';
        """)
        logger.info("Table 'user_sessions' ready")

        # ── TABLE 5: audit_log ───────────────────────────
        # Append-only audit trail.
        # Clustering by event_time gives time-series query capability.
        session.execute("""
        CREATE TABLE IF NOT EXISTS audit_log (
            entity_type TEXT,
            entity_id   TEXT,
            event_time  TIMESTAMP,
            action      TEXT,
            user_id     TEXT,
            details     TEXT,
            ip_address  TEXT,
            PRIMARY KEY ((entity_type, entity_id), event_time)
        ) WITH CLUSTERING ORDER BY (event_time DESC)
          AND comment = 'Audit trail for all entity changes. Ordered by time.';
        """)
        logger.info("Table 'audit_log' ready")

        # ── TABLE 6: counters ────────────────────────────
        # COUNTER type: atomic increment/decrement without read-before-write.
        # Cassandra uses distributed counters with eventual consistency.
        # Use for: page views, likes, inventory counts.
        # NOTE: Counter tables can ONLY have counter columns + key columns.
        session.execute("""
        CREATE TABLE IF NOT EXISTS page_counters (
            page_id     TEXT,
            counter_key TEXT,
            hit_count   COUNTER,
            PRIMARY KEY (page_id, counter_key)
        ) WITH comment = 'Atomic distributed counters. No read-before-write needed.';
        """)
        logger.info("Table 'page_counters' ready")

        self._session = session
        logger.info("✅ All Cassandra tables created successfully")

    # ─────────────────────────────────────────────────────
    # PREPARED STATEMENTS
    # Compile CQL once → execute many times (much faster)
    # ─────────────────────────────────────────────────────

    def _get_prepared(self, name: str, cql: str) -> PreparedStatement:
        """
        Get or create a prepared statement.

        PREPARED STATEMENTS:
        CQL is compiled by the server once and cached with a hash.
        On each execute, only the hash + bound values are sent.
        Benefits:
        1. Faster execution (no CQL parse overhead)
        2. Prevents CQL injection (values are bound, not interpolated)
        3. Validates schema at preparation time
        """
        if name not in self._prepared_statements:
            self._prepared_statements[name] = self.get_session().prepare(cql)
        return self._prepared_statements[name]

    # ─────────────────────────────────────────────────────
    # KAFKA EVENTS STORAGE
    # ─────────────────────────────────────────────────────

    def insert_kafka_event(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: Optional[str],
        payload: Any,
    ):
        """
        Store a consumed Kafka event in Cassandra.
        Called by background consumers.
        """
        session = self.get_session()
        stmt = self._get_prepared(
            "insert_kafka_event",
            """
            INSERT INTO kafka_events (topic, partition, offset, message_key, payload, event_time)
            VALUES (?, ?, ?, ?, ?, toTimestamp(now()))
            """
        )
        session.execute(stmt, (
            topic,
            partition,
            offset,
            str(key) if key else None,
            json.dumps(payload, default=str) if payload else None,
        ))

    def get_kafka_events(
        self,
        topic: str,
        partition: int,
        limit: int = 50,
        consistency: str = "ONE",
    ) -> List[Dict]:
        """
        Retrieve recent Kafka events for a topic/partition.

        CONSISTENCY LEVEL CHOICE:
        - ONE for dashboards (fast, slightly stale is ok)
        - QUORUM for financial records (need accuracy)
        - ALL for critical reads (slowest, all replicas agree)
        """
        session = self.get_session()
        stmt = SimpleStatement(
            "SELECT * FROM kafka_events WHERE topic = %s AND partition = %s LIMIT %s",
            consistency_level=CONSISTENCY_LEVELS.get(consistency, CL.ONE),
        )
        rows = session.execute(stmt, (topic, partition, limit))
        return [self._row_to_dict(row) for row in rows]

    # ─────────────────────────────────────────────────────
    # ORDERS CRUD
    # ─────────────────────────────────────────────────────

    def create_order(
        self,
        user_id: str,
        product_name: str,
        quantity: int,
        price: float,
        metadata: Optional[Dict] = None,
        ttl_seconds: Optional[int] = None,
    ) -> Dict:
        """
        Create a new order in Cassandra.

        WRITE TO MULTIPLE TABLES:
        We write to BOTH 'orders' and 'orders_by_user'.
        This is denormalization in action.
        There's no foreign key constraint — we maintain consistency in code.

        TTL (Time To Live):
        If ttl_seconds is set, the row auto-deletes after that many seconds.
        Great for: staging orders, reservation holds, promotional orders.
        Cassandra handles deletion automatically via tombstones.
        """
        session = self.get_session()
        order_id = uuid.uuid4()
        now = datetime.utcnow()
        status = "pending"
        meta_str = json.dumps(metadata or {})

        if ttl_seconds:
            # TTL syntax: INSERT ... USING TTL <seconds>
            # The row will auto-delete after ttl_seconds
            cql = """
            INSERT INTO orders (order_id, user_id, product_name, quantity, price, status, created_at, updated_at, metadata)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            USING TTL %s
            """
            session.execute(cql, (
                order_id, user_id, product_name, quantity, price,
                status, now, now, meta_str, ttl_seconds
            ))
        else:
            stmt = self._get_prepared(
                "insert_order",
                """
                INSERT INTO orders (order_id, user_id, product_name, quantity, price, status, created_at, updated_at, metadata)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """
            )
            session.execute(stmt, (
                order_id, user_id, product_name, quantity, price,
                status, now, now, meta_str
            ))

        # Also insert into orders_by_user for user-query support
        stmt2 = self._get_prepared(
            "insert_order_by_user",
            """
            INSERT INTO orders_by_user (user_id, created_at, order_id, product_name, quantity, price, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """
        )
        session.execute(stmt2, (
            user_id, now, order_id, product_name, quantity, price, status
        ))

        return {
            "order_id": str(order_id),
            "user_id": user_id,
            "product_name": product_name,
            "quantity": quantity,
            "price": float(price),
            "status": status,
            "created_at": now.isoformat(),
            "ttl_seconds": ttl_seconds,
        }

    def get_order(self, order_id: str) -> Optional[Dict]:
        """
        Get a single order by ID.

        PARTITION KEY QUERY: order_id is the partition key.
        This is the most efficient Cassandra query:
        - Hash order_id → find exact node
        - Go directly to that node → get the row
        - O(1) complexity regardless of table size
        """
        session = self.get_session()
        stmt = self._get_prepared(
            "get_order",
            "SELECT * FROM orders WHERE order_id = ?"
        )
        result = session.execute(stmt, (uuid.UUID(order_id),))
        row = result.one()
        return self._row_to_dict(row) if row else None

    def get_orders_by_user(self, user_id: str, limit: int = 20) -> List[Dict]:
        """
        Get all orders for a specific user, newest first.

        PARTITION SCAN: user_id is the partition key.
        All orders for this user are on the SAME Cassandra node!
        This makes the query fast — single node, sequential disk read.

        CLUSTERING ORDER BY created_at DESC → newest orders returned first.
        No ORDER BY clause needed in CQL — it's stored sorted.
        """
        session = self.get_session()
        stmt = self._get_prepared(
            "get_orders_by_user",
            "SELECT * FROM orders_by_user WHERE user_id = ? LIMIT ?"
        )
        rows = session.execute(stmt, (user_id, limit))
        return [self._row_to_dict(row) for row in rows]

    def update_order_status(self, order_id: str, new_status: str) -> Dict:
        """
        Update order status.

        UPSERT SEMANTICS:
        Cassandra's UPDATE (and INSERT) are UPSERTS by default.
        If the row doesn't exist, UPDATE creates it with those columns.
        If it exists, UPDATE merges the new values.

        There's no "row not found" error with regular UPDATE.
        Use LWT (IF EXISTS) if you need to confirm the row exists first.
        """
        session = self.get_session()
        now = datetime.utcnow()

        stmt = self._get_prepared(
            "update_order_status",
            "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?"
        )
        session.execute(stmt, (new_status, now, uuid.UUID(order_id)))

        return {
            "order_id": order_id,
            "status": new_status,
            "updated_at": now.isoformat(),
        }

    def delete_order(self, order_id: str) -> bool:
        """
        Delete an order.

        TOMBSTONES:
        Cassandra doesn't delete data immediately.
        It writes a 'tombstone' (deletion marker) with the current timestamp.
        The actual data is removed during compaction (background process).

        Why? Because Cassandra is distributed. If node A deletes and node B
        is temporarily offline, the data would 'resurrect' when B comes back.
        Tombstones prevent this — they propagate like any write.

        gc_grace_seconds (default: 10 days): tombstones are collected after
        this period, ensuring all nodes have seen the deletion.
        """
        session = self.get_session()
        stmt = self._get_prepared(
            "delete_order",
            "DELETE FROM orders WHERE order_id = ?"
        )
        session.execute(stmt, (uuid.UUID(order_id),))
        return True

    def get_all_orders(self, limit: int = 50) -> List[Dict]:
        """
        Get all orders (FULL TABLE SCAN).

        ⚠️ WARNING: This is an ANTI-PATTERN in Cassandra!
        SELECT * without a partition key causes a FULL CLUSTER SCAN.
        For large tables, this is very slow and stresses all nodes.

        In production:
        - Never do SELECT * without a WHERE clause on partition key
        - Use pagination with ALLOW FILTERING sparingly
        - Design separate tables for "list all" queries

        This endpoint exists purely for LEARNING PURPOSES.
        """
        session = self.get_session()
        stmt = SimpleStatement(
            f"SELECT * FROM orders LIMIT {limit}",
            fetch_size=100,  # Paging: fetch 100 rows per request
        )
        rows = session.execute(stmt)
        return [self._row_to_dict(row) for row in rows]

    # ─────────────────────────────────────────────────────
    # SESSION MANAGEMENT (TTL Demo)
    # ─────────────────────────────────────────────────────

    def create_session(
        self,
        user_id: str,
        ip_address: str,
        user_agent: str,
        data: Optional[Dict] = None,
        ttl_seconds: int = 3600,  # 1 hour default
    ) -> Dict:
        """
        Create a user session that auto-expires.

        TTL USE CASES:
        - User sessions (expire after inactivity)
        - OTP codes (expire after 5 minutes)
        - Cache entries (expire after 1 hour)
        - Rate limit counters (expire after 1 minute)
        - Reservation holds (expire after 15 minutes)

        Cassandra handles expiry automatically — no cron job needed!
        """
        session = self.get_session()
        session_id = uuid.uuid4()
        now = datetime.utcnow()

        # USING TTL: the row becomes invisible after ttl_seconds
        # and is physically deleted during the next compaction
        cql = """
        INSERT INTO user_sessions (session_id, user_id, ip_address, user_agent, created_at, data)
        VALUES (%s, %s, %s, %s, %s, %s)
        USING TTL %s
        """
        session.execute(cql, (
            session_id, user_id, ip_address, user_agent,
            now, json.dumps(data or {}), ttl_seconds
        ))

        return {
            "session_id": str(session_id),
            "user_id": user_id,
            "ip_address": ip_address,
            "ttl_seconds": ttl_seconds,
            "expires_at": (now.timestamp() + ttl_seconds),
            "created_at": now.isoformat(),
        }

    def get_session_data(self, session_id: str) -> Optional[Dict]:
        """Get session data. Returns None if expired (TTL has passed)."""
        db_session = self.get_session()
        stmt = self._get_prepared(
            "get_user_session",
            "SELECT * FROM user_sessions WHERE session_id = ?"
        )
        result = db_session.execute(stmt, (uuid.UUID(session_id),))
        row = result.one()
        return self._row_to_dict(row) if row else None

    # ─────────────────────────────────────────────────────
    # AUDIT LOG
    # ─────────────────────────────────────────────────────

    def log_audit_event(
        self,
        entity_type: str,
        entity_id: str,
        action: str,
        user_id: str,
        details: Optional[Dict] = None,
        ip_address: Optional[str] = None,
    ) -> Dict:
        """
        Append an audit log entry.

        TIME-SERIES PATTERN:
        The partition key (entity_type, entity_id) groups all events
        for a single entity together on the same node.
        The clustering key (event_time DESC) sorts events newest-first.

        APPEND-ONLY: We never UPDATE audit logs, only INSERT.
        This is a common Cassandra pattern — write-once, read-many.

        WIDE ROWS: A single partition can hold millions of events
        (one per millisecond for years). Cassandra handles this efficiently.
        """
        session = self.get_session()
        now = datetime.utcnow()

        stmt = self._get_prepared(
            "insert_audit",
            """
            INSERT INTO audit_log (entity_type, entity_id, event_time, action, user_id, details, ip_address)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """
        )
        session.execute(stmt, (
            entity_type, entity_id, now, action, user_id,
            json.dumps(details or {}), ip_address
        ))

        return {
            "entity_type": entity_type,
            "entity_id": entity_id,
            "event_time": now.isoformat(),
            "action": action,
            "user_id": user_id,
        }

    def get_audit_log(
        self,
        entity_type: str,
        entity_id: str,
        limit: int = 50,
    ) -> List[Dict]:
        """Get audit history for an entity, newest first."""
        session = self.get_session()
        stmt = self._get_prepared(
            "get_audit",
            "SELECT * FROM audit_log WHERE entity_type = ? AND entity_id = ? LIMIT ?"
        )
        rows = session.execute(stmt, (entity_type, entity_id, limit))
        return [self._row_to_dict(row) for row in rows]

    # ─────────────────────────────────────────────────────
    # BATCH OPERATIONS
    # ─────────────────────────────────────────────────────

    def create_orders_batch(self, orders: List[Dict]) -> List[Dict]:
        """
        Insert multiple orders using a LOGGED BATCH.

        BATCH TYPES:
        ────────────
        LOGGED BATCH (default):
          - Cassandra writes to a batch log on a replica first
          - If coordinator crashes mid-batch, the batch log ensures completion
          - ATOMIC: either all succeed or all are rolled back
          - ⚠️ Performance: batch log adds overhead. Use for atomicity only.

        UNLOGGED BATCH:
          - No batch log, no atomicity guarantee
          - If coordinator crashes, partial batch is possible
          - FASTER: no batch log overhead
          - Only use when partial completion is acceptable

        COUNTER BATCH:
          - Only for COUNTER type columns
          - Cannot mix with regular writes

        ⚠️ ANTI-PATTERN WARNING:
        Large batches that span MANY partitions are SLOWER in Cassandra
        (unlike SQL where batches are always faster).
        Each statement in the batch goes to a different node anyway.
        Batches in Cassandra are for ATOMICITY, not performance.
        For bulk inserts, use concurrent async writes instead.
        """
        session = self.get_session()

        stmt = self._get_prepared(
            "insert_order_batch",
            """
            INSERT INTO orders (order_id, user_id, product_name, quantity, price, status, created_at, updated_at, metadata)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )

        batch = BatchStatement(batch_type=BatchType.LOGGED)
        results = []
        now = datetime.utcnow()

        for order in orders:
            order_id = uuid.uuid4()
            batch.add(stmt, (
                order_id,
                order.get("user_id", "unknown"),
                order.get("product_name", "Unknown Product"),
                order.get("quantity", 1),
                float(order.get("price", 0.0)),
                "pending",
                now,
                now,
                json.dumps(order.get("metadata", {})),
            ))
            results.append({
                "order_id": str(order_id),
                "user_id": order.get("user_id"),
                "product_name": order.get("product_name"),
                "status": "pending",
            })

        session.execute(batch)
        return results

    # ─────────────────────────────────────────────────────
    # LIGHTWEIGHT TRANSACTIONS (LWT / CAS)
    # ─────────────────────────────────────────────────────

    def update_order_status_lwt(
        self,
        order_id: str,
        expected_status: str,
        new_status: str,
    ) -> Dict:
        """
        Update order status with Lightweight Transaction (Compare-And-Set).

        LWT = IF condition check before write.
        This provides LINEARIZABLE CONSISTENCY (stronger than QUORUM).

        Use case: Only update status if it matches expected value.
        Prevents race conditions:
          - Thread 1: Read status = "pending"
          - Thread 2: Update status = "cancelled"
          - Thread 1: Try to update status = "processing" (should FAIL!)

        LWT syntax: UPDATE ... SET ... WHERE ... IF column = value

        LWT is expensive (4 round-trips: prepare, promise, accept, commit)
        Use only when you truly need compare-and-swap semantics.

        Returns:
          applied=True: update succeeded
          applied=False: condition failed (status was different)
        """
        session = self.get_session()

        # LWT requires serial consistency (stronger than QUORUM)
        stmt = SimpleStatement(
            """
            UPDATE orders
            SET status = %s, updated_at = %s
            WHERE order_id = %s
            IF status = %s
            """,
            serial_consistency_level=CL.LOCAL_SERIAL,
        )

        result = session.execute(stmt, (
            new_status,
            datetime.utcnow(),
            uuid.UUID(order_id),
            expected_status,
        ))

        row = result.one()
        applied = row.applied if hasattr(row, 'applied') else True

        return {
            "order_id": order_id,
            "applied": applied,
            "expected_status": expected_status,
            "new_status": new_status if applied else None,
            "current_status": new_status if applied else expected_status,
            "message": (
                f"Status updated to '{new_status}'"
                if applied
                else f"Update rejected: current status is not '{expected_status}'"
            ),
        }

    # ─────────────────────────────────────────────────────
    # COUNTERS
    # ─────────────────────────────────────────────────────

    def increment_counter(self, page_id: str, counter_key: str, amount: int = 1) -> Dict:
        """
        Atomically increment a distributed counter.

        COUNTER COLUMNS:
        - Special Cassandra type for distributed counting
        - No read-before-write needed (atomic CAS internally)
        - Idempotent? NO — each call increments. Use exactly-once patterns!
        - Cannot use TTL on counter columns
        - Cannot mix counters with non-counter columns in same table
        - Supports negative amounts (decrement)

        Under the hood: Cassandra uses a vector clock-like mechanism
        to track contributions from each replica, preventing double-counting.
        """
        session = self.get_session()
        cql = "UPDATE page_counters SET hit_count = hit_count + %s WHERE page_id = %s AND counter_key = %s"
        session.execute(cql, (amount, page_id, counter_key))

        # Read back current value
        result = session.execute(
            "SELECT hit_count FROM page_counters WHERE page_id = %s AND counter_key = %s",
            (page_id, counter_key)
        )
        row = result.one()

        return {
            "page_id": page_id,
            "counter_key": counter_key,
            "incremented_by": amount,
            "current_value": row.hit_count if row else amount,
        }

    def get_counter(self, page_id: str, counter_key: str) -> Dict:
        """Get current counter value."""
        session = self.get_session()
        result = session.execute(
            "SELECT hit_count FROM page_counters WHERE page_id = %s AND counter_key = %s",
            (page_id, counter_key)
        )
        row = result.one()
        return {
            "page_id": page_id,
            "counter_key": counter_key,
            "value": row.hit_count if row else 0,
        }

    # ─────────────────────────────────────────────────────
    # CLUSTER INFORMATION
    # ─────────────────────────────────────────────────────

    def get_cluster_info(self) -> Dict:
        """
        Get information about the Cassandra cluster.

        Queries system tables (like information_schema in SQL).
        system.local: local node info
        system.peers: other nodes in cluster
        system_schema.keyspaces: all keyspaces
        system_schema.tables: all tables
        """
        session = self.get_session()

        # Get local node info
        local = session.execute("SELECT * FROM system.local").one()

        # Get all keyspaces (excluding system ones)
        keyspaces = session.execute("SELECT keyspace_name FROM system_schema.keyspaces")
        user_keyspaces = [
            row.keyspace_name for row in keyspaces
            if not row.keyspace_name.startswith("system")
        ]

        # Get tables in our keyspace
        tables = session.execute(
            "SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s",
            (self._keyspace,)
        )
        table_names = [row.table_name for row in tables]

        # Try to get cluster nodes (peers)
        peers = []
        try:
            peer_rows = session.execute("SELECT * FROM system.peers")
            for p in peer_rows:
                peers.append({
                    "peer": str(p.peer) if hasattr(p, 'peer') else "unknown",
                    "rack": p.rack if hasattr(p, 'rack') else None,
                    "data_center": p.data_center if hasattr(p, 'data_center') else None,
                })
        except Exception:
            pass

        return {
            "cluster_name": local.cluster_name if local else "unknown",
            "cassandra_version": str(local.release_version) if local else "unknown",
            "data_center": local.data_center if local else "unknown",
            "rack": local.rack if local else "unknown",
            "partitioner": local.partitioner if local else "unknown",
            "keyspace": self._keyspace,
            "user_keyspaces": user_keyspaces,
            "tables_in_keyspace": table_names,
            "cluster_peers": peers,
            "num_nodes": 1 + len(peers),
        }

    def get_table_info(self, table_name: str) -> Dict:
        """Get column definitions for a table."""
        session = self.get_session()
        rows = session.execute(
            """
            SELECT column_name, type, kind
            FROM system_schema.columns
            WHERE keyspace_name = %s AND table_name = %s
            """,
            (self._keyspace, table_name)
        )

        columns = []
        for row in rows:
            columns.append({
                "column_name": row.column_name,
                "type": row.type,
                "kind": row.kind,  # 'partition_key', 'clustering', 'regular', 'static'
            })

        return {
            "keyspace": self._keyspace,
            "table": table_name,
            "columns": columns,
        }

    def execute_raw_cql(self, cql: str, params: Optional[List] = None) -> Dict:
        """
        Execute a raw CQL statement.
        FOR LEARNING PURPOSES ONLY.

        ⚠️ In production:
        - Use prepared statements (prevent injection, better perf)
        - Validate and sanitize CQL before execution
        - Restrict to SELECT only via permissions
        """
        # Safety: only allow SELECT statements via this endpoint
        cql_stripped = cql.strip().upper()
        if not cql_stripped.startswith("SELECT"):
            raise ValueError("Only SELECT statements are allowed via raw CQL endpoint")

        session = self.get_session()
        result = session.execute(SimpleStatement(cql), params or [])
        rows = []
        for row in result:
            row_dict = {}
            for key in row._fields:
                val = getattr(row, key)
                if hasattr(val, 'isoformat'):
                    val = val.isoformat()
                elif hasattr(val, 'hex'):
                    val = str(val)
                row_dict[key] = val
            rows.append(row_dict)

        return {
            "cql": cql,
            "row_count": len(rows),
            "rows": rows,
        }

    def _row_to_dict(self, row) -> Optional[Dict]:
        """Convert a Cassandra Row namedtuple to a plain dict."""
        if row is None:
            return None
        result = {}
        for key in row._fields:
            val = getattr(row, key)
            if hasattr(val, 'isoformat'):
                val = val.isoformat()
            elif isinstance(val, uuid.UUID):
                val = str(val)
            elif hasattr(val, '__class__') and val.__class__.__name__ == 'Decimal':
                val = float(val)
            result[key] = val
        return result

    def close(self):
        """Shutdown the cluster connection gracefully."""
        if self._cluster:
            self._cluster.shutdown()


# Module-level singleton
cassandra_service = CassandraService()
