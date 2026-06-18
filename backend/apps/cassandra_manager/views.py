"""
============================================================
CASSANDRA MANAGER VIEWS
============================================================
All DRF API views for Cassandra operations.

Covers:
  1. Cluster info and schema inspection
  2. Orders CRUD (basic operations)
  3. Orders by user (partition key query)
  4. Batch operations (logged batch)
  5. TTL sessions (time-to-live records)
  6. Audit log (time-series data)
  7. Counters (distributed atomic counters)
  8. Lightweight transactions (compare-and-swap)
  9. Raw CQL execution (learning tool)
  10. Cassandra concepts reference
============================================================
"""

import logging
from drf_spectacular.utils import extend_schema
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from .serializers import (
    OrderCreateSerializer,
    OrderStatusUpdateSerializer,
    OrderStatusLWTSerializer,
    BatchOrdersSerializer,
    SessionCreateSerializer,
    AuditLogCreateSerializer,
    CounterIncrementSerializer,
    RawCQLSerializer,
    KafkaEventsQuerySerializer,
)
from .services import cassandra_service

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────
# CLUSTER INFO
# ─────────────────────────────────────────────────────────

class ClusterInfoView(APIView):
    @extend_schema(
        tags=["Cassandra Keyspaces"],
        summary="Get Cassandra cluster information",
        description="""
Returns Cassandra cluster metadata:
- Cluster name and version
- Datacenter and rack topology
- Available keyspaces and tables
- Partitioner (consistent hashing algorithm)
        """,
        responses={200: dict}
    )
    def get(self, request):
        try:
            info = cassandra_service.get_cluster_info()
            return Response(info)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class TableInfoView(APIView):
    @extend_schema(
        tags=["Cassandra Tables"],
        summary="Get table schema information",
        description="""
Returns column definitions for a table including:
- Column names and types
- Column kinds: partition_key, clustering, regular, static
        """,
        responses={200: dict, 404: dict}
    )
    def get(self, request, table_name):
        try:
            info = cassandra_service.get_table_info(table_name)
            return Response(info)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_404_NOT_FOUND)


# ─────────────────────────────────────────────────────────
# ORDERS CRUD
# ─────────────────────────────────────────────────────────

class OrderListCreateView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="List all orders (full table scan - anti-pattern demo)",
        description="""
⚠️ **Anti-Pattern Warning**: This endpoint does a FULL TABLE SCAN.
In production Cassandra, always query by partition key.

This endpoint exists to demonstrate WHY full scans are bad:
- No partition key → scan ALL nodes
- Performance degrades linearly with data size
- Can cause timeouts on large datasets

**Production pattern**: Always have a partition key in WHERE clause.
        """,
        responses={200: dict}
    )
    def get(self, request):
        try:
            limit = int(request.query_params.get("limit", 50))
            orders = cassandra_service.get_all_orders(limit=limit)
            return Response({
                "count": len(orders),
                "orders": orders,
                "warning": "Full table scan - anti-pattern in production Cassandra!",
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Create a new order",
        description="""
Insert a new order into Cassandra.

**Write to two tables:**
The order is written to BOTH `orders` (by order_id) AND
`orders_by_user` (by user_id) in the same operation.

This is **denormalization** — storing the same data twice to
support different query patterns without JOINs.

**Optional TTL**: Set `ttl_seconds` to auto-expire the order.
Great for draft orders, reservations, promotional items.
        """,
        request=OrderCreateSerializer,
        responses={201: dict, 400: dict}
    )
    def post(self, request):
        serializer = OrderCreateSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            order = cassandra_service.create_order(
                user_id=d["user_id"],
                product_name=d["product_name"],
                quantity=d["quantity"],
                price=d["price"],
                metadata=d.get("metadata", {}),
                ttl_seconds=d.get("ttl_seconds"),
            )
            return Response(order, status=status.HTTP_201_CREATED)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class OrderDetailView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Get order by ID",
        description="""
Retrieve a single order using its UUID.

**Efficient partition key lookup:**
order_id is the partition key → hash(order_id) → exact node → direct row fetch.
This is O(1) complexity regardless of how many orders exist.
        """,
        responses={200: dict, 404: dict}
    )
    def get(self, request, order_id):
        try:
            order = cassandra_service.get_order(order_id)
            if not order:
                return Response({"error": "Order not found"}, status=status.HTTP_404_NOT_FOUND)
            return Response(order)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Update order status",
        description="""
Update the status of an order.

**Cassandra UPDATE semantics:**
UPDATE is an UPSERT — if the row doesn't exist, it's created.
Unlike SQL, there's no "0 rows affected" response.

For conditional updates (only if row exists), see the LWT endpoint.
        """,
        request=OrderStatusUpdateSerializer,
        responses={200: dict, 400: dict}
    )
    def patch(self, request, order_id):
        serializer = OrderStatusUpdateSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)
        try:
            result = cassandra_service.update_order_status(
                order_id, serializer.validated_data["status"]
            )
            return Response(result)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Delete an order",
        description="""
Delete an order by ID.

**Cassandra Deletion (Tombstones):**
Data is NOT immediately deleted. A tombstone marker is written.
The actual row is removed during the next compaction process.

`gc_grace_seconds` (default: 10 days) ensures tombstones propagate
to all replicas before being garbage collected.
        """,
        responses={200: dict}
    )
    def delete(self, request, order_id):
        try:
            cassandra_service.delete_order(order_id)
            return Response({"deleted": True, "order_id": order_id})
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class OrdersByUserView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Get orders by user ID",
        description="""
Retrieve all orders for a specific user.

**Query-Driven Design in action:**
This uses the `orders_by_user` table (separate from `orders`).
The same order data is stored twice, each optimized for a different query:
- `orders`: query by order_id
- `orders_by_user`: query by user_id, sorted by date

This denormalization is the Cassandra way.
Results are returned newest-first (clustering order: created_at DESC).
        """,
        responses={200: dict}
    )
    def get(self, request, user_id):
        try:
            limit = int(request.query_params.get("limit", 20))
            orders = cassandra_service.get_orders_by_user(user_id, limit=limit)
            return Response({
                "user_id": user_id,
                "count": len(orders),
                "orders": orders,
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# BATCH OPERATIONS
# ─────────────────────────────────────────────────────────

class BatchOrdersView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Create multiple orders in a logged batch",
        description="""
Insert multiple orders atomically using a LOGGED BATCH.

**LOGGED BATCH = Atomic Batch:**
Either ALL orders are created, or NONE are.
Cassandra writes to a batch log first for crash recovery.

**⚠️ Performance Note:**
Cassandra batches are for ATOMICITY, not performance.
Unlike SQL, large Cassandra batches can be SLOWER
because each partition goes to a different node anyway.
Max batch size should be small (< 50 items).

For high-throughput bulk inserts, use concurrent async writes instead.
        """,
        request=BatchOrdersSerializer,
        responses={201: dict, 400: dict}
    )
    def post(self, request):
        serializer = BatchOrdersSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        try:
            results = cassandra_service.create_orders_batch(
                serializer.validated_data["orders"]
            )
            return Response({
                "created": len(results),
                "orders": results,
                "batch_type": "LOGGED (atomic)",
            }, status=status.HTTP_201_CREATED)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# LIGHTWEIGHT TRANSACTIONS
# ─────────────────────────────────────────────────────────

class OrderStatusLWTView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Update order status with Compare-And-Set (LWT)",
        description="""
Conditionally update order status using a Lightweight Transaction (LWT).

**Problem without LWT:**
```
Thread 1: reads order status = "pending"
Thread 2: reads order status = "pending"
Thread 1: updates status = "processing" ✅
Thread 2: updates status = "processing" ✅ (double-processed!)
```

**With LWT (IF status = 'pending'):**
```
Thread 1: UPDATE ... IF status = 'pending' → APPLIED ✅
Thread 2: UPDATE ... IF status = 'pending' → NOT APPLIED ❌ (status is now 'processing')
```

**Cost:** LWT uses Paxos consensus (4 round-trips) — expensive!
Only use when you genuinely need atomic compare-and-swap.
        """,
        request=OrderStatusLWTSerializer,
        responses={200: dict, 400: dict}
    )
    def patch(self, request, order_id):
        serializer = OrderStatusLWTSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            result = cassandra_service.update_order_status_lwt(
                order_id=order_id,
                expected_status=d["expected_status"],
                new_status=d["new_status"],
            )
            http_status = status.HTTP_200_OK if result["applied"] else status.HTTP_409_CONFLICT
            return Response(result, status=http_status)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# TTL SESSIONS
# ─────────────────────────────────────────────────────────

class SessionListCreateView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Create a session with TTL (auto-expires)",
        description="""
Create a user session that automatically expires after `ttl_seconds`.

**TTL (Time To Live):**
Cassandra natively supports row expiration.
No cron jobs, no background sweepers, no extra code needed.
Just set USING TTL <seconds> on insert, and Cassandra handles the rest.

**How it works internally:**
1. Each cell gets an expiry timestamp = insert_time + ttl_seconds
2. On read: if expiry_time < now → return null (cell is "expired")
3. Compaction: physically remove expired cells from disk

**Other TTL use cases:**
- OTP/verification codes (5 minutes)
- Rate limiting counters (1 minute windows)
- Cache entries (variable based on freshness needs)
- Reservation holds (15 minutes)
- Trial access tokens (7 days)
        """,
        request=SessionCreateSerializer,
        responses={201: dict, 400: dict}
    )
    def post(self, request):
        serializer = SessionCreateSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            session_data = cassandra_service.create_session(
                user_id=d["user_id"],
                ip_address=d["ip_address"],
                user_agent=d["user_agent"],
                data=d.get("data", {}),
                ttl_seconds=d["ttl_seconds"],
            )
            return Response(session_data, status=status.HTTP_201_CREATED)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class SessionDetailView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Get session data (returns 404 if expired)",
        responses={200: dict, 404: dict}
    )
    def get(self, request, session_id):
        try:
            data = cassandra_service.get_session_data(session_id)
            if not data:
                return Response(
                    {"error": "Session not found or expired"},
                    status=status.HTTP_404_NOT_FOUND
                )
            return Response(data)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# AUDIT LOG
# ─────────────────────────────────────────────────────────

class AuditLogView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Append an audit log event",
        description="""
Append an immutable audit log entry.

**Time-Series Pattern:**
Partition key: (entity_type, entity_id) → all events for one entity on same node
Clustering key: event_time DESC → newest events first, no ORDER BY needed

This supports the query: "Show me all events for order X, newest first"
Very efficiently — all data on one node, already sorted.

**Wide Rows:**
A single partition (one entity's audit log) can hold millions of rows.
Cassandra is optimized for wide rows — very efficient sequential reads.
        """,
        request=AuditLogCreateSerializer,
        responses={201: dict, 400: dict}
    )
    def post(self, request):
        serializer = AuditLogCreateSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            entry = cassandra_service.log_audit_event(
                entity_type=d["entity_type"],
                entity_id=d["entity_id"],
                action=d["action"],
                user_id=d["user_id"],
                details=d.get("details", {}),
                ip_address=d.get("ip_address"),
            )
            return Response(entry, status=status.HTTP_201_CREATED)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Get audit log for an entity",
        responses={200: dict}
    )
    def get(self, request):
        entity_type = request.query_params.get("entity_type", "order")
        entity_id = request.query_params.get("entity_id", "")
        limit = int(request.query_params.get("limit", 50))

        if not entity_id:
            return Response(
                {"error": "entity_id query param is required"},
                status=status.HTTP_400_BAD_REQUEST
            )
        try:
            entries = cassandra_service.get_audit_log(entity_type, entity_id, limit=limit)
            return Response({
                "entity_type": entity_type,
                "entity_id": entity_id,
                "count": len(entries),
                "entries": entries,
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# COUNTERS
# ─────────────────────────────────────────────────────────

class CounterView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Increment/decrement a distributed counter",
        description="""
Atomically increment a counter without read-before-write.

**Distributed Counter Benefits:**
- No read-modify-write cycle needed
- Atomic: no race conditions across multiple nodes/threads
- Scales horizontally

**Use cases:** Page views, likes, inventory, rate limiting

**Limitations:**
- No TTL support on counter columns
- Cannot mix counters with non-counter columns in same table
- Not idempotent (retrying increments too many times)
        """,
        request=CounterIncrementSerializer,
        responses={200: dict}
    )
    def post(self, request):
        serializer = CounterIncrementSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            result = cassandra_service.increment_counter(
                page_id=d["page_id"],
                counter_key=d["counter_key"],
                amount=d["amount"],
            )
            return Response(result)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="Get current counter value",
        responses={200: dict}
    )
    def get(self, request):
        page_id = request.query_params.get("page_id", "")
        counter_key = request.query_params.get("counter_key", "views")
        if not page_id:
            return Response({"error": "page_id query param required"}, status=400)
        try:
            return Response(cassandra_service.get_counter(page_id, counter_key))
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# KAFKA EVENTS IN CASSANDRA
# ─────────────────────────────────────────────────────────

class KafkaEventsInCassandraView(APIView):
    @extend_schema(
        tags=["Cassandra CRUD"],
        summary="View Kafka events stored in Cassandra",
        description="""
Retrieve Kafka messages that were consumed and stored in Cassandra
by the background consumer threads.

This demonstrates the **Kafka → Cassandra pipeline**:
1. Producer sends message to Kafka topic
2. Background consumer reads the message
3. Consumer stores it in Cassandra `kafka_events` table
4. This endpoint reads from Cassandra

**Consistency level** parameter lets you experiment with
the CAP theorem trade-offs in Cassandra reads.
        """,
        responses={200: dict}
    )
    def get(self, request):
        serializer = KafkaEventsQuerySerializer(data=request.query_params)
        if not serializer.is_valid():
            return Response(serializer.errors, status=400)

        d = serializer.validated_data
        try:
            events = cassandra_service.get_kafka_events(
                topic=d["topic"],
                partition=d["partition"],
                limit=d["limit"],
                consistency=d["consistency"],
            )
            return Response({
                "topic": d["topic"],
                "partition": d["partition"],
                "consistency_level": d["consistency"],
                "count": len(events),
                "events": events,
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# RAW CQL EXECUTION
# ─────────────────────────────────────────────────────────

class RawCQLView(APIView):
    @extend_schema(
        tags=["Cassandra Tables"],
        summary="Execute raw CQL SELECT statement",
        description="""
Execute a raw CQL SELECT statement for learning purposes.

**Examples:**
- `SELECT * FROM orders LIMIT 10`
- `SELECT order_id, status FROM orders WHERE order_id = <uuid>`
- `SELECT * FROM kafka_events WHERE topic = 'platform.orders' AND partition = 0`
- `SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'kafka_learn'`

**Only SELECT statements are allowed** (read-only for safety).
        """,
        request=RawCQLSerializer,
        responses={200: dict}
    )
    def post(self, request):
        serializer = RawCQLSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        try:
            result = cassandra_service.execute_raw_cql(
                cql=serializer.validated_data["cql"],
                params=serializer.validated_data.get("params"),
            )
            return Response(result)
        except ValueError as e:
            return Response({"error": str(e)}, status=status.HTTP_403_FORBIDDEN)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# CASSANDRA CONCEPTS REFERENCE
# ─────────────────────────────────────────────────────────

class CassandraConceptsView(APIView):
    @extend_schema(
        tags=["Cassandra Keyspaces"],
        summary="Cassandra concepts reference guide",
        responses={200: dict}
    )
    def get(self, request):
        return Response({
            "cassandra_concepts": {
                "data_model": {
                    "keyspace": "Namespace containing tables (like a database/schema in SQL)",
                    "table": "Collection of rows (formerly 'column family'). Rows can have different columns.",
                    "partition_key": "Determines which node stores the row. Hashed via consistent hashing.",
                    "clustering_key": "Orders rows within a partition. Enables range queries.",
                    "regular_columns": "Non-key columns. Can be absent from rows (sparse tables).",
                    "static_columns": "Shared across all rows with the same partition key.",
                },
                "primary_key": {
                    "syntax": "PRIMARY KEY (partition_key, clustering_col1, clustering_col2)",
                    "simple": "PRIMARY KEY (id) — just a partition key",
                    "composite_partition": "PRIMARY KEY ((col1, col2), clustering_col) — multi-column partition key",
                    "why_it_matters": "The PRIMARY KEY determines ALL possible WHERE clauses (without ALLOW FILTERING)",
                    "rule": "Design PRIMARY KEY around your queries, not your data model",
                },
                "consistency_levels": {
                    "ONE": "1 replica responds. Fastest, weakest consistency.",
                    "TWO": "2 replicas respond.",
                    "THREE": "3 replicas respond.",
                    "QUORUM": "Majority of replicas respond. Formula: floor(RF/2) + 1",
                    "ALL": "ALL replicas respond. Strongest, slowest.",
                    "LOCAL_ONE": "1 replica in local DC. For multi-DC deployments.",
                    "LOCAL_QUORUM": "Quorum in local DC. Most common for multi-DC.",
                    "ANY": "Any node responds (even if not a replica). Weakest possible.",
                    "guide": "Write QUORUM + Read QUORUM = strong consistency with RF=3",
                },
                "cap_theorem": {
                    "what_cassandra_chooses": "AP (Availability + Partition Tolerance)",
                    "tradeoff": "Consistency is tunable per operation",
                    "availability": "Cassandra stays available even if some nodes fail",
                    "partition_tolerance": "Works even if network splits the cluster",
                    "consistency": "Tunable from eventual (ONE) to strong (QUORUM/ALL)",
                },
                "write_path": [
                    "1. Write received by any node (coordinator)",
                    "2. Coordinator writes to commit log (WAL - crash recovery)",
                    "3. Coordinator writes to MemTable (in-memory write buffer)",
                    "4. MemTable flushes to immutable SSTable on disk when full",
                    "5. Periodic compaction merges SSTables, removes tombstones",
                ],
                "read_path": [
                    "1. Check row cache (if enabled)",
                    "2. Check bloom filter: 'might this key be in this SSTable?'",
                    "3. Check partition key cache",
                    "4. Read from MemTable (has latest writes)",
                    "5. Read from SSTables (merge multiple, pick newest per column)",
                    "6. Return merged result",
                ],
                "anti_patterns": [
                    "SELECT * without partition key (full cluster scan)",
                    "ALLOW FILTERING on large tables (scans many partitions)",
                    "Large partitions >100MB (hot spots, GC pressure)",
                    "Too many secondary indexes (expensive, not Cassandra-native)",
                    "Storing too many rows in one partition (unbounded growth)",
                    "Using UPDATE for existence check (use LWT: IF EXISTS)",
                    "Large batches across many partitions (use async parallel writes instead)",
                ],
                "best_practices": [
                    "Design tables around query patterns (query-driven design)",
                    "Denormalize data into multiple tables for different access patterns",
                    "Keep partitions under 100MB (~100K rows is a good target)",
                    "Use prepared statements always (performance + injection prevention)",
                    "Use TTL for time-limited data instead of application-side deletion",
                    "Use counter tables for distributed counting",
                    "Use LWT only when you truly need compare-and-swap",
                    "Use LOCAL_QUORUM in multi-DC deployments",
                ],
                "vs_sql": {
                    "no_joins": "Cassandra has no JOINs. Denormalize into multiple tables.",
                    "no_foreign_keys": "No referential integrity. Maintain in application code.",
                    "no_transactions": "No ACID transactions. Use LWT for single-partition CAS.",
                    "no_aggregate": "Limited aggregation (COUNT, SUM per partition only).",
                    "no_order_by_without_clustering": "Sort order defined at table creation, not query time.",
                    "tradeoffs": "In exchange: horizontal scaling, high availability, predictable performance at any scale.",
                },
            }
        })
