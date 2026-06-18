"""
============================================================
MONITORING VIEWS
============================================================
Health checks and metrics for Kafka and Cassandra.
Enterprise apps always need observability endpoints.
============================================================
"""

import logging
import time
from django.conf import settings
from drf_spectacular.utils import extend_schema
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

logger = logging.getLogger(__name__)


def check_kafka_health() -> dict:
    """Check if Kafka broker is reachable and responsive."""
    start = time.time()
    try:
        from kafka import KafkaAdminClient
        client = KafkaAdminClient(
            bootstrap_servers=settings.KAFKA_CONFIG["BOOTSTRAP_SERVERS"],
            request_timeout_ms=5000,
            client_id="health-check",
        )
        topics = client.list_topics()
        client.close()
        latency_ms = round((time.time() - start) * 1000, 2)
        return {
            "status": "healthy",
            "latency_ms": latency_ms,
            "topic_count": len(topics),
            "bootstrap_servers": settings.KAFKA_CONFIG["BOOTSTRAP_SERVERS"],
        }
    except Exception as e:
        return {
            "status": "unhealthy",
            "error": str(e),
            "latency_ms": round((time.time() - start) * 1000, 2),
        }


def check_cassandra_health() -> dict:
    """Check if Cassandra is reachable and responsive."""
    start = time.time()
    try:
        from apps.cassandra_manager.services import cassandra_service
        session = cassandra_service.get_session()
        result = session.execute("SELECT now() FROM system.local")
        row = result.one()
        latency_ms = round((time.time() - start) * 1000, 2)
        return {
            "status": "healthy",
            "latency_ms": latency_ms,
            "hosts": settings.CASSANDRA_CONFIG["HOSTS"],
            "keyspace": settings.CASSANDRA_CONFIG["KEYSPACE"],
        }
    except Exception as e:
        return {
            "status": "unhealthy",
            "error": str(e),
            "latency_ms": round((time.time() - start) * 1000, 2),
        }


class HealthCheckView(APIView):
    """GET /api/monitoring/health/ → Overall system health"""

    @extend_schema(
        tags=["Monitoring"],
        summary="System health check",
        description="""
Returns health status for all system components:
- Kafka broker connectivity and topic count
- Cassandra cluster connectivity and latency

Use this endpoint for:
- Docker health checks
- Load balancer liveness probes
- Kubernetes readiness probes
- Uptime monitoring (PagerDuty, Datadog, etc.)
        """,
        responses={200: dict, 503: dict}
    )
    def get(self, request):
        kafka_health = check_kafka_health()
        cassandra_health = check_cassandra_health()

        all_healthy = (
            kafka_health["status"] == "healthy"
            and cassandra_health["status"] == "healthy"
        )

        response_data = {
            "overall_status": "healthy" if all_healthy else "degraded",
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "components": {
                "kafka": kafka_health,
                "cassandra": cassandra_health,
            },
        }

        http_status = status.HTTP_200_OK if all_healthy else status.HTTP_503_SERVICE_UNAVAILABLE
        return Response(response_data, status=http_status)


class KafkaMetricsView(APIView):
    """GET /api/monitoring/kafka/ → Kafka cluster metrics"""

    @extend_schema(
        tags=["Monitoring"],
        summary="Kafka cluster metrics",
        description="""
Returns detailed Kafka metrics:
- All topics with partition and offset info
- Consumer groups and their lag
- Per-partition message counts

**Consumer Lag** is a critical metric:
High lag = consumers can't keep up with producers.
Action: scale out consumers or optimize processing.
        """,
        responses={200: dict}
    )
    def get(self, request):
        try:
            from apps.kafka_manager.services import kafka_admin_service

            topics = kafka_admin_service.list_topics()
            groups = kafka_admin_service.list_consumer_groups()

            # Get offset info per topic
            topic_metrics = []
            for topic in topics:
                try:
                    offsets = kafka_admin_service.get_topic_offsets(topic["name"])
                    topic_metrics.append({
                        "name": topic["name"],
                        "num_partitions": topic["num_partitions"],
                        "total_messages": offsets["total_messages"],
                        "partitions": offsets["partitions"],
                    })
                except Exception:
                    topic_metrics.append({
                        "name": topic["name"],
                        "num_partitions": topic["num_partitions"],
                        "error": "Could not fetch offsets",
                    })

            # Filter user groups
            user_groups = [g for g in groups if not g["group_id"].startswith("_")]

            return Response({
                "kafka_health": check_kafka_health(),
                "topics": topic_metrics,
                "total_topics": len(topic_metrics),
                "consumer_groups": user_groups,
                "total_consumer_groups": len(user_groups),
                "config": {
                    "bootstrap_servers": settings.KAFKA_CONFIG["BOOTSTRAP_SERVERS"],
                    "default_partitions": settings.KAFKA_CONFIG["TOPIC_DEFAULTS"]["NUM_PARTITIONS"],
                    "default_replication_factor": settings.KAFKA_CONFIG["TOPIC_DEFAULTS"]["REPLICATION_FACTOR"],
                },
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class CassandraMetricsView(APIView):
    """GET /api/monitoring/cassandra/ → Cassandra cluster metrics"""

    @extend_schema(
        tags=["Monitoring"],
        summary="Cassandra cluster metrics",
        description="""
Returns Cassandra cluster information and table statistics.

Includes:
- Node count and topology
- Cassandra version
- Keyspace and table inventory
- Replication configuration
        """,
        responses={200: dict}
    )
    def get(self, request):
        try:
            from apps.cassandra_manager.services import cassandra_service
            cluster_info = cassandra_service.get_cluster_info()

            return Response({
                "cassandra_health": check_cassandra_health(),
                "cluster": cluster_info,
                "config": {
                    "hosts": settings.CASSANDRA_CONFIG["HOSTS"],
                    "port": settings.CASSANDRA_CONFIG["PORT"],
                    "keyspace": settings.CASSANDRA_CONFIG["KEYSPACE"],
                    "replication_strategy": settings.CASSANDRA_CONFIG["REPLICATION_STRATEGY"],
                    "replication_factor": settings.CASSANDRA_CONFIG["REPLICATION_FACTOR"],
                    "default_consistency": settings.CASSANDRA_CONFIG["DEFAULT_CONSISTENCY"],
                },
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class ConsumerLagView(APIView):
    """GET /api/monitoring/consumer-lag/ → Consumer lag per group and topic"""

    @extend_schema(
        tags=["Monitoring"],
        summary="Consumer lag monitoring",
        description="""
Measure how far behind each consumer group is.

**Consumer Lag Formula:**
`lag = end_offset - committed_offset`

**Interpreting lag:**
- lag = 0: Consumer is caught up (real-time processing)
- lag growing: Consumer can't keep up with producer
- lag stable but > 0: Consumer processes as fast as producer but started late

**Actions for high lag:**
1. Add more consumers to the group (if partitions > consumers)
2. Optimize consumer processing logic (reduce per-message time)
3. Increase consumer poll batch size
4. Scale vertically (more CPU/memory per consumer)
        """,
        responses={200: dict}
    )
    def get(self, request):
        try:
            from apps.kafka_manager.services import kafka_admin_service, KafkaConsumerService

            groups = kafka_admin_service.list_consumer_groups()
            user_groups = [g for g in groups if not g["group_id"].startswith("_")]

            lag_report = []
            for group in user_groups:
                try:
                    offsets = kafka_admin_service.get_consumer_group_offsets(group["group_id"])
                    total_lag = 0
                    partition_lags = []

                    for offset_info in offsets:
                        try:
                            topic_offsets = kafka_admin_service.get_topic_offsets(offset_info["topic"])
                            for p in topic_offsets["partitions"]:
                                if p["partition"] == offset_info["partition"]:
                                    lag = max(0, p["end_offset"] - offset_info["committed_offset"])
                                    total_lag += lag
                                    partition_lags.append({
                                        "topic": offset_info["topic"],
                                        "partition": offset_info["partition"],
                                        "committed_offset": offset_info["committed_offset"],
                                        "end_offset": p["end_offset"],
                                        "lag": lag,
                                    })
                        except Exception:
                            pass

                    lag_report.append({
                        "group_id": group["group_id"],
                        "total_lag": total_lag,
                        "status": "healthy" if total_lag == 0 else ("warning" if total_lag < 1000 else "critical"),
                        "partitions": partition_lags,
                    })
                except Exception as e:
                    lag_report.append({
                        "group_id": group["group_id"],
                        "error": str(e),
                    })

            return Response({
                "consumer_lag_report": lag_report,
                "summary": {
                    "total_groups": len(lag_report),
                    "healthy_groups": sum(1 for g in lag_report if g.get("status") == "healthy"),
                    "warning_groups": sum(1 for g in lag_report if g.get("status") == "warning"),
                    "critical_groups": sum(1 for g in lag_report if g.get("status") == "critical"),
                }
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class APIReferenceView(APIView):
    """GET /api/monitoring/reference/ → Complete API reference"""

    @extend_schema(
        tags=["Monitoring"],
        summary="Complete API reference and quick-start guide",
        responses={200: dict}
    )
    def get(self, request):
        base = request.build_absolute_uri("/api")
        return Response({
            "welcome": "Kafka + Cassandra Enterprise Learning Platform",
            "swagger_ui": request.build_absolute_uri("/api/schema/swagger-ui/"),
            "redoc": request.build_absolute_uri("/api/schema/redoc/"),
            "quick_start": {
                "step_1_create_topic": {
                    "method": "POST",
                    "url": f"{base}/kafka/topics/",
                    "body": {"name": "my-first-topic", "num_partitions": 3}
                },
                "step_2_produce_message": {
                    "method": "POST",
                    "url": f"{base}/kafka/produce/",
                    "body": {"topic": "my-first-topic", "payload": {"hello": "world"}, "key": "msg-1"}
                },
                "step_3_consume_messages": {
                    "method": "POST",
                    "url": f"{base}/kafka/consume/",
                    "body": {"topic": "my-first-topic", "auto_offset_reset": "earliest"}
                },
                "step_4_create_order_in_cassandra": {
                    "method": "POST",
                    "url": f"{base}/cassandra/orders/",
                    "body": {"user_id": "user_123", "product_name": "Laptop", "quantity": 1, "price": 999.99}
                },
                "step_5_check_health": {
                    "method": "GET",
                    "url": f"{base}/monitoring/health/"
                }
            },
            "kafka_endpoints": {
                "concepts": f"{base}/kafka/concepts/",
                "topics_list": f"{base}/kafka/topics/",
                "topic_detail": f"{base}/kafka/topics/{{topic_name}}/",
                "topic_offsets": f"{base}/kafka/topics/{{topic_name}}/offsets/",
                "produce_single": f"{base}/kafka/produce/",
                "produce_batch": f"{base}/kafka/produce/batch/",
                "produce_async": f"{base}/kafka/produce/async/",
                "consume": f"{base}/kafka/consume/",
                "seek_offset": f"{base}/kafka/consume/seek/",
                "consumer_groups": f"{base}/kafka/consumer-groups/",
                "consumer_group_detail": f"{base}/kafka/consumer-groups/{{group_id}}/",
            },
            "cassandra_endpoints": {
                "concepts": f"{base}/cassandra/concepts/",
                "cluster_info": f"{base}/cassandra/cluster/",
                "table_info": f"{base}/cassandra/tables/{{table_name}}/",
                "orders_crud": f"{base}/cassandra/orders/",
                "order_detail": f"{base}/cassandra/orders/{{order_id}}/",
                "order_lwt": f"{base}/cassandra/orders/{{order_id}}/lwt/",
                "orders_by_user": f"{base}/cassandra/orders/user/{{user_id}}/",
                "batch_orders": f"{base}/cassandra/batch/orders/",
                "sessions_ttl": f"{base}/cassandra/sessions/",
                "audit_log": f"{base}/cassandra/audit/",
                "counters": f"{base}/cassandra/counters/",
                "kafka_events": f"{base}/cassandra/kafka-events/",
                "raw_cql": f"{base}/cassandra/cql/",
            },
            "monitoring_endpoints": {
                "health": f"{base}/monitoring/health/",
                "kafka_metrics": f"{base}/monitoring/kafka/",
                "cassandra_metrics": f"{base}/monitoring/cassandra/",
                "consumer_lag": f"{base}/monitoring/consumer-lag/",
            }
        })
