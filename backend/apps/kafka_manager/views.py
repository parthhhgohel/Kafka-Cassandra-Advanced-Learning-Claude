"""
============================================================
KAFKA MANAGER VIEWS
============================================================
All DRF API views for managing and interacting with Kafka.

Covers:
  1. Topic Management (CRUD)
  2. Producer (single, batch, async)
  3. Consumer (poll, seek, partition info)
  4. Consumer Group management
  5. Offset management
============================================================
"""

import logging
from drf_spectacular.utils import extend_schema, OpenApiParameter
from rest_framework import status
from rest_framework.decorators import api_view
from rest_framework.response import Response
from rest_framework.views import APIView

from .serializers import (
    TopicCreateSerializer,
    ProduceMessageSerializer,
    ProduceBatchSerializer,
    ConsumeMessagesSerializer,
    SeekOffsetSerializer,
)
from .services import kafka_admin_service, kafka_producer_service, KafkaConsumerService

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────
# TOPIC MANAGEMENT
# ─────────────────────────────────────────────────────────

class TopicListCreateView(APIView):
    """
    GET  /api/kafka/topics/   → List all topics
    POST /api/kafka/topics/   → Create a new topic
    """

    @extend_schema(
        tags=["Kafka Topics"],
        summary="List all Kafka topics",
        description="""
Returns all user-created topics in the Kafka cluster.

Each topic shows:
- **num_partitions**: How many partitions (parallel processing units)
- **partitions**: Per-partition details including leader broker and replicas
- **isr**: In-Sync Replicas — brokers fully caught up with the leader
        """,
        responses={200: dict}
    )
    def get(self, request):
        try:
            topics = kafka_admin_service.list_topics()
            return Response({
                "count": len(topics),
                "topics": topics,
                "explanation": {
                    "partition": "Ordered, immutable log within a topic. Unit of parallelism.",
                    "leader": "Broker responsible for all reads/writes for this partition.",
                    "replicas": "All brokers that hold a copy of this partition.",
                    "isr": "In-Sync Replicas: brokers that are fully caught up with leader.",
                }
            })
        except Exception as e:
            logger.error(f"Failed to list topics: {e}")
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    @extend_schema(
        tags=["Kafka Topics"],
        summary="Create a new Kafka topic",
        description="""
Create a Kafka topic with configurable partitions and replication.

**num_partitions**: More partitions = more parallelism, but more overhead.
Rule of thumb: set to expected peak consumer count, rounded up to next power of 2.

**replication_factor**: How many copies of each partition.
- Development: 1 (single broker)
- Production: 3 (survives 2 broker failures)

**cleanup_policy**:
- `delete`: Remove messages older than retention.ms
- `compact`: Keep only latest message per key (event sourcing)
        """,
        request=TopicCreateSerializer,
        responses={201: dict, 400: dict}
    )
    def post(self, request):
        serializer = TopicCreateSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        topic_config = {}
        if "retention_ms" in d:
            topic_config["retention.ms"] = str(d["retention_ms"])
        if "cleanup_policy" in d:
            topic_config["cleanup.policy"] = d["cleanup_policy"]

        result = kafka_admin_service.create_topic(
            name=d["name"],
            num_partitions=d["num_partitions"],
            replication_factor=d["replication_factor"],
            config=topic_config,
        )

        if result["success"]:
            return Response(result, status=status.HTTP_201_CREATED)
        else:
            return Response(result, status=status.HTTP_409_CONFLICT)


class TopicDetailView(APIView):
    """
    GET    /api/kafka/topics/<name>/  → Describe topic
    DELETE /api/kafka/topics/<name>/  → Delete topic
    """

    @extend_schema(
        tags=["Kafka Topics"],
        summary="Describe a specific topic",
        description="Get detailed partition and replication info for a topic.",
        responses={200: dict, 404: dict}
    )
    def get(self, request, topic_name):
        try:
            topic = kafka_admin_service.describe_topic(topic_name)
            offsets = kafka_admin_service.get_topic_offsets(topic_name)
            return Response({
                "topic": topic,
                "offsets": offsets,
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_404_NOT_FOUND)

    @extend_schema(
        tags=["Kafka Topics"],
        summary="Delete a Kafka topic",
        description="⚠️ Permanently deletes the topic and ALL its messages. Irreversible.",
        responses={200: dict, 404: dict}
    )
    def delete(self, request, topic_name):
        try:
            result = kafka_admin_service.delete_topic(topic_name)
            if result["success"]:
                return Response(result)
            return Response(result, status=status.HTTP_404_NOT_FOUND)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class TopicOffsetsView(APIView):
    """GET /api/kafka/topics/<name>/offsets/ → Get message counts per partition"""

    @extend_schema(
        tags=["Kafka Topics"],
        summary="Get topic offsets and message counts",
        description="""
Returns the beginning and end offset for each partition.

**message_count** = end_offset - beginning_offset
This tells you how many messages currently exist in each partition.
(Messages older than retention.ms are deleted, reducing the count.)
        """,
        responses={200: dict}
    )
    def get(self, request, topic_name):
        try:
            offsets = kafka_admin_service.get_topic_offsets(topic_name)
            return Response(offsets)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# PRODUCER ENDPOINTS
# ─────────────────────────────────────────────────────────

class ProduceSingleMessageView(APIView):
    """POST /api/kafka/produce/ → Send a single message"""

    @extend_schema(
        tags=["Kafka Producer"],
        summary="Produce a single message to a topic",
        description="""
Send one message to a Kafka topic.

**Partitioning Rules:**
1. If `partition` is set → send to that exact partition
2. Elif `key` is set → hash(key) % num_partitions (deterministic)
3. Else → round-robin across partitions

**Key-based routing is powerful:**
- `key="user_123"` → all messages for user_123 go to same partition
- This guarantees ORDER for that user across time
- Consumers processing that partition see events in order

The response includes:
- `partition`: which partition stored the message
- `offset`: the message's unique position within that partition
        """,
        request=ProduceMessageSerializer,
        responses={200: dict, 400: dict}
    )
    def post(self, request):
        serializer = ProduceMessageSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        headers = [
            (k, v.encode() if isinstance(v, str) else v)
            for k, v in d.get("headers", {}).items()
        ]

        try:
            result = kafka_producer_service.send_message(
                topic=d["topic"],
                value=d["payload"],
                key=d.get("key"),
                headers=headers,
                partition=d.get("partition"),
            )
            return Response({
                "result": result,
                "explanation": {
                    "partition": f"Message stored in partition {result['partition']}",
                    "offset": f"Message is at position {result['offset']} in that partition",
                    "key_routing": "Key hash determines partition assignment for ordering guarantees",
                }
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class ProduceBatchView(APIView):
    """POST /api/kafka/produce/batch/ → Send multiple messages efficiently"""

    @extend_schema(
        tags=["Kafka Producer"],
        summary="Produce a batch of messages",
        description="""
Send multiple messages to a topic in one API call.

**Kafka Batching Internals:**
Messages are accumulated in a client-side buffer (batch_size bytes).
When the buffer fills OR linger_ms milliseconds pass, the batch is sent.
This dramatically improves throughput (fewer network round-trips).

**key_field**: Extract this field from each message as the routing key.
Example: key_field="order_id" → all events for same order go to same partition.
This ensures ORDER of events per order_id.

Returns per-message results so you know which succeeded/failed.
        """,
        request=ProduceBatchSerializer,
        responses={200: dict, 400: dict}
    )
    def post(self, request):
        serializer = ProduceBatchSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            results = kafka_producer_service.send_batch(
                topic=d["topic"],
                messages=d["messages"],
                key_field=d.get("key_field"),
            )
            successful = sum(1 for r in results if r["success"])
            return Response({
                "total": len(results),
                "successful": successful,
                "failed": len(results) - successful,
                "results": results,
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class ProduceAsyncView(APIView):
    """POST /api/kafka/produce/async/ → Send message with async callback pattern"""

    @extend_schema(
        tags=["Kafka Producer"],
        summary="Produce message asynchronously (fire-and-forget pattern)",
        description="""
Send a message without waiting for broker acknowledgement.

**Use Case:** Maximum throughput scenarios where you don't need
immediate confirmation of each individual message.

The producer queues the message and returns immediately.
Delivery confirmation happens asynchronously via callbacks.

**Trade-off:** Faster, but you won't know in real-time if a message failed.
Use with monitoring and dead-letter topics for production reliability.
        """,
        request=ProduceMessageSerializer,
        responses={202: dict, 400: dict}
    )
    def post(self, request):
        serializer = ProduceMessageSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            result = kafka_producer_service.send_with_callback(
                topic=d["topic"],
                value=d["payload"],
                key=d.get("key"),
            )
            return Response(result, status=status.HTTP_202_ACCEPTED)
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# CONSUMER ENDPOINTS
# ─────────────────────────────────────────────────────────

class ConsumeMessagesView(APIView):
    """POST /api/kafka/consume/ → Read messages from a topic"""

    @extend_schema(
        tags=["Kafka Consumer"],
        summary="Consume messages from a topic",
        description="""
Read messages from a Kafka topic.

**Consumer Group Behavior:**
- Multiple consumers with same `group_id` share the topic's partitions
- Each partition is consumed by EXACTLY ONE consumer in the group
- This enables horizontal scaling: add consumers to process faster

**auto_offset_reset:**
- `earliest`: read from the very beginning of the topic
- `latest`: only read messages produced AFTER this consumer connects

**Offset Tracking:**
- Kafka tracks WHERE each consumer group has read up to (the "offset")
- After reading, the offset is committed (saved to Kafka's internal topic)
- If a consumer restarts, it resumes from the last committed offset
        """,
        request=ConsumeMessagesSerializer,
        responses={200: dict, 400: dict}
    )
    def post(self, request):
        serializer = ConsumeMessagesSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            consumer = KafkaConsumerService(
                topics=[d["topic"]],
                group_id=d["group_id"],
                auto_offset_reset=d["auto_offset_reset"],
            )
            messages = consumer.consume_messages(
                max_messages=d["max_messages"],
                timeout_seconds=d["timeout_seconds"],
            )
            partition_info = consumer.get_partition_info()
            consumer.close()

            return Response({
                "topic": d["topic"],
                "group_id": d["group_id"],
                "messages_fetched": len(messages),
                "messages": messages,
                "partition_info": partition_info,
                "explanation": {
                    "offset": "Message position within its partition (unique, auto-increment)",
                    "partition": "Which partition this message came from",
                    "lag": "How many messages this group still hasn't processed",
                }
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class SeekOffsetView(APIView):
    """POST /api/kafka/consume/seek/ → Jump to specific offset"""

    @extend_schema(
        tags=["Kafka Consumer"],
        summary="Seek to a specific offset in a partition",
        description="""
Reposition a consumer to read from a specific offset.

**Use Cases:**
1. **Replay events**: seek to offset 0 to reprocess all messages
2. **Skip corrupt messages**: seek past a bad message
3. **Time-travel debugging**: jump to a specific point in the event log
4. **Exactly-once recovery**: seek to last successfully processed offset

After seeking, call /consume/ with the same group_id to read from that position.
        """,
        request=SeekOffsetSerializer,
        responses={200: dict, 400: dict}
    )
    def post(self, request):
        serializer = SeekOffsetSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        d = serializer.validated_data
        try:
            consumer = KafkaConsumerService(
                topics=[d["topic"]],
                group_id=d["group_id"],
                enable_auto_commit=False,
            )
            consumer.seek_to_offset(d["topic"], d["partition"], d["offset"])
            consumer.commit_offsets()
            consumer.close()

            return Response({
                "success": True,
                "topic": d["topic"],
                "partition": d["partition"],
                "new_offset": d["offset"],
                "group_id": d["group_id"],
                "message": f"Consumer group '{d['group_id']}' will now read from offset {d['offset']} in partition {d['partition']}",
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# ─────────────────────────────────────────────────────────
# CONSUMER GROUP MANAGEMENT
# ─────────────────────────────────────────────────────────

class ConsumerGroupListView(APIView):
    """GET /api/kafka/consumer-groups/ → List all consumer groups"""

    @extend_schema(
        tags=["Kafka Consumer Groups"],
        summary="List all consumer groups",
        description="""
Lists all consumer groups in the cluster.

A consumer group is identified by its `group_id`.
Multiple applications can each have their own group, and they ALL
receive ALL messages from a topic independently.

Example:
  - Topic: `platform.orders`
  - Group A (billing-service): processes each order for payment
  - Group B (inventory-service): processes each order for stock update
  - Group C (notification-service): sends confirmation emails
  Each group reads all messages independently at its own pace.
        """,
        responses={200: dict}
    )
    def get(self, request):
        try:
            groups = kafka_admin_service.list_consumer_groups()
            # Filter out internal groups
            user_groups = [g for g in groups if not g["group_id"].startswith("_")]
            return Response({
                "count": len(user_groups),
                "consumer_groups": user_groups,
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class ConsumerGroupDetailView(APIView):
    """GET /api/kafka/consumer-groups/<group_id>/ → Describe consumer group"""

    @extend_schema(
        tags=["Kafka Consumer Groups"],
        summary="Describe a consumer group",
        description="""
Get detailed state and member information for a consumer group.

**States:**
- `Stable`: Actively consuming, no rebalance in progress
- `Rebalancing`: Members are being reassigned partitions
- `Empty`: Group exists but has no active members
- `Dead`: Group has been cleaned up (no members, no offsets)

**Members:** Each active consumer in the group, with:
- Which partitions it currently owns
- Its client ID and host
        """,
        responses={200: dict, 404: dict}
    )
    def get(self, request, group_id):
        try:
            group = kafka_admin_service.describe_consumer_group(group_id)
            offsets = kafka_admin_service.get_consumer_group_offsets(group_id)
            return Response({
                "group": group,
                "offsets": offsets,
            })
        except Exception as e:
            return Response({"error": str(e)}, status=status.HTTP_404_NOT_FOUND)


# ─────────────────────────────────────────────────────────
# KAFKA CONCEPTS REFERENCE ENDPOINT
# ─────────────────────────────────────────────────────────

class KafkaConceptsView(APIView):
    """GET /api/kafka/concepts/ → Get Kafka concepts reference"""

    @extend_schema(
        tags=["Kafka Topics"],
        summary="Kafka concepts reference guide",
        description="Returns a structured reference of core Kafka concepts. Great for learning!",
        responses={200: dict}
    )
    def get(self, request):
        return Response({
            "kafka_concepts": {
                "topic": {
                    "definition": "Named channel for messages. Like a database table or a queue.",
                    "analogy": "A Kafka topic is like a WhatsApp group — multiple people can post, multiple people can read.",
                    "key_properties": {
                        "immutable": "Messages cannot be edited or deleted (only expired by retention policy)",
                        "ordered_per_partition": "Messages within a partition have a guaranteed order",
                        "durable": "Stored on disk, survives broker restarts",
                        "replayable": "Consumers can re-read from any offset at any time",
                    }
                },
                "partition": {
                    "definition": "An ordered, immutable log within a topic. The unit of parallelism.",
                    "analogy": "If a topic is a highway, partitions are the lanes.",
                    "why_it_matters": "More partitions = more consumers can read in parallel = higher throughput",
                    "ordering_guarantee": "Order is guaranteed WITHIN a partition, not across partitions",
                },
                "offset": {
                    "definition": "Auto-incrementing integer identifying a message's position in a partition.",
                    "starts_at": 0,
                    "example": "Partition 0 has messages at offsets 0, 1, 2, 3, 4...",
                    "consumer_tracking": "Consumers commit their offset so they know where to resume after restart",
                },
                "producer": {
                    "definition": "Client that writes messages to topics.",
                    "partitioning": {
                        "no_key": "Messages distributed round-robin across partitions",
                        "with_key": "hash(key) % num_partitions → same key always → same partition",
                        "custom": "Implement Partitioner interface for custom logic",
                    },
                    "delivery_guarantees": {
                        "at_most_once": "acks=0, no retries. May lose messages. Fastest.",
                        "at_least_once": "acks=1 or 'all', retries>0. May duplicate. Most common.",
                        "exactly_once": "acks='all', enable_idempotence=True, transactions. No loss, no duplicates.",
                    }
                },
                "consumer": {
                    "definition": "Client that reads messages from topics.",
                    "pull_model": "Consumer pulls messages at its own pace (vs push model)",
                    "consumer_group": "Set of consumers sharing work. Each partition consumed by ONE member.",
                    "offset_management": {
                        "auto_commit": "Kafka commits offset every auto_commit_interval_ms",
                        "manual_commit": "You call commit() after successful processing (exactly-once)",
                    }
                },
                "replication": {
                    "definition": "Each partition is copied to multiple brokers for fault tolerance.",
                    "leader": "One broker handles all reads/writes for a partition",
                    "follower": "Other brokers keep copies; take over if leader fails",
                    "isr": "In-Sync Replicas: followers fully caught up with leader",
                    "replication_factor_guide": {
                        "1": "No redundancy (dev only)",
                        "2": "Survives 1 broker failure",
                        "3": "Production standard — survives 2 failures",
                    }
                },
                "zookeeper_role": {
                    "definition": "Distributed coordination service used by Kafka",
                    "responsibilities": [
                        "Stores broker metadata (which brokers are alive)",
                        "Leader election (which broker leads which partition)",
                        "Consumer group coordination (in older Kafka)",
                        "Access control lists (ACLs)",
                    ],
                    "note": "Kafka 3.x+ supports KRaft mode: ZooKeeper-free Kafka using Raft consensus internally",
                },
                "retention": {
                    "time_based": "Delete messages older than retention.ms (default: 7 days)",
                    "size_based": "Delete oldest messages when topic exceeds retention.bytes",
                    "log_compaction": "Keep only latest message per key (for state snapshots)",
                    "key_insight": "Unlike traditional queues, Kafka doesn't delete messages after consumption",
                },
                "use_cases": {
                    "event_streaming": "Real-time user activity tracking (clicks, purchases)",
                    "log_aggregation": "Collect logs from many services into one place",
                    "change_data_capture": "Stream database changes to downstream systems",
                    "microservices_integration": "Decouple services with async messaging",
                    "metrics_monitoring": "Real-time application metrics pipeline",
                    "event_sourcing": "Store all state changes as immutable events",
                }
            }
        })
