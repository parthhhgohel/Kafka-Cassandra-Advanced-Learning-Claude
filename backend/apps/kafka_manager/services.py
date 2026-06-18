"""
============================================================
KAFKA SERVICE LAYER
============================================================
This module is the heart of all Kafka operations.

KAFKA ARCHITECTURE RECAP:
─────────────────────────
                    ┌─────────────────────────────────┐
                    │         KAFKA CLUSTER            │
  PRODUCER          │  ┌─────────────┐                │   CONSUMER
  (sends messages)──┼─▶│   TOPIC     │                │   (reads messages)
                    │  │ ┌─────────┐ │                │
                    │  │ │Partition│ │◀─Offset 0,1,2──┼──▶ Consumer Group A
                    │  │ │   0     │ │                │
                    │  │ └─────────┘ │                │
                    │  │ ┌─────────┐ │                │
                    │  │ │Partition│ │                │
                    │  │ │   1     │ │                │
                    │  │ └─────────┘ │                │
                    │  └─────────────┘                │
                    └─────────────────────────────────┘

KEY CONCEPTS:
─────────────
• Topic      = Named stream of related messages (like a table or queue)
• Partition  = Ordered, immutable sequence of records in a topic
               Each partition is stored as a log file on disk
               Partitions enable parallelism (multiple consumers)
• Offset     = Unique, auto-incrementing ID of a message within a partition
               Consumers track their position using offsets
• Producer   = Client that appends messages to a topic
• Consumer   = Client that reads messages from a topic
• Consumer Group = Set of consumers that share work across partitions
                   Each partition is assigned to exactly ONE consumer
                   This enables horizontal scaling of message processing
• Broker     = Kafka server (multiple brokers = cluster)
• Replica    = Copy of a partition on another broker (fault tolerance)
• Leader     = Broker responsible for reads/writes on a partition
• ISR        = In-Sync Replicas: replicas fully caught up with leader

MESSAGE DELIVERY GUARANTEES:
────────────────────────────
• At-most-once:  Messages may be lost, never duplicated (acks=0)
• At-least-once: Messages never lost, may be duplicated (acks=1, retries>0)
• Exactly-once:  No loss, no duplication (requires idempotent producer + transactions)

PARTITIONING STRATEGIES:
─────────────────────────
• Round-robin (no key): spread load evenly
• Key-based hash: same key → same partition (ordering guarantee per key)
• Custom partitioner: your own logic
============================================================
"""

import json
import logging
import time
import uuid
from typing import Any, Dict, List, Optional, Callable
from datetime import datetime

from django.conf import settings
from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient, TopicPartition
from kafka.admin import (
    NewTopic,
    ConfigResource,
    ConfigResourceType,
)
from kafka.errors import (
    TopicAlreadyExistsError,
    UnknownTopicOrPartitionError,
    KafkaError,
)

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────
# SINGLETON PATTERN FOR KAFKA CLIENTS
# Creating a new producer/consumer per request is expensive.
# We reuse a single shared instance per process.
# ─────────────────────────────────────────────────────────
_producer_instance: Optional[KafkaProducer] = None
_admin_instance: Optional[KafkaAdminClient] = None


def get_kafka_config() -> Dict:
    """Return Kafka configuration from Django settings."""
    return settings.KAFKA_CONFIG


def get_bootstrap_servers() -> str:
    """Return Kafka bootstrap server address."""
    return get_kafka_config()["BOOTSTRAP_SERVERS"]


# ─────────────────────────────────────────────────────────
# SERIALIZERS
# Kafka works with bytes. We convert Python objects to bytes.
# JSON serialization is most common for structured data.
# ─────────────────────────────────────────────────────────
def json_serializer(data: Any) -> bytes:
    """
    Serialize Python dict/list to JSON bytes.

    Kafka messages are raw bytes. JSON is the most common format
    because it's human-readable and language-agnostic.

    Alternatives:
      - Avro: binary format with schema (use with Schema Registry)
      - Protobuf: Google's binary format (very compact)
      - MessagePack: binary JSON alternative (faster than JSON)
    """
    if data is None:
        return None
    return json.dumps(data, default=str).encode("utf-8")


def json_deserializer(data: bytes) -> Any:
    """Deserialize JSON bytes to Python object."""
    if data is None:
        return None
    return json.loads(data.decode("utf-8"))


def string_serializer(data: str) -> bytes:
    """Serialize string key to bytes (for message keys)."""
    if data is None:
        return None
    return str(data).encode("utf-8")


# ─────────────────────────────────────────────────────────
# KAFKA PRODUCER SERVICE
# ─────────────────────────────────────────────────────────
class KafkaProducerService:
    """
    Enterprise Kafka Producer.

    A producer sends messages to Kafka topics. Each message has:
      - topic: where to send it
      - value: the message payload (bytes)
      - key: optional routing key (same key → same partition)
      - headers: optional metadata (like HTTP headers)
      - partition: optional explicit partition assignment
      - timestamp: optional custom timestamp

    BATCHING:
    Producers automatically batch messages for efficiency:
      batch_size=16384: accumulate up to 16KB before sending
      linger_ms=1: wait 1ms for more messages to arrive

    ACKNOWLEDGEMENTS (acks):
      acks=0: Send and forget (fastest, risky)
      acks=1: Leader confirms receipt (default)
      acks='all': All ISR replicas confirm (slowest, safest)

    IDEMPOTENT PRODUCER:
    Setting enable_idempotence=True ensures exactly-once delivery
    by assigning sequence numbers to messages. Requires acks='all'.
    """

    def __init__(self):
        cfg = get_kafka_config()
        producer_cfg = cfg["PRODUCER"]
        self._producer = None
        self._config = producer_cfg
        self._bootstrap_servers = cfg["BOOTSTRAP_SERVERS"]

    def _get_producer(self) -> KafkaProducer:
        """Lazy-initialize the producer (singleton per process)."""
        global _producer_instance
        if _producer_instance is None:
            _producer_instance = KafkaProducer(
                # Kafka cluster address(es)
                bootstrap_servers=self._bootstrap_servers,

                # Serialize message VALUE as JSON bytes
                value_serializer=json_serializer,

                # Serialize message KEY as UTF-8 string bytes
                key_serializer=string_serializer,

                # Acknowledgement mode (all = strongest durability)
                acks=self._config["ACKS"],

                # Retry on transient errors (network, leader election)
                retries=self._config["RETRIES"],

                # Batch size: accumulate bytes before network send
                batch_size=self._config["BATCH_SIZE"],

                # Linger: wait this many ms for batch to fill up
                linger_ms=self._config["LINGER_MS"],

                # Compression: reduces network bandwidth
                # snappy = fast compression (good for high throughput)
                compression_type=self._config["COMPRESSION_TYPE"],

                # Total memory for buffering unsent records
                buffer_memory=self._config["BUFFER_MEMORY"],

                # Request timeout: how long to wait for ack
                request_timeout_ms=self._config["REQUEST_TIMEOUT_MS"],

                # Max single message size
                max_request_size=self._config["MAX_REQUEST_SIZE"],
            )
            logger.info("Kafka producer initialized successfully")
        return _producer_instance

    def send_message(
        self,
        topic: str,
        value: Any,
        key: Optional[str] = None,
        headers: Optional[List] = None,
        partition: Optional[int] = None,
    ) -> Dict:
        """
        Send a single message to a Kafka topic.

        PARTITIONING LOGIC:
        1. If `partition` is specified → use that partition
        2. Elif `key` is specified → hash(key) % num_partitions
           (Same key always goes to same partition → ordering guarantee)
        3. Else → round-robin across partitions

        Returns metadata about where the message was stored.
        """
        producer = self._get_producer()

        # Add standard metadata to every message
        envelope = {
            "message_id": str(uuid.uuid4()),
            "timestamp": datetime.utcnow().isoformat(),
            "topic": topic,
            "payload": value,
        }

        try:
            # send() is non-blocking: returns a Future
            future = producer.send(
                topic=topic,
                value=envelope,
                key=key,
                headers=headers or [],
                partition=partition,
            )

            # .get() blocks until the broker acknowledges the message
            # This confirms the message was durably stored
            record_metadata = future.get(timeout=10)

            result = {
                "success": True,
                "message_id": envelope["message_id"],
                "topic": record_metadata.topic,
                "partition": record_metadata.partition,
                "offset": record_metadata.offset,
                "timestamp": record_metadata.timestamp,
                "serialized_key_size": record_metadata.serialized_key_size,
                "serialized_value_size": record_metadata.serialized_value_size,
            }

            logger.info(
                f"Message sent to {topic}[{result['partition']}]@{result['offset']}"
            )
            return result

        except KafkaError as e:
            logger.error(f"Failed to send message to {topic}: {e}")
            raise

    def send_batch(
        self,
        topic: str,
        messages: List[Dict],
        key_field: Optional[str] = None,
    ) -> List[Dict]:
        """
        Send multiple messages efficiently in a batch.

        Kafka's producer automatically batches messages that arrive
        close together in time. This method sends many messages
        quickly so they get batched by the client buffer.

        key_field: if set, extract this field from each message as the
                   partition key (ensures related messages go to same partition)
        """
        producer = self._get_producer()
        futures = []
        results = []

        for msg in messages:
            key = str(msg.get(key_field)) if key_field and key_field in msg else None
            envelope = {
                "message_id": str(uuid.uuid4()),
                "timestamp": datetime.utcnow().isoformat(),
                "topic": topic,
                "payload": msg,
            }
            # Send all messages without blocking (fire all, then wait)
            future = producer.send(topic=topic, value=envelope, key=key)
            futures.append((future, envelope["message_id"]))

        # Flush ensures all buffered messages are sent
        producer.flush()

        # Now collect results
        for future, msg_id in futures:
            try:
                meta = future.get(timeout=10)
                results.append({
                    "success": True,
                    "message_id": msg_id,
                    "topic": meta.topic,
                    "partition": meta.partition,
                    "offset": meta.offset,
                })
            except KafkaError as e:
                results.append({
                    "success": False,
                    "message_id": msg_id,
                    "error": str(e),
                })

        return results

    def send_with_callback(
        self,
        topic: str,
        value: Any,
        key: Optional[str] = None,
        on_success: Optional[Callable] = None,
        on_error: Optional[Callable] = None,
    ) -> Dict:
        """
        Send message with async callbacks (non-blocking pattern).

        The producer sends the message and immediately returns.
        The callback fires asynchronously when the broker responds.

        USE CASE: High-throughput scenarios where you don't need to
        wait for each message to be confirmed individually.
        """
        producer = self._get_producer()
        msg_id = str(uuid.uuid4())
        envelope = {
            "message_id": msg_id,
            "timestamp": datetime.utcnow().isoformat(),
            "payload": value,
        }

        def _on_send_success(record_metadata):
            result = {
                "partition": record_metadata.partition,
                "offset": record_metadata.offset,
                "topic": record_metadata.topic,
            }
            logger.info(f"Async message {msg_id} delivered to {record_metadata.topic}")
            if on_success:
                on_success(result)

        def _on_send_error(excp):
            logger.error(f"Async message {msg_id} failed: {excp}")
            if on_error:
                on_error(str(excp))

        producer.send(
            topic=topic, value=envelope, key=key
        ).add_callback(_on_send_success).add_errback(_on_send_error)

        return {"message_id": msg_id, "status": "queued"}

    def flush(self):
        """Force send all buffered messages immediately."""
        if _producer_instance:
            _producer_instance.flush()

    def close(self):
        """Gracefully close the producer (flushes remaining messages)."""
        global _producer_instance
        if _producer_instance:
            _producer_instance.close()
            _producer_instance = None


# ─────────────────────────────────────────────────────────
# KAFKA CONSUMER SERVICE
# ─────────────────────────────────────────────────────────
class KafkaConsumerService:
    """
    Enterprise Kafka Consumer.

    CONSUMER GROUP MECHANICS:
    ─────────────────────────
    When multiple consumers share a group_id:
      - Kafka assigns each partition to exactly ONE consumer
      - If you have 3 partitions and 3 consumers → 1 each
      - If you have 3 partitions and 2 consumers → one gets 2 partitions
      - If you have 3 partitions and 4 consumers → 1 consumer is idle

    REBALANCING:
    When a consumer joins/leaves a group, Kafka redistributes
    partition assignments. During rebalance, consumption pauses.

    OFFSET MANAGEMENT:
    ─────────────────
    The offset is a cursor tracking what you've read.
    Committing an offset marks messages up to that point as "processed".

    Auto-commit: Kafka commits every auto_commit_interval_ms
    Manual commit: You control exactly when to commit
                   → Better for exactly-once processing

    BACKPRESSURE:
    Kafka consumers pull messages at their own pace.
    If processing is slow, messages accumulate in Kafka (not RAM).
    This is Kafka's "consumer-driven" model (vs push-based queues).
    """

    def __init__(
        self,
        topics: List[str],
        group_id: Optional[str] = None,
        auto_offset_reset: str = "earliest",
        enable_auto_commit: bool = True,
    ):
        cfg = get_kafka_config()
        consumer_cfg = cfg["CONSUMER"]

        self._consumer = KafkaConsumer(
            *topics,  # Topics to subscribe to
            bootstrap_servers=cfg["BOOTSTRAP_SERVERS"],

            # GROUP ID: consumers sharing this ID form a consumer group
            # Each partition is consumed by ONE member of the group
            group_id=group_id or consumer_cfg["GROUP_ID"],

            # What to do when this consumer has never read from a topic
            # 'earliest' = start from message 0 (great for learning)
            # 'latest'   = only read messages produced AFTER connecting
            auto_offset_reset=auto_offset_reset,

            # AUTO COMMIT: periodically save your read position
            # If your app crashes, you restart from last committed offset
            enable_auto_commit=enable_auto_commit,
            auto_commit_interval_ms=consumer_cfg["AUTO_COMMIT_INTERVAL_MS"],

            # DESERIALIZE: convert bytes back to Python objects
            value_deserializer=json_deserializer,
            key_deserializer=json_deserializer,

            # How many records to fetch per poll() call
            max_poll_records=consumer_cfg["MAX_POLL_RECORDS"],

            # How long to wait for messages before returning empty
            consumer_timeout_ms=consumer_cfg["CONSUMER_TIMEOUT_MS"],

            # Session timeout: broker removes consumer if no heartbeat
            session_timeout_ms=consumer_cfg["SESSION_TIMEOUT_MS"],

            # Heartbeat interval: consumer tells broker it's alive
            heartbeat_interval_ms=consumer_cfg["HEARTBEAT_INTERVAL_MS"],
        )
        self._topics = topics
        logger.info(f"Consumer subscribed to topics: {topics}")

    def consume_messages(
        self,
        max_messages: int = 100,
        timeout_seconds: int = 5,
    ) -> List[Dict]:
        """
        Consume messages from subscribed topics.

        POLL LOOP:
        The consumer calls poll() repeatedly to fetch records.
        Each poll() fetches up to max_poll_records messages.
        If no messages arrive within consumer_timeout_ms, it returns empty.

        PARTITION ASSIGNMENT:
        When you subscribe to a topic (not assign specific partitions),
        Kafka automatically assigns partitions from the topic to this consumer.
        The assignment is based on the consumer group coordination.
        """
        messages = []
        deadline = time.time() + timeout_seconds

        try:
            for record in self._consumer:
                """
                RECORD STRUCTURE:
                record.topic     = which topic this came from
                record.partition = which partition (0, 1, 2, ...)
                record.offset    = position within the partition
                record.key       = optional routing key (bytes → deserialized)
                record.value     = message payload (bytes → deserialized)
                record.timestamp = producer timestamp (Unix ms)
                record.headers   = list of (key, value) header tuples
                """
                messages.append({
                    "topic": record.topic,
                    "partition": record.partition,
                    "offset": record.offset,
                    "key": record.key,
                    "value": record.value,
                    "timestamp": record.timestamp,
                    "timestamp_type": record.timestamp_type,
                    "headers": [
                        (k, v.decode() if v else None)
                        for k, v in record.headers
                    ],
                })

                if len(messages) >= max_messages:
                    break
                if time.time() > deadline:
                    break

        except StopIteration:
            # Consumer timeout: no more messages available
            pass

        return messages

    def get_partition_info(self) -> List[Dict]:
        """
        Return current partition assignments and offsets.

        This shows you exactly where each consumer is positioned
        in each partition: beginning, end, and current offset.

        CONSUMER LAG = end_offset - current_offset
        High lag means the consumer is falling behind the producer.
        """
        info = []
        try:
            assignment = self._consumer.assignment()
            for tp in assignment:
                # Current committed offset (where we've read up to)
                committed = self._consumer.committed(tp)

                # End offset (latest available message + 1)
                end_offsets = self._consumer.end_offsets([tp])
                end_offset = end_offsets.get(tp, 0)

                # Beginning offset (oldest available message)
                beginning_offsets = self._consumer.beginning_offsets([tp])
                beginning_offset = beginning_offsets.get(tp, 0)

                current_offset = committed.offset if committed else beginning_offset

                info.append({
                    "topic": tp.topic,
                    "partition": tp.partition,
                    "beginning_offset": beginning_offset,
                    "current_offset": current_offset,
                    "end_offset": end_offset,
                    "lag": max(0, end_offset - current_offset),
                    "committed": committed.offset if committed else None,
                })
        except Exception as e:
            logger.warning(f"Could not get partition info: {e}")

        return info

    def seek_to_beginning(self):
        """
        Reset consumer position to the BEGINNING of all partitions.
        Re-read all messages from the start.
        Useful for replaying a topic from scratch.
        """
        self._consumer.seek_to_beginning()

    def seek_to_end(self):
        """
        Skip to the END of all partitions.
        Only read NEW messages produced after this point.
        """
        self._consumer.seek_to_end()

    def seek_to_offset(self, topic: str, partition: int, offset: int):
        """
        Jump to a specific offset in a specific partition.
        Useful for replaying from a known point in time.
        """
        tp = TopicPartition(topic, partition)
        self._consumer.seek(tp, offset)

    def commit_offsets(self):
        """
        Manually commit current offsets.
        Use with enable_auto_commit=False for exactly-once processing.

        Pattern for exactly-once:
          1. Poll records
          2. Process each record
          3. Commit offsets ONLY after successful processing
          → If processing fails, uncommitted → reprocessed on restart
        """
        self._consumer.commit()

    def close(self):
        """Close consumer and release partition assignments."""
        self._consumer.close()


# ─────────────────────────────────────────────────────────
# KAFKA ADMIN SERVICE
# ─────────────────────────────────────────────────────────
class KafkaAdminService:
    """
    Enterprise Kafka Admin Client.

    The Admin client manages the Kafka cluster:
      - Create/delete topics
      - Describe topics (partitions, replicas, leaders)
      - List consumer groups
      - Get consumer group offsets and lag
      - Alter topic configurations
      - Delete consumer group offsets (reset consumer position)
    """

    def __init__(self):
        global _admin_instance
        cfg = get_kafka_config()
        if _admin_instance is None:
            _admin_instance = KafkaAdminClient(
                bootstrap_servers=cfg["BOOTSTRAP_SERVERS"],
                client_id="django-admin-client",
                request_timeout_ms=30000,
            )
        self._admin = _admin_instance

    def create_topic(
        self,
        name: str,
        num_partitions: int = 3,
        replication_factor: int = 1,
        config: Optional[Dict] = None,
    ) -> Dict:
        """
        Create a Kafka topic.

        TOPIC CONFIGURATION KEYS:
          retention.ms        = How long to keep messages (default: 7 days)
          retention.bytes     = Max topic size before deleting old segments
          cleanup.policy      = 'delete' (expire) or 'compact' (keep last per key)
          max.message.bytes   = Max message size
          compression.type    = Message compression

        COMPACTED TOPICS:
        With cleanup.policy=compact, Kafka keeps only the LATEST message
        per key. Perfect for changelog/event-sourcing patterns.
        E.g., user profile updates: only last state matters.

        DELETE TOPICS:
        With cleanup.policy=delete, old messages are deleted after
        retention.ms milliseconds. Perfect for event streams.
        """
        topic_config = config or {}

        new_topic = NewTopic(
            name=name,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
            topic_configs=topic_config,
        )

        try:
            result = self._admin.create_topics(
                new_topics=[new_topic],
                validate_only=False,
            )
            return {
                "success": True,
                "topic": name,
                "num_partitions": num_partitions,
                "replication_factor": replication_factor,
                "config": topic_config,
            }
        except TopicAlreadyExistsError:
            return {
                "success": False,
                "error": f"Topic '{name}' already exists",
                "topic": name,
            }
        except Exception as e:
            raise Exception(f"Failed to create topic '{name}': {str(e)}")

    def delete_topic(self, name: str) -> Dict:
        """
        Delete a Kafka topic and all its data.
        WARNING: This is irreversible. All messages in the topic are lost.
        """
        try:
            self._admin.delete_topics(topics=[name], timeout_ms=30000)
            return {"success": True, "topic": name}
        except UnknownTopicOrPartitionError:
            return {"success": False, "error": f"Topic '{name}' does not exist"}
        except Exception as e:
            raise Exception(f"Failed to delete topic '{name}': {str(e)}")

    def list_topics(self) -> List[Dict]:
        """
        List all topics in the cluster.

        Returns metadata including:
        - Number of partitions per topic
        - Replication factor
        - Leader broker for each partition
        - In-sync replicas (ISR)
        """
        try:
            metadata = self._admin.describe_topics(
                self._admin.list_topics()
            )
            topics = []
            for topic_meta in metadata:
                partitions = []
                for partition in topic_meta["partitions"]:
                    partitions.append({
                        "partition_id": partition["partition"],
                        "leader": partition["leader"],
                        "replicas": partition["replicas"],
                        "isr": partition["isr"],  # In-Sync Replicas
                        "offline_replicas": partition.get("offline_replicas", []),
                    })

                topics.append({
                    "name": topic_meta["topic"],
                    "is_internal": topic_meta.get("is_internal", False),
                    "num_partitions": len(partitions),
                    "partitions": partitions,
                })

            # Filter out internal topics (__consumer_offsets, etc.)
            user_topics = [t for t in topics if not t["is_internal"]]
            return sorted(user_topics, key=lambda x: x["name"])

        except Exception as e:
            logger.error(f"Failed to list topics: {e}")
            raise

    def describe_topic(self, name: str) -> Dict:
        """
        Get detailed information about a single topic.

        Includes partition leaders, replicas, ISR, and config.
        """
        try:
            metadata = self._admin.describe_topics([name])
            if not metadata:
                raise ValueError(f"Topic '{name}' not found")

            topic_meta = metadata[0]
            partitions = []
            for p in topic_meta["partitions"]:
                partitions.append({
                    "partition_id": p["partition"],
                    "leader": p["leader"],
                    "replicas": p["replicas"],
                    "isr": p["isr"],
                })

            return {
                "name": topic_meta["topic"],
                "is_internal": topic_meta.get("is_internal", False),
                "num_partitions": len(partitions),
                "partitions": partitions,
            }
        except Exception as e:
            raise Exception(f"Failed to describe topic '{name}': {str(e)}")

    def list_consumer_groups(self) -> List[Dict]:
        """
        List all consumer groups in the cluster.

        A consumer group is a set of consumers sharing work.
        Groups have states:
          - Stable:   actively consuming
          - Empty:    no active consumers
          - Rebalancing: members joining/leaving
          - Dead:     no members and no offsets
        """
        try:
            groups = self._admin.list_consumer_groups()
            result = []
            for group_id, protocol_type in groups:
                result.append({
                    "group_id": group_id,
                    "protocol_type": protocol_type,
                })
            return result
        except Exception as e:
            logger.error(f"Failed to list consumer groups: {e}")
            raise

    def describe_consumer_group(self, group_id: str) -> Dict:
        """
        Get detailed state of a consumer group.

        Shows:
        - Group state (Stable, Rebalancing, Empty, Dead)
        - Members: which consumer has which partitions
        - Protocol: assignment strategy (RangeAssignor, RoundRobinAssignor)
        """
        try:
            descriptions = self._admin.describe_consumer_groups([group_id])
            if not descriptions:
                raise ValueError(f"Consumer group '{group_id}' not found")

            group = descriptions[0]
            members = []
            for member in group.members:
                assignment = member.member_assignment
                partitions = []
                if assignment and hasattr(assignment, 'assignment'):
                    for topic, parts in assignment.assignment:
                        for partition in parts:
                            partitions.append({
                                "topic": topic,
                                "partition": partition
                            })
                members.append({
                    "member_id": member.member_id,
                    "client_id": member.client_id,
                    "client_host": member.client_host,
                    "assigned_partitions": partitions,
                })

            return {
                "group_id": group.group_id,
                "state": group.state,
                "protocol_type": group.protocol_type,
                "protocol": group.protocol,
                "coordinator": {
                    "id": group.coordinator.nodeId if group.coordinator else None,
                    "host": group.coordinator.host if group.coordinator else None,
                    "port": group.coordinator.port if group.coordinator else None,
                },
                "members": members,
                "num_members": len(members),
            }
        except Exception as e:
            raise Exception(f"Failed to describe group '{group_id}': {str(e)}")

    def get_consumer_group_offsets(self, group_id: str) -> List[Dict]:
        """
        Get committed offsets for a consumer group.

        CONSUMER LAG:
        Lag = (latest offset in partition) - (committed offset of group)
        High lag = group is behind. Either:
          a) Producer is faster than consumer (scale up consumers)
          b) Consumer is slow (optimize processing logic)
          c) Consumer is dead/paused
        """
        try:
            offsets = self._admin.list_consumer_group_offsets(group_id)
            result = []
            for tp, offset_meta in offsets.items():
                result.append({
                    "topic": tp.topic,
                    "partition": tp.partition,
                    "committed_offset": offset_meta.offset,
                    "metadata": offset_meta.metadata,
                })
            return result
        except Exception as e:
            raise Exception(f"Failed to get offsets for group '{group_id}': {str(e)}")

    def get_topic_offsets(self, topic_name: str) -> Dict:
        """
        Get beginning and end offsets for all partitions in a topic.
        Used to calculate consumer lag and total message count.
        """
        try:
            # We need a temporary consumer to query offsets
            from kafka import KafkaConsumer as KC
            consumer = KC(
                bootstrap_servers=get_bootstrap_servers(),
                group_id=None,  # No group = standalone offset query
                enable_auto_commit=False,
                consumer_timeout_ms=5000,
            )

            # Get partition count
            partitions = consumer.partitions_for_topic(topic_name)
            if not partitions:
                consumer.close()
                return {"topic": topic_name, "partitions": [], "total_messages": 0}

            topic_partitions = [
                TopicPartition(topic_name, p) for p in partitions
            ]

            beginning = consumer.beginning_offsets(topic_partitions)
            end = consumer.end_offsets(topic_partitions)
            consumer.close()

            partition_info = []
            total_messages = 0
            for tp in topic_partitions:
                begin_off = beginning.get(tp, 0)
                end_off = end.get(tp, 0)
                message_count = max(0, end_off - begin_off)
                total_messages += message_count
                partition_info.append({
                    "partition": tp.partition,
                    "beginning_offset": begin_off,
                    "end_offset": end_off,
                    "message_count": message_count,
                })

            return {
                "topic": topic_name,
                "partitions": partition_info,
                "total_messages": total_messages,
            }
        except Exception as e:
            logger.error(f"Failed to get offsets for topic {topic_name}: {e}")
            raise

    def close(self):
        """Close admin client."""
        global _admin_instance
        if _admin_instance:
            _admin_instance.close()
            _admin_instance = None


# Module-level service instances (lazy singletons)
kafka_producer_service = KafkaProducerService()
kafka_admin_service = KafkaAdminService()
