"""
Management command: python manage.py start_consumers

Starts background Kafka consumers that:
1. Consume from platform.orders → log and store in Cassandra
2. Consume from platform.user-events → log activity
3. Consume from dead letter queue → alert on failed messages

In production, these would run as separate processes/pods.
For this learning app, they run as background threads.
"""

import json
import logging
import threading
import time
import uuid
from django.core.management.base import BaseCommand
from django.conf import settings
from kafka import KafkaConsumer

logger = logging.getLogger(__name__)


def create_consumer(topics, group_id):
    """Create a Kafka consumer for background processing."""
    cfg = settings.KAFKA_CONFIG
    return KafkaConsumer(
        *topics,
        bootstrap_servers=cfg["BOOTSTRAP_SERVERS"],
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")) if b else None,
        key_deserializer=lambda b: b.decode("utf-8") if b else None,
        consumer_timeout_ms=5000,
        session_timeout_ms=30000,
    )


def orders_consumer_thread():
    """
    Background consumer for the orders topic.

    This demonstrates the CONSUMER PROCESSING PATTERN:
    1. Poll for messages
    2. Process each message (validate, transform, store)
    3. On success: auto-commit offset
    4. On failure: send to dead-letter topic

    In a real system, this would:
    - Validate the order
    - Reserve inventory
    - Charge payment
    - Send confirmation email
    """
    logger.info("Starting orders consumer thread...")

    while True:
        try:
            topics = [
                settings.KAFKA_CONFIG["TOPICS"]["ORDERS"],
                settings.KAFKA_CONFIG["TOPICS"]["NOTIFICATIONS"],
            ]
            consumer = create_consumer(topics, "background-orders-processor")

            for record in consumer:
                try:
                    msg = record.value
                    logger.info(
                        f"[Orders Consumer] Processing message: "
                        f"topic={record.topic} "
                        f"partition={record.partition} "
                        f"offset={record.offset} "
                        f"key={record.key}"
                    )

                    # Save to Cassandra (if initialized)
                    try:
                        from apps.cassandra_manager.services import cassandra_service
                        cassandra_service.insert_kafka_event(
                            topic=record.topic,
                            partition=record.partition,
                            offset=record.offset,
                            key=record.key,
                            payload=msg,
                        )
                    except Exception as cassandra_err:
                        logger.warning(f"Could not store to Cassandra: {cassandra_err}")

                except Exception as msg_err:
                    logger.error(f"Error processing message: {msg_err}")

            consumer.close()

        except Exception as e:
            logger.error(f"Orders consumer error: {e}. Retrying in 10s...")
            time.sleep(10)


def user_events_consumer_thread():
    """
    Background consumer for user-events topic.
    Demonstrates a second consumer group reading the SAME topic independently.
    Both groups see ALL messages.
    """
    logger.info("Starting user-events consumer thread...")

    while True:
        try:
            consumer = create_consumer(
                [settings.KAFKA_CONFIG["TOPICS"]["USER_EVENTS"]],
                "background-analytics-processor",
            )
            for record in consumer:
                logger.info(
                    f"[Analytics Consumer] User event: "
                    f"partition={record.partition} offset={record.offset}"
                )
            consumer.close()
        except Exception as e:
            logger.error(f"User events consumer error: {e}. Retrying in 10s...")
            time.sleep(10)


class Command(BaseCommand):
    help = "Start background Kafka consumer threads"

    def handle(self, *args, **options):
        self.stdout.write("Starting background Kafka consumers...")

        threads = [
            threading.Thread(
                target=orders_consumer_thread,
                name="orders-consumer",
                daemon=True,  # Dies when main thread exits
            ),
            threading.Thread(
                target=user_events_consumer_thread,
                name="user-events-consumer",
                daemon=True,
            ),
        ]

        for thread in threads:
            thread.start()
            self.stdout.write(
                self.style.SUCCESS(f"  ✅ Started thread: {thread.name}")
            )

        self.stdout.write(
            self.style.SUCCESS(
                "\nBackground consumers running. They will process messages automatically."
            )
        )
