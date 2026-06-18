"""
Management command: python manage.py create_kafka_topics

Creates all predefined Kafka topics at startup.
This ensures topics exist before the application starts producing/consuming.
"""

import logging
from django.core.management.base import BaseCommand
from django.conf import settings
from apps.kafka_manager.services import kafka_admin_service

logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = "Create all predefined Kafka topics"

    def handle(self, *args, **options):
        self.stdout.write("Creating Kafka topics...")

        topics_config = settings.KAFKA_CONFIG["TOPICS"]
        defaults = settings.KAFKA_CONFIG["TOPIC_DEFAULTS"]

        created = 0
        skipped = 0

        for topic_key, topic_name in topics_config.items():
            result = kafka_admin_service.create_topic(
                name=topic_name,
                num_partitions=defaults["NUM_PARTITIONS"],
                replication_factor=defaults["REPLICATION_FACTOR"],
                config={
                    "retention.ms": str(defaults["RETENTION_MS"]),
                    "cleanup.policy": "delete",
                },
            )
            if result["success"]:
                self.stdout.write(
                    self.style.SUCCESS(f"  ✅ Created topic: {topic_name}")
                )
                created += 1
            else:
                self.stdout.write(
                    self.style.WARNING(f"  ⏭  Skipped (exists): {topic_name}")
                )
                skipped += 1

        # Also create a compacted topic to demonstrate log compaction
        compact_result = kafka_admin_service.create_topic(
            name="platform.user-profiles",
            num_partitions=3,
            replication_factor=1,
            config={
                "cleanup.policy": "compact",
                "min.cleanable.dirty.ratio": "0.1",
            },
        )
        if compact_result["success"]:
            self.stdout.write(
                self.style.SUCCESS("  ✅ Created compacted topic: platform.user-profiles")
            )
            created += 1

        self.stdout.write(
            self.style.SUCCESS(
                f"\nDone! Created: {created}, Already existed: {skipped}"
            )
        )
