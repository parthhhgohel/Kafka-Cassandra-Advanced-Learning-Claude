"""
Management command: python manage.py setup_cassandra

Creates the Cassandra keyspace and all tables.
Safe to run multiple times (uses IF NOT EXISTS).
"""

import logging
from django.core.management.base import BaseCommand
from apps.cassandra_manager.services import cassandra_service

logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = "Set up Cassandra keyspace and tables"

    def handle(self, *args, **options):
        self.stdout.write("Setting up Cassandra schema...")
        try:
            cassandra_service.setup_schema()
            self.stdout.write(self.style.SUCCESS("✅ Cassandra schema setup complete"))
        except Exception as e:
            self.stdout.write(self.style.ERROR(f"❌ Cassandra schema setup failed: {e}"))
            raise
