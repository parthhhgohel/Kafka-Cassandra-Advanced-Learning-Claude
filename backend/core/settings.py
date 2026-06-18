"""
============================================================
DJANGO SETTINGS - Enterprise Kafka + Cassandra Platform
============================================================
This settings file configures:
  - Django REST Framework (DRF)
  - Kafka connection parameters
  - Cassandra connection parameters
  - CORS for React frontend
  - Swagger/OpenAPI docs
============================================================
"""

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

# ─────────────────────────────────────────────────────────
# SECURITY
# ─────────────────────────────────────────────────────────
SECRET_KEY = os.environ.get(
    "DJANGO_SECRET_KEY",
    "enterprise-secret-key-change-in-production-xyz123"
)
DEBUG = os.environ.get("DJANGO_DEBUG", "True") == "True"
ALLOWED_HOSTS = os.environ.get("DJANGO_ALLOWED_HOSTS", "*").split(",")

# ─────────────────────────────────────────────────────────
# INSTALLED APPS
# ─────────────────────────────────────────────────────────
INSTALLED_APPS = [
    "django.contrib.admin",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "django.contrib.messages",
    "django.contrib.staticfiles",

    # Third-party
    "rest_framework",           # DRF: powerful API toolkit
    "corsheaders",              # Allow React to call this API
    "drf_spectacular",          # Auto-generate OpenAPI 3.0 schema

    # Our apps
    "apps.kafka_manager",       # Kafka producers, consumers, topic management
    "apps.cassandra_manager",   # Cassandra models, queries, schema management
    "apps.monitoring",          # Health checks, metrics, consumer lag
]

# ─────────────────────────────────────────────────────────
# MIDDLEWARE
# ─────────────────────────────────────────────────────────
MIDDLEWARE = [
    "corsheaders.middleware.CorsMiddleware",   # Must be FIRST
    "django.middleware.security.SecurityMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.common.CommonMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "django.contrib.messages.middleware.MessageMiddleware",
    "django.middleware.clickjacking.XFrameOptionsMiddleware",
]

ROOT_URLCONF = "core.urls"

TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "DIRS": [],
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.debug",
                "django.template.context_processors.request",
                "django.contrib.auth.context_processors.auth",
                "django.contrib.messages.context_processors.messages",
            ],
        },
    },
]

WSGI_APPLICATION = "core.wsgi.application"

# ─────────────────────────────────────────────────────────
# DATABASE (SQLite for Django admin/sessions only)
# All business data goes to Cassandra
# ─────────────────────────────────────────────────────────
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": BASE_DIR / "db.sqlite3",
    }
}

# ─────────────────────────────────────────────────────────
# STATIC FILES
# ─────────────────────────────────────────────────────────
STATIC_URL = "/static/"
STATIC_ROOT = BASE_DIR / "staticfiles"
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"

# ─────────────────────────────────────────────────────────
# CORS CONFIGURATION
# Allows the React frontend (port 5173) to call our API (port 8000)
# ─────────────────────────────────────────────────────────
CORS_ALLOW_ALL_ORIGINS = True   # In production: specify exact origins
CORS_ALLOW_CREDENTIALS = True

# ─────────────────────────────────────────────────────────
# DJANGO REST FRAMEWORK CONFIGURATION
# ─────────────────────────────────────────────────────────
REST_FRAMEWORK = {
    # Default renderer: JSON (add BrowsableAPIRenderer for dev HTML view)
    "DEFAULT_RENDERER_CLASSES": [
        "rest_framework.renderers.JSONRenderer",
        "rest_framework.renderers.BrowsableAPIRenderer",
    ],

    # Default parser: accepts JSON and form data
    "DEFAULT_PARSER_CLASSES": [
        "rest_framework.parsers.JSONParser",
        "rest_framework.parsers.FormParser",
        "rest_framework.parsers.MultiPartParser",
    ],

    # API schema generation
    "DEFAULT_SCHEMA_CLASS": "drf_spectacular.openapi.AutoSchema",

    # Pagination: return 20 items per page by default
    "DEFAULT_PAGINATION_CLASS": "rest_framework.pagination.PageNumberPagination",
    "PAGE_SIZE": 20,
}

# ─────────────────────────────────────────────────────────
# SWAGGER / OPENAPI DOCS CONFIGURATION
# Access at: http://localhost:8000/api/schema/swagger-ui/
# ─────────────────────────────────────────────────────────
SPECTACULAR_SETTINGS = {
    "TITLE": "Kafka + Cassandra Learning Platform API",
    "DESCRIPTION": """
## Enterprise Kafka + Cassandra Platform

This API covers **everything** about Apache Kafka and Apache Cassandra.

### Kafka Features:
- Topic management (create, delete, describe, list)
- Producer: send single/batch messages with partitioning strategies
- Consumer: read messages, manage offsets, consumer groups
- Consumer Group management and lag monitoring
- Schema Registry concepts
- Message compression, serialization

### Cassandra Features:
- Keyspace and table management
- CRUD operations with CQL
- Partition key strategies
- Consistency level demonstration
- TTL (Time To Live) records
- Batch operations
- Lightweight transactions (LWT)

### Monitoring:
- Kafka broker health
- Consumer lag per topic/partition
- Cassandra cluster status
- Topic throughput metrics
    """,
    "VERSION": "1.0.0",
    "SERVE_INCLUDE_SCHEMA": False,
    "COMPONENT_SPLIT_REQUEST": True,
    "TAGS": [
        {"name": "Kafka Topics", "description": "Create and manage Kafka topics"},
        {"name": "Kafka Producer", "description": "Produce messages to Kafka"},
        {"name": "Kafka Consumer", "description": "Consume messages from Kafka"},
        {"name": "Kafka Consumer Groups", "description": "Manage consumer groups"},
        {"name": "Cassandra Keyspaces", "description": "Manage Cassandra keyspaces"},
        {"name": "Cassandra Tables", "description": "Manage Cassandra tables"},
        {"name": "Cassandra CRUD", "description": "Data operations in Cassandra"},
        {"name": "Monitoring", "description": "Health checks and metrics"},
    ],
}

# ─────────────────────────────────────────────────────────
# KAFKA CONFIGURATION
# ─────────────────────────────────────────────────────────
KAFKA_CONFIG = {
    # Bootstrap servers: initial connection points to the cluster
    # After connecting, the client discovers all brokers automatically
    "BOOTSTRAP_SERVERS": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),

    # ── PRODUCER SETTINGS ────────────────────────────────
    "PRODUCER": {
        # How long to wait for leader acknowledgement
        # 'all' = wait for all in-sync replicas (strongest durability)
        # 1    = only wait for leader (faster, some risk)
        # 0    = fire and forget (fastest, no guarantee)
        "ACKS": "all",

        # Retry on transient failures (network blips, leader elections)
        "RETRIES": 3,

        # Batch multiple messages together before sending
        # Improves throughput at the cost of slight latency
        "BATCH_SIZE": 16384,  # 16KB

        # Wait up to 1ms to accumulate more messages into a batch
        "LINGER_MS": 1,

        # Buffer memory for unsent messages (32MB)
        "BUFFER_MEMORY": 33554432,

        # Compress messages using snappy (fast, moderate compression)
        # Options: none, gzip, snappy, lz4, zstd
        "COMPRESSION_TYPE": "snappy",

        # Max time to wait for a response
        "REQUEST_TIMEOUT_MS": 30000,

        # Maximum message size (1MB)
        "MAX_REQUEST_SIZE": 1048576,
    },

    # ── CONSUMER SETTINGS ────────────────────────────────
    "CONSUMER": {
        # Consumer group ID: consumers with same group share partitions
        # Each partition is consumed by exactly ONE consumer in a group
        "GROUP_ID": "django-kafka-learn-group",

        # What to do when no initial offset exists:
        # 'earliest' = start from beginning of topic
        # 'latest'   = only read new messages
        "AUTO_OFFSET_RESET": "earliest",

        # Automatically commit offsets every 5 seconds
        # Disable (False) for manual control (exactly-once processing)
        "ENABLE_AUTO_COMMIT": True,
        "AUTO_COMMIT_INTERVAL_MS": 5000,

        # Max records returned in a single poll() call
        "MAX_POLL_RECORDS": 500,

        # How long consumer waits for messages before returning empty
        "CONSUMER_TIMEOUT_MS": 1000,

        # Session timeout: if no heartbeat in this period → kicked from group
        "SESSION_TIMEOUT_MS": 30000,

        # How often consumer sends heartbeat to coordinator
        "HEARTBEAT_INTERVAL_MS": 3000,
    },

    # ── TOPIC DEFAULTS ───────────────────────────────────
    "TOPIC_DEFAULTS": {
        # Number of partitions per topic (enables parallel processing)
        # Rule of thumb: 1 partition per consumer you expect to run
        "NUM_PARTITIONS": 3,

        # Replication factor: copies of each partition
        # Must be <= number of brokers (we have 1 broker → use 1)
        "REPLICATION_FACTOR": 1,

        # Keep messages for 7 days (in milliseconds)
        "RETENTION_MS": 604800000,
    },

    # ── PRE-DEFINED TOPICS ───────────────────────────────
    "TOPICS": {
        "ORDERS": "platform.orders",           # Order events
        "USER_EVENTS": "platform.user-events", # User activity stream
        "NOTIFICATIONS": "platform.notifications",  # Push notifications
        "AUDIT_LOG": "platform.audit-log",     # Security audit trail
        "DEAD_LETTER": "platform.dead-letter", # Failed message processing
    },
}

# ─────────────────────────────────────────────────────────
# CASSANDRA CONFIGURATION
# ─────────────────────────────────────────────────────────
CASSANDRA_CONFIG = {
    # List of Cassandra seed nodes (contact points for initial connection)
    # Driver discovers the rest of the cluster from these seeds
    "HOSTS": os.environ.get("CASSANDRA_HOSTS", "localhost").split(","),

    # Default CQL native transport port
    "PORT": int(os.environ.get("CASSANDRA_PORT", "9042")),

    # Keyspace = database namespace (like a schema in PostgreSQL)
    "KEYSPACE": os.environ.get("CASSANDRA_KEYSPACE", "kafka_learn"),

    # REPLICATION STRATEGY:
    # SimpleStrategy = for single datacenter (dev/learning)
    # NetworkTopologyStrategy = for multi-datacenter (production)
    "REPLICATION_STRATEGY": "SimpleStrategy",
    "REPLICATION_FACTOR": 1,  # Number of copies of each row

    # DEFAULT CONSISTENCY LEVEL:
    # Determines how many replicas must respond for an operation to succeed
    #
    # ONE     = Fastest, weakest consistency (1 replica responds)
    # QUORUM  = Majority must respond (balance of speed + consistency)
    # ALL     = All replicas must respond (strongest, slowest)
    # LOCAL_QUORUM = Majority in local DC only (multi-DC deployments)
    "DEFAULT_CONSISTENCY": "ONE",

    # Connection pool settings
    "CONNECTION_TIMEOUT": 10,  # seconds
    "PROTOCOL_VERSION": 4,     # CQL protocol version
}

LANGUAGE_CODE = "en-us"
TIME_ZONE = "UTC"
USE_I18N = True
USE_TZ = True
