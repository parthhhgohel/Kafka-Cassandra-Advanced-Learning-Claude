"""
DRF Serializers for Kafka Manager.
These validate incoming request data and serialize response data.
"""

from rest_framework import serializers


class TopicCreateSerializer(serializers.Serializer):
    """Serializer for creating a new Kafka topic."""
    name = serializers.CharField(
        max_length=249,
        help_text="Topic name (alphanumeric, dots, hyphens, underscores)"
    )
    num_partitions = serializers.IntegerField(
        default=3,
        min_value=1,
        max_value=100,
        help_text="Number of partitions. More partitions = more parallelism."
    )
    replication_factor = serializers.IntegerField(
        default=1,
        min_value=1,
        max_value=10,
        help_text="Number of replica copies. Must be <= number of brokers."
    )
    retention_ms = serializers.IntegerField(
        default=604800000,  # 7 days
        required=False,
        help_text="How long to retain messages in milliseconds. Default: 7 days."
    )
    cleanup_policy = serializers.ChoiceField(
        choices=["delete", "compact", "compact,delete"],
        default="delete",
        required=False,
        help_text=(
            "delete: remove old messages after retention period. "
            "compact: keep only latest message per key (changelog pattern)."
        )
    )

    def validate_name(self, value):
        """Topic names must match Kafka naming rules."""
        import re
        if not re.match(r'^[a-zA-Z0-9._-]+$', value):
            raise serializers.ValidationError(
                "Topic name can only contain alphanumeric characters, "
                "dots, hyphens, and underscores."
            )
        if value in [".", ".."]:
            raise serializers.ValidationError("Topic name cannot be '.' or '..'")
        return value


class ProduceMessageSerializer(serializers.Serializer):
    """Serializer for producing a single message to Kafka."""
    topic = serializers.CharField(help_text="Target topic name")
    payload = serializers.JSONField(help_text="Message payload (any JSON value)")
    key = serializers.CharField(
        required=False,
        allow_null=True,
        allow_blank=True,
        help_text=(
            "Optional partition routing key. "
            "Same key always goes to same partition (ordering guarantee)."
        )
    )
    partition = serializers.IntegerField(
        required=False,
        allow_null=True,
        min_value=0,
        help_text="Explicit partition to send to. Overrides key-based routing."
    )
    headers = serializers.DictField(
        required=False,
        default=dict,
        help_text="Optional message headers (key-value metadata, like HTTP headers)."
    )


class ProduceBatchSerializer(serializers.Serializer):
    """Serializer for producing multiple messages in a batch."""
    topic = serializers.CharField(help_text="Target topic name")
    messages = serializers.ListField(
        child=serializers.JSONField(),
        min_length=1,
        max_length=1000,
        help_text="List of message payloads to send as a batch."
    )
    key_field = serializers.CharField(
        required=False,
        allow_null=True,
        allow_blank=True,
        help_text=(
            "Field name in each message to use as partition key. "
            "E.g., 'user_id' ensures all messages for a user go to same partition."
        )
    )


class ConsumeMessagesSerializer(serializers.Serializer):
    """Serializer for consuming messages from Kafka."""
    topic = serializers.CharField(help_text="Topic to consume from")
    group_id = serializers.CharField(
        required=False,
        default="api-consumer-group",
        help_text=(
            "Consumer group ID. Consumers with same group share partitions. "
            "Different groups each get ALL messages independently."
        )
    )
    max_messages = serializers.IntegerField(
        default=20,
        min_value=1,
        max_value=500,
        help_text="Maximum number of messages to return per request."
    )
    auto_offset_reset = serializers.ChoiceField(
        choices=["earliest", "latest"],
        default="earliest",
        help_text=(
            "earliest: start from beginning of topic (good for learning). "
            "latest: only read new messages produced after subscribing."
        )
    )
    timeout_seconds = serializers.IntegerField(
        default=5,
        min_value=1,
        max_value=30,
        help_text="How long to wait for messages before returning."
    )


class SeekOffsetSerializer(serializers.Serializer):
    """Serializer for seeking to a specific offset."""
    topic = serializers.CharField()
    partition = serializers.IntegerField(min_value=0)
    offset = serializers.IntegerField(min_value=0)
    group_id = serializers.CharField(
        required=False,
        default="seek-consumer-group"
    )
