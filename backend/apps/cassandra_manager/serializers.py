"""DRF Serializers for Cassandra Manager."""

from rest_framework import serializers


class OrderCreateSerializer(serializers.Serializer):
    user_id = serializers.CharField(help_text="User identifier")
    product_name = serializers.CharField(help_text="Product being ordered")
    quantity = serializers.IntegerField(min_value=1, help_text="Number of items")
    price = serializers.FloatField(min_value=0, help_text="Price per item")
    metadata = serializers.DictField(required=False, default=dict, help_text="Extra order data")
    ttl_seconds = serializers.IntegerField(
        required=False, allow_null=True, min_value=1,
        help_text="Auto-delete this row after N seconds (Cassandra TTL feature)"
    )


class OrderStatusUpdateSerializer(serializers.Serializer):
    status = serializers.ChoiceField(
        choices=["pending", "confirmed", "processing", "shipped", "delivered", "cancelled"],
        help_text="New order status"
    )


class OrderStatusLWTSerializer(serializers.Serializer):
    expected_status = serializers.CharField(
        help_text="Current status expected (CAS condition)"
    )
    new_status = serializers.CharField(
        help_text="New status to apply (only if current matches expected)"
    )


class BatchOrdersSerializer(serializers.Serializer):
    orders = serializers.ListField(
        child=serializers.DictField(),
        min_length=1,
        max_length=50,
        help_text="List of order dicts (user_id, product_name, quantity, price)"
    )


class SessionCreateSerializer(serializers.Serializer):
    user_id = serializers.CharField()
    ip_address = serializers.CharField(default="127.0.0.1")
    user_agent = serializers.CharField(default="Mozilla/5.0")
    data = serializers.DictField(required=False, default=dict)
    ttl_seconds = serializers.IntegerField(
        default=3600,
        min_value=60,
        max_value=86400,
        help_text="Session TTL in seconds (60s to 24h)"
    )


class AuditLogCreateSerializer(serializers.Serializer):
    entity_type = serializers.CharField(help_text="Type of entity (order, user, product)")
    entity_id = serializers.CharField(help_text="Entity identifier")
    action = serializers.CharField(help_text="What happened (created, updated, deleted)")
    user_id = serializers.CharField(help_text="Who did it")
    details = serializers.DictField(required=False, default=dict, help_text="Additional context")
    ip_address = serializers.CharField(required=False, allow_null=True)


class CounterIncrementSerializer(serializers.Serializer):
    page_id = serializers.CharField(help_text="Identifier for the page/resource")
    counter_key = serializers.CharField(help_text="Which counter to increment (e.g., 'views')")
    amount = serializers.IntegerField(default=1, help_text="Amount to add (use negative to decrement)")


class RawCQLSerializer(serializers.Serializer):
    cql = serializers.CharField(
        help_text="SELECT CQL statement to execute (only SELECT allowed)"
    )
    params = serializers.ListField(
        required=False, default=list,
        help_text="Parameters for the CQL statement"
    )


class KafkaEventsQuerySerializer(serializers.Serializer):
    topic = serializers.CharField(help_text="Kafka topic name")
    partition = serializers.IntegerField(default=0, min_value=0)
    limit = serializers.IntegerField(default=20, min_value=1, max_value=200)
    consistency = serializers.ChoiceField(
        choices=["ONE", "QUORUM", "ALL", "LOCAL_QUORUM", "LOCAL_ONE"],
        default="ONE",
        help_text="Cassandra consistency level for this read"
    )
