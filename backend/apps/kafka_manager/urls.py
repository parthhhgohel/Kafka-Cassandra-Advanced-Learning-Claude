"""
URL patterns for Kafka Manager.
All routes prefixed with /api/kafka/ from core/urls.py
"""

from django.urls import path
from . import views

urlpatterns = [
    # ── CONCEPTS REFERENCE ───────────────────────────────
    path("concepts/", views.KafkaConceptsView.as_view(), name="kafka-concepts"),

    # ── TOPIC MANAGEMENT ─────────────────────────────────
    path("topics/", views.TopicListCreateView.as_view(), name="topic-list-create"),
    path("topics/<str:topic_name>/", views.TopicDetailView.as_view(), name="topic-detail"),
    path("topics/<str:topic_name>/offsets/", views.TopicOffsetsView.as_view(), name="topic-offsets"),

    # ── PRODUCER ─────────────────────────────────────────
    path("produce/", views.ProduceSingleMessageView.as_view(), name="produce-single"),
    path("produce/batch/", views.ProduceBatchView.as_view(), name="produce-batch"),
    path("produce/async/", views.ProduceAsyncView.as_view(), name="produce-async"),

    # ── CONSUMER ─────────────────────────────────────────
    path("consume/", views.ConsumeMessagesView.as_view(), name="consume-messages"),
    path("consume/seek/", views.SeekOffsetView.as_view(), name="seek-offset"),

    # ── CONSUMER GROUPS ───────────────────────────────────
    path("consumer-groups/", views.ConsumerGroupListView.as_view(), name="consumer-group-list"),
    path("consumer-groups/<str:group_id>/", views.ConsumerGroupDetailView.as_view(), name="consumer-group-detail"),
]
