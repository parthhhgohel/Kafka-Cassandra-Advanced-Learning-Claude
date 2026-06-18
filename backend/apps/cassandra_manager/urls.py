"""
URL patterns for Cassandra Manager.
All routes prefixed with /api/cassandra/ from core/urls.py
"""

from django.urls import path
from . import views

urlpatterns = [
    # ── CONCEPTS REFERENCE ───────────────────────────────
    path("concepts/", views.CassandraConceptsView.as_view(), name="cassandra-concepts"),

    # ── CLUSTER & SCHEMA INFO ────────────────────────────
    path("cluster/", views.ClusterInfoView.as_view(), name="cluster-info"),
    path("tables/<str:table_name>/", views.TableInfoView.as_view(), name="table-info"),

    # ── ORDERS CRUD ──────────────────────────────────────
    path("orders/", views.OrderListCreateView.as_view(), name="order-list-create"),
    path("orders/<str:order_id>/", views.OrderDetailView.as_view(), name="order-detail"),
    path("orders/<str:order_id>/lwt/", views.OrderStatusLWTView.as_view(), name="order-lwt"),
    path("orders/user/<str:user_id>/", views.OrdersByUserView.as_view(), name="orders-by-user"),

    # ── BATCH ────────────────────────────────────────────
    path("batch/orders/", views.BatchOrdersView.as_view(), name="batch-orders"),

    # ── SESSIONS (TTL) ───────────────────────────────────
    path("sessions/", views.SessionListCreateView.as_view(), name="session-create"),
    path("sessions/<str:session_id>/", views.SessionDetailView.as_view(), name="session-detail"),

    # ── AUDIT LOG ────────────────────────────────────────
    path("audit/", views.AuditLogView.as_view(), name="audit-log"),

    # ── COUNTERS ─────────────────────────────────────────
    path("counters/", views.CounterView.as_view(), name="counters"),

    # ── KAFKA EVENTS STORED IN CASSANDRA ─────────────────
    path("kafka-events/", views.KafkaEventsInCassandraView.as_view(), name="kafka-events"),

    # ── RAW CQL ──────────────────────────────────────────
    path("cql/", views.RawCQLView.as_view(), name="raw-cql"),
]
