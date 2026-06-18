"""
============================================================
URL CONFIGURATION - Route all API endpoints
============================================================
"""

from django.contrib import admin
from django.urls import path, include
from drf_spectacular.views import (
    SpectacularAPIView,
    SpectacularSwaggerView,
    SpectacularRedocView,
)

urlpatterns = [
    # Django Admin
    path("admin/", admin.site.urls),

    # ── KAFKA ENDPOINTS ─────────────────────────────────
    path("api/kafka/", include("apps.kafka_manager.urls")),

    # ── CASSANDRA ENDPOINTS ──────────────────────────────
    path("api/cassandra/", include("apps.cassandra_manager.urls")),

    # ── MONITORING ENDPOINTS ─────────────────────────────
    path("api/monitoring/", include("apps.monitoring.urls")),

    # ── OPENAPI SCHEMA ───────────────────────────────────
    # Raw schema (JSON/YAML): used by tools like Postman
    path("api/schema/", SpectacularAPIView.as_view(), name="schema"),

    # Swagger UI: beautiful interactive API docs
    path(
        "api/schema/swagger-ui/",
        SpectacularSwaggerView.as_view(url_name="schema"),
        name="swagger-ui",
    ),

    # ReDoc: alternative API docs (more readable)
    path(
        "api/schema/redoc/",
        SpectacularRedocView.as_view(url_name="schema"),
        name="redoc",
    ),
]
