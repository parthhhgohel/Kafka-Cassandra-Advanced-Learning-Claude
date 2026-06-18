from django.urls import path
from . import views

urlpatterns = [
    path("health/", views.HealthCheckView.as_view(), name="health-check"),
    path("kafka/", views.KafkaMetricsView.as_view(), name="kafka-metrics"),
    path("cassandra/", views.CassandraMetricsView.as_view(), name="cassandra-metrics"),
    path("consumer-lag/", views.ConsumerLagView.as_view(), name="consumer-lag"),
    path("reference/", views.APIReferenceView.as_view(), name="api-reference"),
]
