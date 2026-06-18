from django.apps import AppConfig


class CassandraManagerConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "apps.cassandra_manager"
    verbose_name = "Cassandra Manager"
