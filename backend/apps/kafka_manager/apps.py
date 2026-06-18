from django.apps import AppConfig


class KafkaManagerConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "apps.kafka_manager"
    verbose_name = "Kafka Manager"
