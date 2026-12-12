from typing import Self

from pydantic import model_validator

from spark_kafka_project.core.settings import AppSettings


class Settings(AppSettings):
    """Settings required to read, enrich, and publish detected alerts."""

    checkpoints_s3_path: str

    kafka_bootstrap_servers: str
    kafka_sensors_sample_enriched_topic: str
    kafka_alert_data_topic: str

    @model_validator(mode="after")
    def validate_topics(self) -> Self:
        if self.kafka_sensors_sample_enriched_topic == self.kafka_alert_data_topic:
            raise ValueError("Kafka input and output topics must be different")
        return self

    @property
    def alert_data_checkpoint_path(self) -> str:
        return f"{self.checkpoints_s3_path}/alert-data"
