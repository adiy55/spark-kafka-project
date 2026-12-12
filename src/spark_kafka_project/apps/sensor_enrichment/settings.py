from typing import Self

from pydantic import model_validator

from spark_kafka_project.core.settings import AppSettings


class Settings(AppSettings):
    """Settings required to read, enrich, and publish sensor events."""

    dimensions_s3_path: str
    checkpoints_s3_path: str
    kafka_bootstrap_servers: str
    kafka_sensors_sample_topic: str
    kafka_sensors_sample_enriched_topic: str

    @model_validator(mode="after")
    def validate_topics(self) -> Self:
        if self.kafka_sensors_sample_topic == self.kafka_sensors_sample_enriched_topic:
            raise ValueError("Kafka input and output topics must be different")
        return self

    @property
    def car_models_path(self) -> str:
        return f"{self.dimensions_s3_path}/car_models"

    @property
    def car_colors_path(self) -> str:
        return f"{self.dimensions_s3_path}/car_colors"

    @property
    def cars_path(self) -> str:
        return f"{self.dimensions_s3_path}/cars"

    @property
    def data_enrichment_checkpoint_path(self) -> str:
        return f"{self.checkpoints_s3_path}/sensors-enrichment"
