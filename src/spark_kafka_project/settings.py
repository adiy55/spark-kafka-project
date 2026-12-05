from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class StorageSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    dimensions_s3_path: str = Field(min_length=1)
    checkpoints_s3_path: str = Field(min_length=1)

    @property
    def car_models_s3_path(self) -> str:
        return f"{self.dimensions_s3_path}/car_models"

    @property
    def car_colors_s3_path(self) -> str:
        return f"{self.dimensions_s3_path}/car_colors"

    @property
    def cars_s3_path(self) -> str:
        return f"{self.dimensions_s3_path}/cars"

    @property
    def data_enrichment_checkpoint_s3_path(self) -> str:
        return f"{self.checkpoints_s3_path}/sensors-enrichment"


class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    kafka_bootstrap_servers: str = Field(min_length=1)
    kafka_sensors_sample_topic: str = Field(min_length=1)
    kafka_sensors_sample_enriched_topic: str = Field(min_length=1)
