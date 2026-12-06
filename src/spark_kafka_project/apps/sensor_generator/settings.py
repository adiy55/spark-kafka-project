from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Dimension storage and the Kafka topic used to generate sensor events."""

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    dimensions_s3_path: str = Field(min_length=1)
    kafka_bootstrap_servers: str = Field(min_length=1)
    kafka_sensors_sample_topic: str = Field(min_length=1)

    @property
    def cars_s3_path(self) -> str:
        return f"{self.dimensions_s3_path}/cars"
