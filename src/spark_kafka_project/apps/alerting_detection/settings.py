from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Settings required to read, enrich, and publish detected alerts."""

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    checkpoints_s3_path: str = Field(min_length=1)

    kafka_bootstrap_servers: str = Field(min_length=1)
    kafka_sensors_sample_enriched_topic: str = Field(min_length=1)
    kafka_alert_data_topic: str = Field(min_length=1)

    @property
    def alert_data_checkpoint_path(self) -> str:
        return f"{self.checkpoints_s3_path}/alert-data"
