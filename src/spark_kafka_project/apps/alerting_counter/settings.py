from spark_kafka_project.core.settings import AppSettings


class Settings(AppSettings):
    """Settings required to read, enrich, and publish detected alerts."""

    checkpoints_s3_path: str

    kafka_bootstrap_servers: str
    kafka_alert_data_topic: str

    @property
    def alert_counter_checkpoint_path(self) -> str:
        return f"{self.checkpoints_s3_path}/alert-counter"
