from spark_kafka_project.core.settings import AppSettings


class Settings(AppSettings):
    """Dimension storage and the Kafka topic used to generate sensor events."""

    dimensions_s3_path: str
    kafka_bootstrap_servers: str
    kafka_sensors_sample_topic: str

    @property
    def cars_path(self) -> str:
        return f"{self.dimensions_s3_path}/cars"
