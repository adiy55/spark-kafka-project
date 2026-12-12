from spark_kafka_project.core.settings import AppSettings


class Settings(AppSettings):
    """Only the storage settings required to create dimensions."""

    dimensions_s3_path: str

    @property
    def car_models_s3_path(self) -> str:
        return f"{self.dimensions_s3_path}/car_models"

    @property
    def car_colors_s3_path(self) -> str:
        return f"{self.dimensions_s3_path}/car_colors"

    @property
    def cars_s3_path(self) -> str:
        return f"{self.dimensions_s3_path}/cars"
