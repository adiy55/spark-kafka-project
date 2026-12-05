from pyspark.sql import Row, SparkSession

from spark_kafka_project.dimensions.schemas import CAR_COLORS_SCHEMA, CAR_MODELS_SCHEMA
from spark_kafka_project.settings import StorageSettings


class ModelCreation:
    def __init__(self, spark_session: SparkSession, storage_settings: StorageSettings):
        self._spark = spark_session
        self._storage_settings = storage_settings

    def run(self) -> None:
        self.create_car_models_dimension()
        self.create_car_colors_dimension()

    def create_car_models_dimension(self) -> None:
        car_models_df = self._spark.createDataFrame(
            [
                Row(model_id=1, car_brand="Mazda", car_model="3"),
                Row(model_id=2, car_brand="Mazda", car_model="6"),
                Row(model_id=3, car_brand="Toyota", car_model="Corolla"),
                Row(model_id=4, car_brand="Hyundai", car_model="i20"),
                Row(model_id=5, car_brand="Kia", car_model="Sportage"),
                Row(model_id=6, car_brand="Kia", car_model="Rio"),
                Row(model_id=7, car_brand="Kia", car_model="Picanto"),
            ],
            schema=CAR_MODELS_SCHEMA,
        )

        car_models_df.write.format("parquet").mode("overwrite").save(
            self._storage_settings.car_models_s3_path
        )

    def create_car_colors_dimension(self) -> None:
        car_colors_df = self._spark.createDataFrame(
            [
                Row(color_id=1, color_name="Black"),
                Row(color_id=2, color_name="Red"),
                Row(color_id=3, color_name="Gray"),
                Row(color_id=4, color_name="White"),
                Row(color_id=5, color_name="Green"),
                Row(color_id=6, color_name="Blue"),
                Row(color_id=7, color_name="Pink"),
            ],
            schema=CAR_COLORS_SCHEMA,
        )

        car_colors_df.write.format("parquet").mode("overwrite").save(
            self._storage_settings.car_colors_s3_path
        )
