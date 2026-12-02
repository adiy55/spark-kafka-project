from pyspark.sql import SparkSession


def build_spark_session(app_name: str) -> SparkSession:
    """
    Build and return a SparkSession with the specified app name.

    Args:
        app_name (str): The name of the Spark application.
    """
    spark = (
        SparkSession.Builder()
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .appName(app_name)
        .getOrCreate()
    )
    return spark
