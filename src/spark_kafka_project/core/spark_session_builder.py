from pyspark.sql import SparkSession


def build_spark_session(app_name: str = "my-spark-app") -> SparkSession:
    """
    Build and return a SparkSession with the specified app name.

    Default settings come from spark-defaults.conf.

    Args:
        app_name (str): The name of the Spark application.
    """
    spark = SparkSession.Builder().appName(app_name).getOrCreate()
    return spark
