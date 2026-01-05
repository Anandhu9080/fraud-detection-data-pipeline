import os

# Ensure Spark uses correct Python interpreter
os.environ["PYSPARK_PYTHON"] = "python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from src.core.config_loader import Config


class SparkBuilder:
    """
    Builds a SparkSession using config.yaml.
    Includes full Delta Lake support streaming gold layer .
    Clean  Windows-safe version with controlled temp dir.
    """

    @staticmethod
    def get_spark():
        cfg = Config().data
        spark_cfg = cfg.get("spark", {})

        # Base Spark builder
        builder = (
            SparkSession.builder
            .appName(spark_cfg.get("app_name", "FraudETL"))
            .master(spark_cfg.get("master", "local[*]"))

            # Shuffle partitions (important for joins, aggregations)
            .config("spark.sql.shuffle.partitions", str(spark_cfg.get("shuffle_partitions", 8)))

            # Use controlled temp directory (recommended in Windows)
            .config("spark.local.dir", "spark_temp")

            # Memory settings
            .config("spark.driver.memory", spark_cfg.get("driver_memory", "4g"))

            # Delta Lake configs
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")


        )

        # Optional executor configs can be used in distributed cluster
        executor_memory = spark_cfg.get("executor_memory")
        executor_instances = spark_cfg.get("executor_instances")

        if executor_memory:
            builder = builder.config("spark.executor.memory", executor_memory)

        if executor_instances:
            builder = builder.config("spark.executor.instances", str(executor_instances))

        # Build Spark session with Delta support
        spark = configure_spark_with_delta_pip(builder).getOrCreate()

        return spark
