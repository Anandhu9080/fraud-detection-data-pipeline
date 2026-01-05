import os
import logging

from src.core.config_loader import Config
from src.core.spark_builder import SparkBuilder
from src.etl.bronze_etl import BronzeETL
from src.etl.silver_etl import SilverETL
from src.etl.gold_etl import GoldETL


def setup_logging(config: dict):
        """
        Configure logging to console + log file.
        """

        log_file = config["paths"]["log_file"]
        log_dir = os.path.dirname(log_file)

        if log_dir and not os.path.exists(log_dir):
            os.makedirs(log_dir, exist_ok=True)

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
            handlers=[
                logging.FileHandler(log_file, mode="a"),
                logging.StreamHandler()
            ]
        )

        logging.getLogger().info("Logging initialized.")



def main():
    # 1 Load config.yaml
    cfg = Config("config/config.yaml").data

    # 2 Setup logging
    setup_logging(cfg)
    logger = logging.getLogger("run_batch_etl")
    logger.info("Starting batch ETL pipeline (Bronze -> Silver -> Gold)")

    # 3 Spark session
    spark = SparkBuilder.get_spark()
    logger.info("Spark session created")

    try:
        # 4 Bronze ETL
        bronze = BronzeETL(spark, cfg)
        bronze.run()

        # 5 Silver ETL
        silver = SilverETL(spark, cfg)
        df_silver = silver.run()

        # 6 Gold ETL
        gold = GoldETL(spark, cfg)
        gold.run()

        logger.info(" Batch ETL pipeline completed successfully!")

    finally:
        logger.info("Stopping Spark session")
        spark.stop()


if __name__ == "__main__":
    main()