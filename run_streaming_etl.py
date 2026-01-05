import logging
import os

from src.core.config_loader import Config
from src.core.spark_builder import SparkBuilder
from src.etl.streaming_etl import StreamingETL


def setup_logging(config: dict):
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
    logging.getLogger().info("Logging initialized for streaming.")


def main():
    cfg = Config("config/config.yaml").data
    setup_logging(cfg)
    logger = logging.getLogger("run_streaming_etl")

    logger.info("Starting Streaming ETL job")

    spark = SparkBuilder.get_spark()
    logger.info("Spark session created for streaming")

    try:
        etl = StreamingETL(spark, cfg)
        etl.start()
    finally:
        logger.info("Stopping Spark session (streaming)")
        spark.stop()


if __name__ == "__main__":
    main()
