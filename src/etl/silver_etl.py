import os
import logging
from pyspark.sql import SparkSession, DataFrame
from src.core.transformer import Transformer


class SilverETL:
    """
      Silver Layer ETL :-
       Reads Bronze data
       Applies unified transformations
       Writes cleaned, enriched Parquet to Silver
      """
    def __init__(self,spark:SparkSession,config:dict):
        self.spark = spark
        self.config = config
        self.bronze_path = config["paths"]["bronze_output"]
        self.silver_path = config["paths"]["silver_output"]

        # logger
        self.logger = logging.getLogger("SilverETL")


    def run(self)->DataFrame:
        self.logger.info("Starting Silver ETL")

        # 1) Check if Bronze exists

        if not os.path.exists(self.bronze_path):
            self.logger.error(f" Bronze path does not exist: {self.bronze_path}")
            raise FileNotFoundError("Bronze data not found.")

        self.logger.info(f" Reading Bronze data from: {self.bronze_path}")

        # 2) Read Bronze Parquet

        df_bronze = self.spark.read.parquet(self.bronze_path)
        self.logger.info(f" Bronze count: {df_bronze.count()} rows")

        # 3) Apply unified transformations (batch + streaming)

        self.logger.info(" Applying transformations using Transformer ")
        df_silver = Transformer.transform(df_bronze)
        self.logger.info(f" Silver count after transform: {df_silver.count()} rows")

        # 4) Write Silver Parquet

        self.logger.info(f" Writing Silver data to: {self.silver_path}")

        df_silver.write.mode("overwrite").parquet(self.silver_path)

        self.logger.info(" Silver ETL Completed Successfully")

        return df_silver




