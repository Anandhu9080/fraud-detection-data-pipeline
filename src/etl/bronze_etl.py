import os
from pyspark.sql import SparkSession
from src.core.metadata_manager import MetadataManager


class BronzeETL:


    def __init__(self,spark:SparkSession,config:dict):
        self.spark = spark
        self.config = config

        # Read paths from config.yaml
        self.daily_path  =  config["paths"]["daily_input"]
        self.bronze_path =  config["paths"]["bronze_output"]
        self.metadata_path = config["paths"]["metadata_file"]

        # Initialize metadata manager
        self.metadata = MetadataManager(self.metadata_path)


    def run(self):
        print("...Starting Bronze ETL...")

        # 1. List all CSV files in daily input folder

        all_files = [
            os.path.join(self.daily_path,f)
            for f in os.listdir(self.daily_path)
            if f.endswith(".csv")

                    ]

        if not all_files:
            print(" No .CSV files found in daily folder")
            return

        # 2. Filter out files already processed

        new_files = self.metadata.filter_new_files(all_files)

        if not new_files:
            print(" No new files to process.")
            return

        print(f" New files detected: {new_files}")

        # 3. Read new files into Spark DataFrame

        df_new = (
            self.spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(new_files)
                 )

        # 4. Read existing Bronze data if present

        if os.path.exists(self.bronze_path):
            df_existing = self.spark.read.parquet(self.bronze_path)
            df_combined = df_existing.unionByName(df_new)
        else:
            df_combined = df_new

        # 5. Deduplicate on transaction_id

        df_bronze = df_combined.dropDuplicates(["transaction_id"])

        # 6. Write back to Bronze Parquet

        df_bronze.write.mode("overwrite").parquet(self.bronze_path)

        self.metadata.update_processed_files(
            [os.path.basename(f) for f in new_files]
        )

        print("Bronze ETL completed successfully.")
