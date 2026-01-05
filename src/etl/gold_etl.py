import os
import logging
from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F

class GoldETL:
    """
        Gold Layer ETL:-
        - Reads Silver cleaned data
        - Computes business-level aggregations
        - Writes results into 3 Gold tables in folders :
            * customer_agg
            * merchant_fraud
            * city_amount_stats
    """

    def __init__(self, spark: SparkSession,config:dict):
        self.spark = spark
        self.config = config

        # Paths from config.yaml
        self.silver_path = config["paths"]["silver_output"]
        self.gold_customer = config["paths"]["gold_customer_output"]
        self.gold_merchant = config["paths"]["gold_merchant_output"]
        self.gold_city = config["paths"]["gold_city_output"]


    def run(self):

        print(" Starting Gold ETL ")

        df = self.spark.read.parquet(self.silver_path)

        # 1  Total transactions per customer

        customer_agg = (
            df.groupBy("customer_id")
            .agg(
                F.count("*").alias("total_transactions"),
                F.sum("amount_usd").alias("total_spent_usd")
            )
        )

        customer_agg.write.mode("overwrite").parquet(self.gold_customer)

        # 2  Fraud count per merchant category

        merchant_fraud = (
            df.groupBy("merchant_category")
            .agg(F.sum(F.col("is_fraud").cast("int")).alias("fraud_count"))
        )
        merchant_fraud.write.mode("overwrite").parquet(self.gold_merchant)



        #  3 Avg transaction amount per city and country

        city_stats = (
            df.groupBy("country", "city")
            .agg(F.avg("amount_usd").alias("avg_amount_usd"))
        )
        city_stats.write.mode("overwrite").parquet(self.gold_city)

        print(" Gold ETL completed successfully.")

