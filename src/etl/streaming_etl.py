import os
import logging

from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType,
    BooleanType, TimestampType
)

from src.core.transformer import Transformer


# -----------------------------------------------------------
# STREAM SCHEMA
# -----------------------------------------------------------
STREAM_SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("card_number", StringType()),
    StructField("timestamp", TimestampType()),
    StructField("merchant_category", StringType()),
    StructField("merchant_type", StringType()),
    StructField("merchant", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("country", StringType()),
    StructField("city", StringType()),
    StructField("city_size", StringType()),
    StructField("card_type", StringType()),
    StructField("card_present", BooleanType()),
    StructField("device", StringType()),
    StructField("channel", StringType()),
    StructField("device_fingerprint", StringType()),
    StructField("ip_address", StringType()),
    StructField("distance_from_home", IntegerType()),
    StructField("high_risk_merchant", BooleanType()),
    StructField("transaction_hour", IntegerType()),
    StructField("weekend_transaction", BooleanType()),
    StructField("velocity_last_hour", StringType()),
    StructField("is_fraud", BooleanType())
])


class StreamingETL:

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.config = config

        paths = config["paths"]

        self.stream_input = paths["stream_input"]
        self.stream_output_silver = paths["stream_output_silver"]
        self.stream_output_gold = paths["stream_output_gold"]
        self.stream_checkpoint = paths["stream_checkpoint"]

        self.logger = logging.getLogger("StreamingETL")


    # -----------------------------------------------------------
    def _read_stream(self) -> DataFrame:
        """Reads streaming CSV files."""
        self.logger.info(f"Reading streaming input from: {self.stream_input}")

        os.makedirs(self.stream_input, exist_ok=True)

        df_stream = (
            self.spark.readStream
                .schema(STREAM_SCHEMA)
                .option("header", True)
                .option("maxFilesPerTrigger", 1)
                .csv(self.stream_input)
        )

        return df_stream


    # -----------------------------------------------------------
    def _write_silver(self, df_silver: DataFrame):
        """Writes streaming Silver layer (append mode allowed)."""

        checkpoint = os.path.join(self.stream_checkpoint, "silver")

        self.logger.info(
            f"Writing Silver streaming output == {self.stream_output_silver}, checkpoint == {checkpoint}"
        )

        query = (
            df_silver.writeStream
                .format("delta")
                .option("path", self.stream_output_silver)
                .option("checkpointLocation", checkpoint)
                .outputMode("append")
                .trigger(processingTime="10 seconds")
                .start()
        )

        return query


    # -----------------------------------------------------------
    def _write_gold(self, df_silver: DataFrame):
        """Writes Gold streaming aggregations (complete mode required)."""

        base = self.stream_output_gold
        os.makedirs(base, exist_ok=True)

        # ------------------ CUSTOMER AGG ----------------------
        df_customer = df_silver.groupBy("customer_id").agg(
            F.count("*").alias("total_transactions"),
            F.sum("amount_usd").alias("total_amount_usd")
        )

        q_customer = (
            df_customer.writeStream
                .format("delta")
                .option("path", os.path.join(base, "customer_agg"))
                .option("checkpointLocation", os.path.join(self.stream_checkpoint, "gold_customer"))
                .outputMode("complete")      # REQUIRED FOR DELTA AGG
                .trigger(processingTime="10 seconds")
                .start()
        )

        # ------------------ MERCHANT AGG ----------------------
        df_merchant = df_silver.groupBy("merchant_category").agg(
            F.sum(F.col("is_fraud").cast("int")).alias("fraud_count"),
            F.count("*").alias("transaction_count")
        )

        q_merchant = (
            df_merchant.writeStream
                .format("delta")
                .option("path", os.path.join(base, "merchant_fraud"))
                .option("checkpointLocation", os.path.join(self.stream_checkpoint, "gold_merchant"))
                .outputMode("complete")
                .trigger(processingTime="10 seconds")
                .start()
        )

        # ------------------ CITY AGG --------------------------
        df_city = df_silver.groupBy("country", "city").agg(
            F.avg("amount_usd").alias("avg_amount_usd"),
            F.count("*").alias("transaction_count")
        )

        q_city = (
            df_city.writeStream
                .format("delta")
                .option("path", os.path.join(base, "city_amount_stats"))
                .option("checkpointLocation", os.path.join(self.stream_checkpoint, "gold_city"))
                .outputMode("complete")
                .trigger(processingTime="10 seconds")
                .start()
        )

        return [q_customer, q_merchant, q_city]


    # -----------------------------------------------------------
    def start(self):
        """Main streaming pipeline runner."""
        self.logger.info("Starting Streaming ETL pipeline...")

        # 1) Read stream
        df_stream = self._read_stream()

        # 2) Deduplicate
        df_stream = df_stream.dropDuplicates(["transaction_id"])

        # 3) Apply transformations
        self.logger.info("Applying Transformer to streaming data...")
        df_silver = Transformer.transform(df_stream) # ----- APPLYING unified cleaning logic transformer.py

        # REQUIRED for aggregations
        df_silver = df_silver.withWatermark("timestamp", "1 hour")

        # 4) Write Silver
        q_silver = self._write_silver(df_silver)

        # 5) Write Gold
        gold_queries = self._write_gold(df_silver)

        # 6) Await all
        for q in [q_silver] + gold_queries:  # [q_silver, q_customer, q_merchant, q_city]
            q.awaitTermination()

