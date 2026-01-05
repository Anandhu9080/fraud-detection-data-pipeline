import os
from pyspark.sql import functions as F

from src.core import spark_builder
from src.core.spark_builder import SparkBuilder
from src.core.config_loader import Config


def main():
    # Creating Spark_Session
    spark = SparkBuilder.get_spark()

    # To get all config from config.yaml
    cfg = Config().data



    # Build absolute path to raw CSV

    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    raw_csv_rel = cfg["paths"]["raw_csv"]
    raw_csv_path = os.path.join(project_root, raw_csv_rel)

    print(f"Reading raw data from : {raw_csv_path}")

    # Loading the initial csv into dataframe

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(raw_csv_path)
    )

    print("=== First 5 rows ===")
    df.show(5, truncate=False)

    print("=== Schema ===")
    df.printSchema()



    #  Converting to RDD and perform some operations

    rdd = df.rdd

    total_count = rdd.count()
    fraud_count = rdd.filter(lambda row: getattr(row, "is_fraud", 0) == 1).count()

    print(f"Total rows (RDD): {total_count}")
    print(f"Fraudulent rows (RDD): {fraud_count}")

    print("=== Basic stats on amount (DataFrame API) ===")
    stats_df = df.select(
        F.min("amount").alias("min_amount"),
        F.max("amount").alias("max_amount"),
        F.avg("amount").alias("avg_amount")
    )
    stats_df.show()

    # 6) Another DF filter: sample fraudulent transactions

    print("=== Sample fraudulent transactions (DataFrame API) ===")
    df.filter(F.col("is_fraud") == True).select(
        "transaction_id", "customer_id", "amount", "country", "channel"
    ).show(10, truncate=False)

    spark.stop()

if __name__ == "__main__":

    main()

