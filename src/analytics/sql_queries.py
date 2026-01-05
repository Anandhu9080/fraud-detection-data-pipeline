from pyspark.sql import SparkSession


def get_spark():
    # For analytics, Delta is NOT required.
    spark = (
        SparkSession.builder
        .appName("FraudAnalytics")
        .master("local[*]")
        .getOrCreate()
    )
    return spark


def run_queries():
    spark = get_spark()

    # Load Silver or Gold
    df = spark.read.load("stream_output/silver") # or gold_output

    df.createOrReplaceTempView("transactions")

    print("========== 1. Total Transactions per Merchant Category ==========")
    q1 = spark.sql("""
        SELECT
            merchant_category,
            COUNT(*) AS total_transactions
        FROM transactions
        GROUP BY merchant_category
        ORDER BY total_transactions DESC
    """)
    q1.show(20, truncate=False)

    print("========= 2. Average Transaction Amount per City ==========")
    q2 = spark.sql("""
        SELECT
            city,
            ROUND(AVG(amount_usd), 2) AS avg_amount_usd
        FROM transactions
        GROUP BY city
        ORDER BY avg_amount_usd DESC
    """)
    q2.show(20, truncate=False)

    print("========== 3. Number of Fraudulent Transactions per Country ==========")
    q3 = spark.sql("""
        SELECT
            country,
            COUNT(*) AS fraud_count
        FROM transactions
        WHERE is_fraud = TRUE
        GROUP BY country
        ORDER BY fraud_count DESC
    """)
    q3.show(20, truncate=False)

    print("========== 4. Top 5 Customers per Day (Window Function) ==========")
    q4 = spark.sql("""
        SELECT *
        FROM (
            SELECT
                customer_id,
                date,
                SUM(amount_usd) AS total_amount_usd,
                ROW_NUMBER() OVER (
                    PARTITION BY date ORDER BY SUM(amount_usd) DESC
                ) AS rank
            FROM transactions
            GROUP BY customer_id, date
        )
        WHERE rank <= 5
        ORDER BY date, rank
    """)
    q4.show(50, truncate=False)

    spark.stop()


if __name__ == "__main__":
    run_queries()
