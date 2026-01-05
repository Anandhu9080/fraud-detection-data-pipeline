from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class Transformer:

    @staticmethod
    def transform(df: DataFrame) -> DataFrame:


        # 1. NORMALIZE VELOCITY COLUMN NAME
        # --------------------------------------------------------------------
        if "velocity_last_hour" in df.columns:
            df = df.withColumnRenamed("velocity_last_hour", "velocity")
        elif "velocity" not in df.columns:
            df = df.withColumn("velocity", F.lit(None))


        # 2. TIMESTAMP FORMAT (supports microseconds + T notation)
        # --------------------------------------------------------------------
        df = df.withColumn(
            "timestamp_clean",
            F.regexp_replace(F.col("timestamp").cast("string"), "T", " ")
        )

        df = df.withColumn(
            "timestamp_clean",
            F.regexp_replace("timestamp_clean", r"(\.\d+)", "")
        )

        df = df.withColumn(
            "timestamp",
            F.to_timestamp("timestamp_clean", "yyyy-MM-dd HH:mm:ss")
        ).drop("timestamp_clean")

        df = (
            df.withColumn("date", F.to_date("timestamp"))
              .withColumn("hour", F.hour("timestamp"))
              .withColumn("day_of_week", F.date_format("timestamp", "E"))
        )


        # 3. HIGH VALUE FLAG
        # --------------------------------------------------------------------
        df = df.withColumn("is_high_value", F.col("amount") > 1000)


        # 4. USD CONVERSION
        # --------------------------------------------------------------------
        conversion = {
            "USD": 1.0,
            "EUR": 1.1,
            "GBP": 1.25,
            "JPY": 0.007,
            "AUD": 0.68,
            "BRL": 0.20,
            "NGN": 0.0011,
            "INR": 0.012
        }

        mapping_expr = F.create_map(*[F.lit(x) for kv in conversion.items() for x in kv])

        df = df.withColumn(
            "amount_usd",
            F.col("amount") * mapping_expr.getItem(F.col("currency"))
        )


        # 5. RISK CLASSIFICATION
        # --------------------------------------------------------------------
        df = df.withColumn(
            "risk_level",
            F.when(F.col("high_risk_merchant") == True, "High")
             .when(F.col("amount_usd") > 1000, "High")
             .when(F.col("amount_usd") > 500, "Medium")
             .otherwise("Low")
        )


        # 6. VELOCITY HANDLING
        # --------------------------------------------------------------------

        # Step 1 – Convert Python dict → JSON (replace single quotes)
        df = df.withColumn(
            "velocity_json",
            F.when(F.col("velocity").isNull(), None)
             .otherwise(F.regexp_replace(F.col("velocity").cast("string"), "'", '"'))
        )

        # Step 2 – Detect pure numeric velocity
        df = df.withColumn(
            "velocity_numeric",
            F.when(F.col("velocity").cast("string").rlike(r"^[0-9]+(\.[0-9]+)?$"),
                   F.col("velocity").cast("int"))
        )

        # Step 3 – Parse JSON velocity
        velocity_schema = """
            num_transactions_last_hour INT,
            total_amount_last_hour DOUBLE,
            unique_merchants_last_hour INT,
            unique_countries_last_hour INT,
            max_single_amount_last_hour DOUBLE
        """

        df = df.withColumn(
            "velocity_struct_json",
            F.from_json("velocity_json", velocity_schema)
        )

        # Step 4 – Build final velocity struct
        df = df.withColumn(
            "velocity_struct",
            F.when(F.col("velocity_numeric").isNotNull(),
                   F.struct(
                       F.col("velocity_numeric").alias("num_transactions_last_hour"),
                       F.lit(None).cast("double").alias("total_amount_last_hour"),
                       F.lit(None).cast("int").alias("unique_merchants_last_hour"),
                       F.lit(None).cast("int").alias("unique_countries_last_hour"),
                       F.lit(None).cast("double").alias("max_single_amount_last_hour")
                   )
            ).otherwise(F.col("velocity_struct_json"))
        )

        # Step 5 – Extract values
        df = (
            df.withColumn("num_transactions_last_hour", F.col("velocity_struct.num_transactions_last_hour"))
              .withColumn("total_amount_last_hour", F.col("velocity_struct.total_amount_last_hour"))
              .withColumn("unique_merchants_last_hour", F.col("velocity_struct.unique_merchants_last_hour"))
              .withColumn("unique_countries_last_hour", F.col("velocity_struct.unique_countries_last_hour"))
              .withColumn("max_single_amount_last_hour", F.col("velocity_struct.max_single_amount_last_hour"))
              .drop("velocity_struct", "velocity_json", "velocity_numeric", "velocity_struct_json")
        )

        return df
