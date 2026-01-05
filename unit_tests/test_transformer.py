import sys, os
sys.path.append(os.path.dirname(os.path.dirname(__file__)))

import pytest
from pyspark.sql import SparkSession
from src.core.transformer import Transformer
import json


# ---------- SparkSession Fixture ----------
@pytest.fixture(scope="function")
def spark():
    spark = (
        SparkSession.builder
        .appName("pytest-transformer")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.python.worker.reuse", "false")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .getOrCreate()
    )
    yield spark
    spark.stop()


# ---------- TEST 1: Basic Fields ----------
def test_transformer_basic_fields(spark):

    velocity1 = json.dumps({
        "num_transactions_last_hour": 10,
        "total_amount_last_hour": 5000,
        "unique_merchants_last_hour": 3,
        "unique_countries_last_hour": 1,
        "max_single_amount_last_hour": 400
    })

    velocity2 = json.dumps({
        "num_transactions_last_hour": 5,
        "total_amount_last_hour": 2000,
        "unique_merchants_last_hour": 2,
        "unique_countries_last_hour": 1,
        "max_single_amount_last_hour": 300
    })

    data = [
        (
            "TX001", "CUST1", "4111111111111111",
            "2024-01-10T15:45:00",
            "Retail", "online", "Amazon", 100.0, "USD",
            "USA", "New York", "medium", "Gold Credit",
            True, "Chrome", "web", "abc123", "1.1.1.1",
            5, False, 15, False,
            velocity1,
            False
        ),
        (
            "TX002", "CUST2", "5111111111111111",
            "2024-01-10T07:30:00",
            "Travel", "airline", "Indigo", 8000.0, "GBP",
            "India", "Delhi", "large", "Basic Debit",
            False, "Safari", "app", "xyz789", "2.2.2.2",
            10, True, 7, False,
            velocity2,
            True
        )
    ]

    columns = [
        "transaction_id", "customer_id", "card_number", "timestamp",
        "merchant_category", "merchant_type", "merchant", "amount",
        "currency", "country", "city", "city_size", "card_type",
        "card_present", "device", "channel", "device_fingerprint",
        "ip_address", "distance_from_home", "high_risk_merchant",
        "transaction_hour", "weekend_transaction",
        "velocity_last_hour", "is_fraud"
    ]

    df = spark.createDataFrame(data, columns)
    result = Transformer.transform(df)
    rows = result.orderBy("transaction_id").collect()
    r1, r2 = rows[0], rows[1]

    assert r1["date"] == "2024-01-10"
    assert r2["date"] == "2024-01-10"

    assert r1["hour"] == 15
    assert r2["hour"] == 7

    assert r1["day_of_week"] in ("Wed", "Wednesday")

    assert r1["amount_usd"] == 100.0
    assert r2["amount_usd"] == 8000 * 1.25

    assert r1["is_high_value"] is False
    assert r2["is_high_value"] is True



# ---------- TEST 2: Velocity Fields ----------
def test_velocity_fields(spark):

    velocity_json = json.dumps({
        "num_transactions_last_hour": 5,
        "total_amount_last_hour": 1500,
        "unique_merchants_last_hour": 3,
        "unique_countries_last_hour": 1,
        "max_single_amount_last_hour": 700
    })

    data = [
        (
            "TX003", "CUST3", "4444", "2024-02-01T10:00:00",
            "Food", "online", "Swiggy", 500, "USD", "India", "Bangalore", "big",
            "Debit", False, "Chrome", "web", "abc", "3.3.3.3",
            1, False, 10, False,
            velocity_json,
            False
        )
    ]

    columns = [
        "transaction_id", "customer_id", "card_number", "timestamp",
        "merchant_category", "merchant_type", "merchant", "amount", "currency",
        "country", "city", "city_size", "card_type", "card_present", "device",
        "channel", "device_fingerprint", "ip_address", "distance_from_home",
        "high_risk_merchant", "transaction_hour", "weekend_transaction",
        "velocity_last_hour", "is_fraud"
    ]

    df = spark.createDataFrame(data, columns)
    row = Transformer.transform(df).collect()[0]

    assert row["num_transactions_last_hour"] == 5
    assert row["total_amount_last_hour"] == 1500
    assert row["unique_merchants_last_hour"] == 3
    assert row["unique_countries_last_hour"] == 1
    assert row["max_single_amount_last_hour"] == 700

