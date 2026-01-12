"""
Gold Layer: Silver to Gold Aggregation
Batch job that creates aggregated business views from Silver data
"""

import os
import sys

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, countDistinct, min, max,
    current_timestamp, date_trunc, to_date
)

# ============================================
# Configuration
# ============================================

SILVER_BUCKET = os.getenv("SILVER_BUCKET", "silver-data")
GOLD_BUCKET = os.getenv("GOLD_BUCKET", "gold-data")

SILVER_USERS_PATH = f"s3a://{SILVER_BUCKET}/users"
GOLD_USER_STATS_PATH = f"s3a://{GOLD_BUCKET}/user_stats"
GOLD_CITY_STATS_PATH = f"s3a://{GOLD_BUCKET}/city_stats"
GOLD_DAILY_SIGNUPS_PATH = f"s3a://{GOLD_BUCKET}/daily_signups"

MINIO_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("S3_SECRET", "admin12345")

# ============================================
# Spark Session
# ============================================

spark = (
    SparkSession.builder
    .appName("SilverToGold_Aggregations")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    # S3A/MinIO configuration
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    # Performance optimizations
    .config("spark.sql.parquet.compression.codec", "snappy")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print(f"""
╔══════════════════════════════════════════════════════════════╗
║            GOLD LAYER AGGREGATION - Business Views           ║
╠══════════════════════════════════════════════════════════════╣
║  Silver Path:   {SILVER_USERS_PATH:<42} ║
║  Gold Bucket:   {GOLD_BUCKET:<42} ║
║  MinIO:         {MINIO_ENDPOINT:<42} ║
╚══════════════════════════════════════════════════════════════╝
""")

# ============================================
# Read Silver Layer
# ============================================

print("📥 Reading Silver layer...")

silver_df = spark.read.parquet(SILVER_USERS_PATH)
record_count = silver_df.count()
print(f"   Found {record_count:,} records in Silver layer")

# ============================================
# Aggregation 1: User Statistics Summary
# ============================================

print("\n📊 Creating User Statistics Summary...")

user_stats_df = silver_df.agg(
    count("*").alias("total_users"),
    countDistinct("city").alias("unique_cities"),
    countDistinct("state").alias("unique_states"),
    countDistinct("country_code").alias("unique_countries"),
    min("created_at").alias("first_user_date"),
    max("created_at").alias("latest_user_date"),
    count(col("stripe_customer_id")).alias("users_with_stripe"),
    count(col("shop_name")).alias("users_with_shop")
).withColumn("computed_at", current_timestamp())

user_stats_df.show(truncate=False)

user_stats_df.write \
    .mode("overwrite") \
    .parquet(GOLD_USER_STATS_PATH)

print(f"   ✅ Written to: {GOLD_USER_STATS_PATH}")

# ============================================
# Aggregation 2: Users by City
# ============================================

print("\n📊 Creating City Statistics...")

city_stats_df = (
    silver_df
    .filter(col("city").isNotNull() & (col("city") != ""))
    .groupBy("city", "state", "country_code")
    .agg(
        count("*").alias("user_count"),
        countDistinct("shop_name").alias("shop_count"),
        min("created_at").alias("first_user_date"),
        max("created_at").alias("latest_user_date")
    )
    .orderBy(col("user_count").desc())
    .withColumn("computed_at", current_timestamp())
)

city_stats_df.show(20, truncate=False)

city_stats_df.write \
    .mode("overwrite") \
    .parquet(GOLD_CITY_STATS_PATH)

print(f"   ✅ Written to: {GOLD_CITY_STATS_PATH}")

# ============================================
# Aggregation 3: Daily Signups
# ============================================

print("\n📊 Creating Daily Signups Report...")

daily_signups_df = (
    silver_df
    .filter(col("created_at").isNotNull())
    .withColumn("signup_date", to_date(col("created_at")))
    .groupBy("signup_date")
    .agg(
        count("*").alias("new_users"),
        countDistinct("city").alias("unique_cities")
    )
    .orderBy("signup_date")
    .withColumn("computed_at", current_timestamp())
)

daily_signups_df.show(30, truncate=False)

daily_signups_df.write \
    .mode("overwrite") \
    .parquet(GOLD_DAILY_SIGNUPS_PATH)

print(f"   ✅ Written to: {GOLD_DAILY_SIGNUPS_PATH}")

# ============================================
# Summary
# ============================================

print(f"""
╔══════════════════════════════════════════════════════════════╗
║                    GOLD LAYER SUMMARY                        ║
╠══════════════════════════════════════════════════════════════╣
║  User Stats:      {GOLD_USER_STATS_PATH:<38} ║
║  City Stats:      {GOLD_CITY_STATS_PATH:<38} ║
║  Daily Signups:   {GOLD_DAILY_SIGNUPS_PATH:<38} ║
╚══════════════════════════════════════════════════════════════╝
""")

# ============================================
# Cleanup
# ============================================

spark.stop()
print("🎉 Silver to Gold aggregation complete!")
