"""
Silver Layer: Bronze to Silver Transformation
Batch job that reads Bronze data, parses CDC events, and writes to Silver layer
"""

import os
import sys

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, ShortType, TimestampType
)
from pyspark.sql.functions import (
    from_json, col, current_timestamp,
    trim, lower, when, to_timestamp
)

# ============================================
# Configuration
# ============================================

BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze-data")
SILVER_BUCKET = os.getenv("SILVER_BUCKET", "silver-data")

BRONZE_PATH = f"s3a://{BRONZE_BUCKET}/kafka_raw"
SILVER_USERS_PATH = f"s3a://{SILVER_BUCKET}/users"

MINIO_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("S3_SECRET", "admin12345")

# ============================================
# Spark Session
# ============================================

spark = (
    SparkSession.builder
    .appName("BronzeToSilver_Users")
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
║         SILVER LAYER TRANSFORMATION - Users Table            ║
╠══════════════════════════════════════════════════════════════╣
║  Bronze Path:   {BRONZE_PATH:<42} ║
║  Silver Path:   {SILVER_USERS_PATH:<42} ║
║  MinIO:         {MINIO_ENDPOINT:<42} ║
╚══════════════════════════════════════════════════════════════╝
""")

# ============================================
# Schema Definitions
# ============================================

# Schema for the 'after' field in Debezium CDC event
after_schema = StructType([
    StructField("id", LongType(), False),
    StructField("first_name", StringType(), False),
    StructField("last_name", StringType(), False),
    StructField("username", StringType(), True),
    StructField("email", StringType(), True),
    StructField("password", StringType(), True),
    StructField("remember_token", StringType(), True),
    StructField("avatar", StringType(), True),
    StructField("avatar_sync", ShortType(), True),
    StructField("mobile_no", StringType(), True),
    StructField("country_code", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("iso_code", StringType(), True),
    StructField("zipcode", StringType(), True),
    StructField("city", StringType(), True),
    StructField("address", StringType(), True),
    StructField("default_city_id", LongType(), True),
    StructField("shop_name", StringType(), True),
    StructField("description", StringType(), True),
    StructField("state", StringType(), True),
    StructField("promo_via_sms_push_notification", ShortType(), True),
    StructField("promo_via_emails", ShortType(), True),
    StructField("cookie_consent", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
    StructField("email_updates", StringType(), True),
    StructField("enable_cc", ShortType(), True),
    StructField("commision", StringType(), True),
    StructField("commision_type", StringType(), True),
    StructField("is_agreed", StringType(), True),
    StructField("agreed_at", LongType(), True),
    StructField("stripe_customer_id", StringType(), True),
    StructField("referral_vendor", StringType(), True),
    StructField("otp", StringType(), True),
    StructField("otp_stored_time", LongType(), True),
    StructField("temp_password", StringType(), True),
    StructField("isLicenseUpdate", ShortType(), True),
])

# Full Debezium envelope schema
envelope_schema = StructType([
    StructField("payload", StructType([
        StructField("before", after_schema, True),
        StructField("after", after_schema, True),
        StructField("op", StringType(), True),  # c=create, u=update, d=delete
    ]), True)
])

# ============================================
# Read Bronze Layer
# ============================================

print("📥 Reading Bronze layer...")

bronze_df = spark.read.parquet(BRONZE_PATH)
record_count = bronze_df.count()
print(f"   Found {record_count:,} records in Bronze layer")

# ============================================
# Parse and Transform
# ============================================

print("🔄 Parsing CDC events...")

# Parse JSON value column
parsed_df = bronze_df.select(
    from_json(col("value"), envelope_schema).alias("event"),
    col("timestamp").alias("kafka_timestamp")
)

# Extract 'after' payload (for inserts and updates)
# Filter out deletes (where after is null)
silver_df = (
    parsed_df
    .filter(col("event.payload.after").isNotNull())
    .select(
        col("event.payload.after.*"),
        col("event.payload.op").alias("cdc_operation"),
        col("kafka_timestamp"),
        current_timestamp().alias("processed_at")
    )
)

# ============================================
# Data Cleaning
# ============================================

print("🧹 Applying data cleaning...")

silver_df = silver_df.select(
    # Primary key
    col("id"),
    
    # Personal info (cleaned)
    trim(col("first_name")).alias("first_name"),
    trim(col("last_name")).alias("last_name"),
    trim(col("username")).alias("username"),
    lower(trim(col("email"))).alias("email"),
    
    # Contact info
    col("mobile_no"),
    col("country_code"),
    col("phone"),
    col("iso_code"),
    
    # Address info (cleaned)
    trim(col("zipcode")).alias("zipcode"),
    trim(col("city")).alias("city"),
    trim(col("address")).alias("address"),
    trim(col("state")).alias("state"),
    col("default_city_id"),
    
    # Business info
    trim(col("shop_name")).alias("shop_name"),
    col("description"),
    col("stripe_customer_id"),
    
    # Preferences
    col("promo_via_sms_push_notification"),
    col("promo_via_emails"),
    col("cookie_consent"),
    col("email_updates"),
    
    # Timestamps
    col("created_at"),
    col("updated_at"),
    
    # Metadata
    col("cdc_operation"),
    col("kafka_timestamp"),
    col("processed_at")
)

# Remove sensitive fields for Silver layer
silver_df = silver_df.drop(
    "password", "remember_token", "temp_password", "otp"
)

# ============================================
# Write to Silver Layer
# ============================================

output_count = silver_df.count()
print(f"📤 Writing {output_count:,} records to Silver layer...")

silver_df.write \
    .mode("overwrite") \
    .partitionBy("city") \
    .parquet(SILVER_USERS_PATH)

print(f"✅ Silver layer written to: {SILVER_USERS_PATH}")

# ============================================
# Show Sample Output
# ============================================

print("\n📊 Sample Silver Records:")
silver_df.select(
    "id", "first_name", "last_name", "email", "city", "cdc_operation"
).show(10, truncate=False)

print("\n📋 Silver Layer Schema:")
silver_df.printSchema()

# ============================================
# Cleanup
# ============================================

spark.stop()
print("\n🎉 Bronze to Silver transformation complete!")
