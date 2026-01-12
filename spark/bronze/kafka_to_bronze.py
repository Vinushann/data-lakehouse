"""
Bronze Layer: Kafka to Bronze Ingestion
Streaming job that reads from Kafka and writes raw data to Bronze layer
"""

import os
import sys

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

# ============================================
# Configuration
# ============================================

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "cog.cog.users")
BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze-data")

MINIO_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("S3_SECRET", "admin12345")

# ============================================
# Spark Session
# ============================================

spark = (
    SparkSession.builder
    .appName("KafkaToBronze")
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
║           BRONZE LAYER INGESTION - Kafka to MinIO            ║
╠══════════════════════════════════════════════════════════════╣
║  Kafka Bootstrap: {KAFKA_BOOTSTRAP:<40} ║
║  Kafka Topic:     {KAFKA_TOPIC:<40} ║
║  Bronze Bucket:   {BRONZE_BUCKET:<40} ║
║  MinIO Endpoint:  {MINIO_ENDPOINT:<40} ║
╚══════════════════════════════════════════════════════════════╝
""")

# ============================================
# Read from Kafka
# ============================================

print("📥 Starting Kafka stream reader...")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", "10000")  # Limit batch size
    .load()
)

# ============================================
# Transform Kafka Message
# ============================================

# Convert binary key/value to strings and add metadata
bronze_df = kafka_df.select(
    col("key").cast("string").alias("key"),
    col("value").cast("string").alias("value"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp"),
    current_timestamp().alias("ingestion_timestamp")
)

# ============================================
# Write to Bronze Layer
# ============================================

output_path = f"s3a://{BRONZE_BUCKET}/kafka_raw"
checkpoint_path = f"s3a://{BRONZE_BUCKET}/checkpoints/kafka_to_bronze"

print(f"📤 Writing to: {output_path}")
print(f"📍 Checkpoint: {checkpoint_path}")

query = (
    bronze_df.writeStream
    .format("parquet")
    .option("path", output_path)
    .option("checkpointLocation", checkpoint_path)
    .outputMode("append")
    .trigger(processingTime="10 seconds")  # Micro-batch every 10 seconds
    .start()
)

print("✅ Bronze layer ingestion started!")
print("⏳ Waiting for data... (Press Ctrl+C to stop)")

query.awaitTermination()
