"""
Spark Session Configuration
Centralized Spark configuration for Data Lakehouse
"""

import os
from pyspark.sql import SparkSession


def get_minio_config() -> dict:
    """
    Get MinIO/S3 configuration from environment variables
    
    Returns:
        dict: Configuration dictionary for S3/MinIO access
    """
    return {
        "endpoint": os.getenv("S3_ENDPOINT", "http://minio:9000"),
        "access_key": os.getenv("S3_ACCESS_KEY", "admin"),
        "secret_key": os.getenv("S3_SECRET", "admin12345"),
        "bronze_bucket": os.getenv("BRONZE_BUCKET", "bronze-data"),
        "silver_bucket": os.getenv("SILVER_BUCKET", "silver-data"),
        "gold_bucket": os.getenv("GOLD_BUCKET", "gold-data"),
    }


def create_spark_session(
    app_name: str,
    driver_memory: str = "1g",
    shuffle_partitions: int = 2
) -> SparkSession:
    """
    Create a configured Spark session with MinIO/S3A support
    
    Args:
        app_name: Name of the Spark application
        driver_memory: Driver memory allocation (default: 1g)
        shuffle_partitions: Number of shuffle partitions (default: 2)
    
    Returns:
        SparkSession: Configured Spark session
    """
    config = get_minio_config()
    
    spark = (
        SparkSession.builder
        .appName(app_name)
        # Memory configuration
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        # S3A/MinIO configuration
        .config("spark.hadoop.fs.s3a.endpoint", config["endpoint"])
        .config("spark.hadoop.fs.s3a.access.key", config["access_key"])
        .config("spark.hadoop.fs.s3a.secret.key", config["secret_key"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # Performance optimizations
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


def get_bronze_path(table_name: str = "kafka_raw") -> str:
    """Get the Bronze layer path for a table"""
    config = get_minio_config()
    return f"s3a://{config['bronze_bucket']}/{table_name}"


def get_silver_path(table_name: str) -> str:
    """Get the Silver layer path for a table"""
    config = get_minio_config()
    return f"s3a://{config['silver_bucket']}/{table_name}"


def get_gold_path(table_name: str) -> str:
    """Get the Gold layer path for a table"""
    config = get_minio_config()
    return f"s3a://{config['gold_bucket']}/{table_name}"


def get_checkpoint_path(layer: str, job_name: str) -> str:
    """
    Get the checkpoint path for a streaming job
    
    Args:
        layer: Data layer (bronze, silver, gold)
        job_name: Name of the streaming job
    
    Returns:
        str: S3A checkpoint path
    """
    config = get_minio_config()
    bucket_map = {
        "bronze": config["bronze_bucket"],
        "silver": config["silver_bucket"],
        "gold": config["gold_bucket"]
    }
    bucket = bucket_map.get(layer, config["bronze_bucket"])
    return f"s3a://{bucket}/checkpoints/{job_name}"
