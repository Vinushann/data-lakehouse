#!/bin/bash
# ============================================
# Initialize MinIO Buckets for Data Lakehouse
# ============================================

set -e

echo "🚀 Initializing MinIO buckets..."

# Wait for MinIO to be ready
echo "⏳ Waiting for MinIO to be ready..."
sleep 5

# Configure mc alias
docker exec minio-mc mc alias set myminio http://minio:9000 admin admin12345

# Create buckets
echo "📦 Creating bronze-data bucket..."
docker exec minio-mc mc mb myminio/bronze-data --ignore-existing

echo "📦 Creating silver-data bucket..."
docker exec minio-mc mc mb myminio/silver-data --ignore-existing

echo "📦 Creating gold-data bucket..."
docker exec minio-mc mc mb myminio/gold-data --ignore-existing

# Set bucket policies (public read for demo purposes)
echo "🔒 Setting bucket policies..."
docker exec minio-mc mc anonymous set download myminio/bronze-data
docker exec minio-mc mc anonymous set download myminio/silver-data
docker exec minio-mc mc anonymous set download myminio/gold-data

# List buckets
echo ""
echo "✅ Buckets created successfully:"
docker exec minio-mc mc ls myminio/

echo ""
echo "🎉 MinIO initialization complete!"
