# 🚀 Setup & Deployment Guide

## Table of Contents

1. [Prerequisites](#prerequisites)
2. [Quick Start](#quick-start)
3. [Detailed Setup](#detailed-setup)
4. [Verifying the Installation](#verifying-the-installation)
5. [Running the Pipeline](#running-the-pipeline)
6. [Troubleshooting](#troubleshooting)

## Prerequisites

### System Requirements

| Resource | Minimum | Recommended |
|----------|---------|-------------|
| RAM | 8 GB | 16 GB |
| CPU | 4 cores | 8 cores |
| Disk | 20 GB | 50 GB |
| Docker | v20.10+ | Latest |
| Docker Compose | v2.0+ | Latest |

### Required Software

```bash
# Check Docker version
docker --version
# Docker version 24.0.0 or higher

# Check Docker Compose version
docker compose version
# Docker Compose version v2.20.0 or higher

# Check available memory
docker info | grep "Total Memory"
```

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/yourusername/DataLakeHouse.git
cd DataLakeHouse

# 2. Setup environment
cp .env.example .env

# 3. Start all services
docker-compose up -d

# 4. Initialize storage buckets
./scripts/init_buckets.sh

# 5. Verify services
docker-compose ps
```

## Detailed Setup

### Step 1: Environment Configuration

```bash
# Copy the environment template
cp .env.example .env

# Edit with your preferred settings (optional)
nano .env
```

**Key variables to configure:**

```env
# MinIO credentials (change in production!)
MINIO_ROOT_USER=admin
MINIO_ROOT_PASSWORD=admin12345

# Kafka settings
KAFKA_BOOTSTRAP=kafka:9092
KAFKA_TOPIC=cog.cog.users
```

### Step 2: Start Infrastructure Services

Start services in order of dependencies:

```bash
# Start core infrastructure
docker-compose up -d zookeeper
docker-compose up -d kafka

# Wait for Kafka to be healthy
docker-compose logs kafka | grep "started"

# Start storage and CDC
docker-compose up -d minio
docker-compose up -d connect

# Start query layer
docker-compose up -d postgres-metastore
docker-compose up -d hive-metastore
docker-compose up -d trino

# Start monitoring tools
docker-compose up -d kafdrop debezium-ui
```

Or start everything at once:

```bash
docker-compose up -d
```

### Step 3: Initialize MinIO Buckets

```bash
# Make script executable
chmod +x scripts/init_buckets.sh

# Run initialization
./scripts/init_buckets.sh
```

This creates:
- `bronze-data` - Raw data bucket
- `silver-data` - Cleaned data bucket
- `gold-data` - Aggregated data bucket

### Step 4: Verify Services

```bash
# Check all services are running
docker-compose ps

# Expected output:
# NAME                STATUS
# zookeeper          running (healthy)
# kafka              running (healthy)
# connect            running (healthy)
# minio              running
# kafdrop            running (healthy)
# ...
```

### Step 5: Register Debezium Connector

```bash
# Make script executable
chmod +x scripts/register_connector.sh

# Register MySQL connector
./scripts/register_connector.sh
```

Verify connector status:
```bash
curl http://localhost:8083/connectors/mysql-cog-connector/status
```

## Running the Pipeline

### Bronze Layer Ingestion

```bash
# Start Kafka to Bronze streaming job
docker-compose up spark-bronze

# View logs
docker-compose logs -f spark-bronze
```

### Silver Layer Transformation

```bash
# Run Bronze to Silver transformation
docker-compose up spark-transforms

# View logs
docker-compose logs -f spark-transforms
```

### Running Complete Pipeline

```bash
# Run full pipeline script
./scripts/run_pipeline.sh
```

## Accessing Services

### Web UIs

| Service | URL | Credentials |
|---------|-----|-------------|
| Kafdrop (Kafka UI) | http://localhost:19000 | - |
| MinIO Console | http://localhost:9001 | admin / admin12345 |
| Debezium UI | http://localhost:8080 | - |
| Trino UI | http://localhost:8081 | - |
| REST API Docs | http://localhost:8000/docs | - |

### Command Line Access

```bash
# Access Kafka
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list

# Access MinIO
docker exec -it minio-mc mc alias set myminio http://minio:9000 admin admin12345
docker exec -it minio-mc mc ls myminio/

# Access Trino
docker exec -it trino trino
```

## Verifying the Installation

### Check Kafka Topics

```bash
# List topics
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --list

# Check topic details
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic cog.cog.users
```

### Check MinIO Buckets

```bash
# List buckets
docker exec minio-mc mc ls myminio/

# List Bronze layer content
docker exec minio-mc mc ls myminio/bronze-data/
```

### Query with Trino

```bash
# Connect to Trino
docker exec -it trino trino

# List catalogs
SHOW CATALOGS;

# Query data
SELECT COUNT(*) FROM hive.silver.users;
```

### Test REST API

```bash
# Health check
curl http://localhost:8000/health

# Get users
curl http://localhost:8000/api/v1/users
```

## Troubleshooting

### Common Issues

#### 1. Kafka Not Starting

```bash
# Check Zookeeper is healthy first
docker-compose logs zookeeper

# Check Kafka logs
docker-compose logs kafka

# Restart Kafka
docker-compose restart kafka
```

#### 2. MinIO Connection Issues

```bash
# Verify MinIO is running
curl http://localhost:9000/minio/health/live

# Check MinIO logs
docker-compose logs minio

# Reset MinIO (WARNING: deletes data)
docker-compose down minio
rm -rf minio-data/
docker-compose up -d minio
```

#### 3. Spark Job Failures

```bash
# Check Spark logs
docker-compose logs spark-bronze

# Common fixes:
# - Increase memory: SPARK_DRIVER_MEMORY=2g
# - Check S3 connectivity
# - Verify Kafka topic exists
```

#### 4. Debezium Connector Issues

```bash
# Check connector status
curl http://localhost:8083/connectors/mysql-cog-connector/status

# View connector logs
docker-compose logs connect

# Delete and recreate connector
curl -X DELETE http://localhost:8083/connectors/mysql-cog-connector
./scripts/register_connector.sh
```

#### 5. Hive Metastore Not Starting

```bash
# Check PostgreSQL (metastore backend)
docker-compose logs postgres-metastore

# Check Hive Metastore logs
docker-compose logs hive-metastore

# Initialize schema manually if needed
docker exec hive-metastore schematool -dbType postgres -initSchema
```

### Resource Issues

```bash
# Check Docker resource usage
docker stats

# Free up resources
docker system prune -f

# Increase Docker memory limit in Docker Desktop settings
```

### Logs and Debugging

```bash
# View all logs
docker-compose logs

# Follow specific service logs
docker-compose logs -f kafka

# Export logs to file
docker-compose logs > debug.log 2>&1
```

## Stopping the Pipeline

```bash
# Stop all services
docker-compose down

# Stop and remove volumes (WARNING: deletes data)
docker-compose down -v

# Stop specific service
docker-compose stop spark-bronze
```

## Upgrading

```bash
# Pull latest images
docker-compose pull

# Recreate containers
docker-compose up -d --force-recreate
```

---

*For architecture details, see [architecture.md](architecture.md)*
