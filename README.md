# 🏠 Real-Time Data Lakehouse

[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-orange?logo=apachespark)](https://spark.apache.org/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.7.0-black?logo=apachekafka)](https://kafka.apache.org/)
[![MinIO](https://img.shields.io/badge/MinIO-S3%20Compatible-red?logo=minio)](https://min.io/)
[![Trino](https://img.shields.io/badge/Trino-SQL%20Engine-blue)](https://trino.io/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)](https://docker.com/)

A production-ready **Medallion Architecture** data lakehouse that captures real-time Change Data Capture (CDC) events from MySQL, processes them through Apache Kafka, and stores them in a layered data lake using Apache Spark and MinIO.

![Architecture Diagram](docs/images/architecture.png)

## 🎯 Project Overview

This project demonstrates a complete end-to-end data engineering pipeline implementing:

- **Real-time CDC ingestion** using Debezium
- **Stream processing** with Apache Kafka
- **Medallion Architecture** (Bronze → Silver → Gold layers)
- **Distributed data processing** with Apache Spark
- **S3-compatible object storage** using MinIO
- **SQL query federation** with Trino
- **REST API serving layer** for downstream applications

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              DATA LAKEHOUSE ARCHITECTURE                         │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌─────────────────────────────┐│
│  │  MySQL   │───▶│ Debezium │───▶│  Kafka   │───▶│      Apache Spark           ││
│  │ Database │    │   CDC    │    │  Broker  │    │  (Streaming & Batch)        ││
│  └──────────┘    └──────────┘    └──────────┘    └─────────────────────────────┘│
│                                                              │                   │
│                                                              ▼                   │
│  ┌───────────────────────────────────────────────────────────────────────────┐  │
│  │                         MinIO (S3-Compatible Storage)                      │  │
│  │  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐                    │  │
│  │  │   BRONZE    │───▶│   SILVER    │───▶│    GOLD     │                    │  │
│  │  │  (Raw CDC)  │    │ (Cleaned)   │    │ (Aggregated)│                    │  │
│  │  │   Parquet   │    │   Parquet   │    │   Parquet   │                    │  │
│  │  └─────────────┘    └─────────────┘    └─────────────┘                    │  │
│  └───────────────────────────────────────────────────────────────────────────┘  │
│                                        │                                         │
│                                        ▼                                         │
│  ┌─────────────────────────────────────────────────────────────────────────────┐│
│  │                           QUERY & SERVING LAYER                              ││
│  │  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐                   ││
│  │  │    Trino     │    │  PostgreSQL  │    │   REST API   │                   ││
│  │  │ (SQL Engine) │    │ (Analytics)  │    │  (FastAPI)   │                   ││
│  │  └──────────────┘    └──────────────┘    └──────────────┘                   ││
│  └─────────────────────────────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────────────────────────────┘
```

## 📁 Project Structure

```
DataLakeHouse/
├── README.md                           # Project documentation
├── docker-compose.yml                  # Infrastructure orchestration
├── .env.example                        # Environment variables template
├── .gitignore                          # Git ignore patterns
│
├── docs/                               # Documentation
│   ├── architecture.md                 # Detailed architecture docs
│   ├── setup.md                        # Setup & deployment guide
│   └── images/                         # Architecture diagrams
│
├── spark/                              # Spark processing jobs
│   ├── bronze/                         # Bronze layer jobs
│   │   └── kafka_to_bronze.py          # Kafka → Bronze ingestion
│   ├── silver/                         # Silver layer jobs
│   │   └── bronze_to_silver.py         # Bronze → Silver transformation
│   ├── gold/                           # Gold layer jobs
│   │   └── silver_to_gold.py           # Silver → Gold aggregation
│   └── utils/                          # Shared utilities
│       ├── __init__.py
│       └── spark_config.py             # Spark session configuration
│
├── config/                             # Configuration files
│   ├── debezium/                       # Debezium connector configs
│   │   └── mysql-connector.json        # MySQL CDC connector
│   └── trino/                          # Trino query engine configs
│       └── catalog/
│           ├── hive.properties         # Hive catalog config
│           └── postgres.properties     # PostgreSQL catalog config
│
├── scripts/                            # Utility scripts
│   ├── init_buckets.sh                 # Initialize MinIO buckets
│   ├── register_connector.sh           # Register Debezium connector
│   └── run_pipeline.sh                 # Run the complete pipeline
│
├── serving/                            # Serving layer
│   ├── api/                            # REST API service
│   │   ├── Dockerfile
│   │   ├── main.py                     # FastAPI application
│   │   ├── models.py                   # Pydantic models
│   │   └── requirements.txt
│   └── analytics-db/                   # Analytics database
│       └── init.sql                    # Database initialization
│
└── tests/                              # Test suite
    ├── __init__.py
    ├── test_bronze_layer.py            # Bronze layer tests
    └── test_silver_layer.py            # Silver layer tests
```

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose (v2.0+)
- 8GB+ RAM available for Docker
- Python 3.9+ (for local development)

### 1. Clone & Setup

```bash
git clone https://github.com/yourusername/DataLakeHouse.git
cd DataLakeHouse

# Copy environment template
cp .env.example .env
```

### 2. Start Infrastructure

```bash
# Start all services
docker-compose up -d

# Verify services are running
docker-compose ps
```

### 3. Initialize Storage Buckets

```bash
# Create MinIO buckets
./scripts/init_buckets.sh
```

### 4. Register CDC Connector

```bash
# Register Debezium MySQL connector
./scripts/register_connector.sh
```

### 5. Run Data Pipeline

```bash
# Start Bronze layer ingestion (streaming)
docker-compose up spark-bronze

# Run Silver layer transformation
docker-compose up spark-transforms
```

## 🔧 Services & Ports

| Service | Description | Port | URL |
|---------|-------------|------|-----|
| Kafka | Message Broker | 9092, 29092 | - |
| Kafdrop | Kafka UI | 19000 | http://localhost:19000 |
| Debezium | CDC Connector | 8083 | http://localhost:8083 |
| Debezium UI | Connector UI | 8080 | http://localhost:8080 |
| MinIO Console | Object Storage UI | 9001 | http://localhost:9001 |
| MinIO API | S3 API | 9000 | http://localhost:9000 |
| Trino | SQL Engine | 8081 | http://localhost:8081 |
| Analytics DB | PostgreSQL | 5434 | - |
| REST API | FastAPI | 8000 | http://localhost:8000/docs |

## 📊 Data Flow

### Bronze Layer (Raw Ingestion)
- Captures raw CDC events from Kafka
- Stores as Parquet files with original structure
- Includes Kafka metadata (key, timestamp, partition)

### Silver Layer (Cleansed Data)
- Parses Debezium CDC envelope
- Extracts `payload.after` records
- Applies schema validation and type casting
- Handles data cleaning and deduplication

### Gold Layer (Business Aggregations)
- Creates aggregated views for analytics
- Computes business metrics and KPIs
- Optimized for query performance

## 🔍 Query Data with Trino

```sql
-- Connect to Trino
docker exec -it trino trino

-- Query Silver layer users
SELECT * FROM hive.silver.users LIMIT 10;

-- Query Gold layer aggregations
SELECT city, COUNT(*) as user_count 
FROM hive.silver.users 
GROUP BY city;
```

## 📈 API Endpoints

```bash
# Health check
GET /health

# Get all users
GET /api/v1/users

# Get user by ID
GET /api/v1/users/{id}

# Get user statistics
GET /api/v1/stats/users
```

## 🛠️ Development

### Local Development Setup

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Run tests
pytest tests/
```

### Running Individual Components

```bash
# Start only infrastructure
docker-compose up -d zookeeper kafka minio

# Run Spark job locally
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    spark/bronze/kafka_to_bronze.py
```

## 🧪 Testing

```bash
# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ --cov=spark --cov-report=html
```

## 📝 Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `KAFKA_BOOTSTRAP` | Kafka broker address | `kafka:9092` |
| `KAFKA_TOPIC` | CDC topic name | `cog.cog.users` |
| `S3_ENDPOINT` | MinIO endpoint | `http://minio:9000` |
| `S3_ACCESS_KEY` | MinIO access key | `admin` |
| `S3_SECRET` | MinIO secret key | `admin12345` |
| `BRONZE_BUCKET` | Bronze layer bucket | `bronze-data` |
| `SILVER_BUCKET` | Silver layer bucket | `silver-data` |
| `GOLD_BUCKET` | Gold layer bucket | `gold-data` |

## 🔒 Security Notes

For production deployment:
- Replace default credentials in `.env`
- Enable Kafka authentication (SASL/SSL)
- Configure MinIO with IAM policies
- Use secrets management (Vault, AWS Secrets Manager)
- Enable TLS for all services

## 📚 Technologies Used

- **Apache Spark 3.5.1** - Distributed data processing
- **Apache Kafka 7.7.0** - Event streaming platform
- **Debezium 2.x** - Change Data Capture
- **MinIO** - S3-compatible object storage
- **Apache Hive 4.0** - Data catalog / Metastore
- **Trino** - Distributed SQL query engine
- **PostgreSQL 14** - Serving layer database
- **FastAPI** - REST API framework
- **Docker Compose** - Container orchestration

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push to branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 👤 Author

**Vinushan Vimalraj**
- LinkedIn: [Vinushan Vimalraj](https://www.linkedin.com/in/vinushan-vimalraj-5b494b339/)
- GitHub: [@vinushann](https://github.com/Vinushann)

---

⭐ If you found this project helpful, please give it a star!
