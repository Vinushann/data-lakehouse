# 🏗️ Architecture Documentation

## Overview

This Data Lakehouse implements a **Medallion Architecture** pattern, providing a structured approach to organizing data in a lakehouse. The architecture consists of three layers: Bronze (raw), Silver (cleansed), and Gold (aggregated).

## Architecture Layers

### 1. Bronze Layer (Raw Data)

**Purpose:** Store raw, unprocessed data exactly as received from source systems.

**Characteristics:**
- Raw CDC events from Debezium
- Includes Kafka metadata (key, value, timestamp, partition)
- Stored in Parquet format for efficient querying
- Append-only pattern for data immutability
- Full audit trail of all changes

**Schema:**
```
root
 |-- key: string (Kafka message key)
 |-- value: string (Raw JSON CDC event)
 |-- timestamp: timestamp (Kafka ingestion time)
```

**Data Flow:**
```
Kafka Topic → Spark Streaming → MinIO (s3a://bronze-data/kafka_raw/)
```

### 2. Silver Layer (Cleansed Data)

**Purpose:** Store cleaned, validated, and deduplicated data.

**Characteristics:**
- Parsed and flattened CDC payloads
- Schema enforcement and type casting
- Data quality validations applied
- Business entity-centric tables
- Partitioned for query optimization

**Transformations Applied:**
- JSON parsing of Debezium envelope
- Extraction of `payload.after` records
- Type casting (strings to appropriate types)
- Null handling and default values
- Timestamp standardization

**Schema (Users Example):**
```
root
 |-- id: long
 |-- first_name: string
 |-- last_name: string
 |-- email: string
 |-- phone: string
 |-- city: string
 |-- created_at: timestamp
 |-- updated_at: timestamp
 |-- event_timestamp: timestamp
```

### 3. Gold Layer (Business Aggregations)

**Purpose:** Store aggregated, business-ready data optimized for analytics.

**Characteristics:**
- Pre-computed aggregations and metrics
- Denormalized for query performance
- Business KPIs and dimensions
- Optimized for BI tools and dashboards

**Example Aggregations:**
- User counts by city/region
- Daily/monthly active users
- Customer lifetime value
- Cohort analysis tables

## Component Architecture

### Data Ingestion Layer

```
┌─────────────────────────────────────────────────────────────┐
│                    SOURCE DATABASES                          │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                   │
│  │  MySQL   │  │ Postgres │  │ MongoDB  │                   │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘                   │
│       │             │             │                          │
│       └─────────────┼─────────────┘                          │
│                     ▼                                        │
│              ┌─────────────┐                                 │
│              │  Debezium   │                                 │
│              │   Connect   │                                 │
│              └──────┬──────┘                                 │
│                     ▼                                        │
│              ┌─────────────┐                                 │
│              │    Kafka    │                                 │
│              │   Cluster   │                                 │
│              └─────────────┘                                 │
└─────────────────────────────────────────────────────────────┘
```

### Processing Layer

```
┌─────────────────────────────────────────────────────────────┐
│                    SPARK PROCESSING                          │
│                                                              │
│  ┌────────────────┐  ┌────────────────┐  ┌───────────────┐  │
│  │ Kafka → Bronze │  │ Bronze → Silver│  │Silver → Gold  │  │
│  │   (Streaming)  │  │    (Batch)     │  │   (Batch)     │  │
│  └────────┬───────┘  └───────┬────────┘  └──────┬────────┘  │
│           │                  │                  │            │
│           ▼                  ▼                  ▼            │
│  ┌────────────────────────────────────────────────────────┐ │
│  │                    MinIO (S3)                          │ │
│  │  bronze-data/    silver-data/    gold-data/            │ │
│  └────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────┘
```

### Query & Serving Layer

```
┌─────────────────────────────────────────────────────────────┐
│                    QUERY LAYER                               │
│                                                              │
│  ┌─────────────┐    ┌─────────────────┐                     │
│  │    Trino    │◀───│  Hive Metastore │                     │
│  │ (SQL Engine)│    │  (Data Catalog) │                     │
│  └──────┬──────┘    └─────────────────┘                     │
│         │                                                    │
│         ▼                                                    │
│  ┌─────────────────────────────────────────────────────────┐│
│  │                  SERVING LAYER                           ││
│  │  ┌──────────────┐    ┌──────────────┐                   ││
│  │  │  PostgreSQL  │    │   FastAPI    │                   ││
│  │  │  (Analytics) │◀───│  (REST API)  │                   ││
│  │  └──────────────┘    └──────────────┘                   ││
│  └─────────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────────┘
```

## CDC (Change Data Capture) Pattern

### Debezium Event Structure

```json
{
  "schema": { ... },
  "payload": {
    "before": null,
    "after": {
      "id": 1,
      "first_name": "John",
      "last_name": "Doe",
      "email": "john@example.com"
    },
    "source": {
      "version": "2.3.0",
      "connector": "mysql",
      "name": "cog",
      "ts_ms": 1704067200000,
      "db": "cog",
      "table": "users"
    },
    "op": "c",  // c=create, u=update, d=delete, r=read
    "ts_ms": 1704067200123
  }
}
```

### Operation Types

| Op Code | Operation | Description |
|---------|-----------|-------------|
| `c` | Create | New row inserted |
| `u` | Update | Existing row updated |
| `d` | Delete | Row deleted |
| `r` | Read | Initial snapshot read |

## Data Flow Patterns

### Streaming Ingestion (Bronze)

```python
# Continuous streaming from Kafka to Bronze
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("subscribe", "cog.cog.users")
    .option("startingOffsets", "earliest")
    .load()
)

# Write to MinIO as Parquet
query = (
    kafka_df.writeStream
    .format("parquet")
    .option("path", "s3a://bronze-data/kafka_raw")
    .option("checkpointLocation", "s3a://bronze-data/checkpoints/")
    .start()
)
```

### Batch Transformation (Silver)

```python
# Read Bronze Parquet files
bronze_df = spark.read.parquet("s3a://bronze-data/kafka_raw")

# Parse and transform
silver_df = bronze_df.select(
    from_json(col("value"), envelope_schema).alias("event"),
    col("timestamp")
).select("event.payload.after.*")

# Write to Silver layer
silver_df.write.mode("overwrite").parquet("s3a://silver-data/users")
```

## Scalability Considerations

### Horizontal Scaling

- **Kafka:** Add partitions for parallel consumption
- **Spark:** Scale workers based on data volume
- **MinIO:** Distributed mode for storage scaling
- **Trino:** Add workers for query performance

### Performance Optimizations

1. **Partitioning:** Partition by date/entity for query pruning
2. **Compaction:** Merge small files periodically
3. **Caching:** Use Spark caching for iterative processing
4. **Predicate Pushdown:** Enable for efficient filtering

## Monitoring & Observability

### Key Metrics

- **Ingestion Lag:** Time from source to Bronze
- **Processing Latency:** Bronze to Silver transformation time
- **Query Performance:** Trino query execution times
- **Storage Growth:** MinIO bucket sizes

### Monitoring Tools

- **Kafdrop:** Kafka topic monitoring
- **Spark UI:** Job monitoring and debugging
- **MinIO Console:** Storage monitoring
- **Trino UI:** Query performance analysis

## Failure Handling

### Checkpoint Strategy

- Spark Structured Streaming checkpoints for exactly-once semantics
- Stored in MinIO for durability
- Enables restart from last committed offset

### Retry Logic

- Kafka consumer auto-retry with backoff
- Spark job restart on transient failures
- Dead letter queue for poison messages

## Security Architecture

### Authentication & Authorization

- MinIO: Access/Secret key authentication
- Kafka: SASL authentication (configurable)
- Trino: Basic authentication
- API: JWT token authentication

### Data Protection

- TLS encryption in transit (configurable)
- At-rest encryption in MinIO
- Column-level masking for PII

---

*For setup instructions, see [setup.md](setup.md)*
