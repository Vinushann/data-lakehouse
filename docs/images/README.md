# Architecture Diagram Placeholder

This directory contains architecture diagrams for the Data Lakehouse project.

## Generating the Architecture Diagram

You can create the architecture diagram using:

1. **Draw.io / diagrams.net** - Free online diagram tool
2. **Mermaid** - Text-based diagram generation
3. **Excalidraw** - Hand-drawn style diagrams

## Suggested Diagram Content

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

Save your diagram as `architecture.png` in this directory.
