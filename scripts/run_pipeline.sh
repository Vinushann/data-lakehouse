#!/bin/bash
# ============================================
# Run Complete Data Pipeline
# ============================================

set -e

echo "🚀 Starting Data Lakehouse Pipeline..."
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to check service health
check_service() {
    local service=$1
    local url=$2
    echo -n "  Checking $service... "
    if curl -s "$url" > /dev/null 2>&1; then
        echo -e "${GREEN}✓${NC}"
        return 0
    else
        echo -e "${RED}✗${NC}"
        return 1
    fi
}

# Step 1: Verify infrastructure
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 1: Verifying Infrastructure"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

check_service "Kafka" "http://localhost:29092" || true
check_service "MinIO" "http://localhost:9000/minio/health/live" || true
check_service "Kafka Connect" "http://localhost:8083/connectors" || true
echo ""

# Step 2: Initialize buckets
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 2: Initializing Storage Buckets"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
./scripts/init_buckets.sh
echo ""

# Step 3: Register CDC connector
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 3: Registering CDC Connector"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
./scripts/register_connector.sh
echo ""

# Step 4: Start Bronze layer ingestion
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 4: Starting Bronze Layer Ingestion"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Starting spark-bronze container..."
docker-compose up -d spark-bronze
echo -e "${GREEN}✓${NC} Bronze ingestion started"
echo ""

# Wait for some data to be ingested
echo "⏳ Waiting for data ingestion (30 seconds)..."
sleep 30

# Step 5: Run Silver layer transformation
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 5: Running Silver Layer Transformation"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Starting spark-transforms container..."
docker-compose up spark-transforms
echo ""

# Step 6: Summary
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Pipeline Complete!"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "📊 Access Points:"
echo "  - Kafdrop (Kafka UI):   http://localhost:19000"
echo "  - MinIO Console:         http://localhost:9001"
echo "  - Debezium UI:           http://localhost:8080"
echo "  - Trino:                 http://localhost:8081"
echo "  - REST API:              http://localhost:8000/docs"
echo ""
echo "🔍 To query data with Trino:"
echo "   docker exec -it trino trino"
echo "   SELECT * FROM hive.silver.users LIMIT 10;"
echo ""
echo -e "${GREEN}🎉 Data Lakehouse pipeline is running!${NC}"
