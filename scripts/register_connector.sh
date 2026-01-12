#!/bin/bash
# ============================================
# Register Debezium MySQL Connector
# ============================================

set -e

CONNECT_URL="http://localhost:8083"
CONNECTOR_NAME="mysql-cog-connector"

echo "🚀 Registering Debezium MySQL connector..."

# Wait for Connect to be ready
echo "⏳ Waiting for Kafka Connect to be ready..."
until curl -s "${CONNECT_URL}/connectors" > /dev/null 2>&1; do
    echo "Waiting for Kafka Connect..."
    sleep 5
done

echo "✅ Kafka Connect is ready!"

# Check if connector already exists
if curl -s "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" > /dev/null 2>&1; then
    echo "⚠️  Connector '${CONNECTOR_NAME}' already exists. Deleting..."
    curl -X DELETE "${CONNECT_URL}/connectors/${CONNECTOR_NAME}"
    sleep 2
fi

# Register the connector
echo "📝 Registering connector..."
curl -X POST "${CONNECT_URL}/connectors" \
  -H "Content-Type: application/json" \
  -d @config/debezium/mysql-connector.json

echo ""
echo "⏳ Waiting for connector to start..."
sleep 5

# Check connector status
echo ""
echo "📊 Connector status:"
curl -s "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" | python3 -m json.tool || true

echo ""
echo "🎉 Connector registration complete!"
echo ""
echo "📍 View in Debezium UI: http://localhost:8080"
echo "📍 View topics in Kafdrop: http://localhost:19000"
