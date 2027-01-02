#!/bin/sh

CONNECT_URL="http://debezium-connect:8083"
CONNECTOR_NAME="transaction-outbox-connector"
CONFIG_FILE="/config/transaction-connector.json"

echo "Waiting for Kafka Connect..."

until curl -fsS "$CONNECT_URL/" > /dev/null; do
    sleep 5
done

echo "Kafka Connect is ready."

# Avoid registering the same connector twice.
if curl -fsS "$CONNECT_URL/connectors/$CONNECTOR_NAME" > /dev/null; then
    echo "Connector already exists. Skipping registration."
    exit 0
fi

echo "Registering connector..."

curl -f -X POST "$CONNECT_URL/connectors" \
    -H "Content-Type: application/json" \
    -d @"$CONFIG_FILE"

echo ""
echo "Connector registration completed."