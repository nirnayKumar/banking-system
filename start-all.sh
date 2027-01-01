#!/usr/bin/env bash

set -e

# echo "Starting Docker infrastructure..."

# docker compose up -d

# echo "Docker infrastructure started."

services=(
    api-gateway
    account-service
    transaction-service
    fraud-detection-service
    payment-service
    notification-service
)

for service in "${services[@]}"; do
    echo "Starting $service..."

    (
        cd "$service" || exit 1
        ./mvnw spring-boot:run
    ) &
done

wait