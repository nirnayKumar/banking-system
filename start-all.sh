services=(
    api-gateway
    account-service
    transaction-service
    fraud-detection-service
    payment-service
    notification-service
)

for service in ${services[@]};do 
    echo "Starting $service..."

    (
        cd "$service" || exit
        ./mvnw spring-boot:run 
    )&

done

wait

echo "All Services Started Successfully"
    