# Kafka Fraud Validation Service

## How to Run

### 1. Start Kafka
    cd KafkaFraudValidationService\KafkaFraudValidationService
    docker compose up -d

### 2. Start FraudApiMock

    Run the FraudApiMock project from Visual Studio.

### 3. Start KafkaFraudValidationService
    
    cd KafkaFraudValidationService\KafkaFraudValidationService
    dotnet run

### 4. Start KafkaTestProducer (when u need to test concurent msg)

    cd KafkaFraudValidationService\KafkaTestProducer
    dotnet run -- --bootstrap localhost:9092 --topic transaction-input --count 30

------------------------------------------------------------------------

## Required Dependencies

-   .NET 9 SDK
-   Docker Desktop
-   Kafka (via Docker Compose)
-   MassTransit 8.5.5

------------------------------------------------------------------------

## Configuration

Ensure the following settings in `appsettings.json`:

``` json
"Kafka": {
  "BootstrapServers": "localhost:9092",
  "InputTopic": "transaction-input",
  "OutputTopic": "transaction-output",
  "ConsumerGroup": "fraud-validation-service"
},
"FraudApi": {
  "BaseUrl": "http://localhost:5046",
  "TimeoutSeconds": 10
}
```

------------------------------------------------------------------------

## Assumptions

-   At-least-once delivery is acceptable.
-   Downstream systems should be idempotent.
-   Local development uses a mock Fraud API.
-   Kafka is single-node for testing.
-   KafkaTestProducer is use for create concurrent msg

-------------------------------------------------------------------------
payload in kafka:

Success 200
key: T1-SUCCESS-010
body: 
{
	"transactionId": "T1-SUCCESS-010",
	"customerId": "CUST-123",
	"amount": 500.0,
	"currency": "USD",
	"merchantId": "M1",
	"timestamp": "2026-02-01T10:30:00Z"
}

Error 500 with retry 5 times and return error msg (can see in the logger when retry will count and display msg)
key: FORCE-503-001
body: 
{
  "transactionId": "FORCE-503-001",
  "customerId": "CUST-123",
  "amount": 500.0,
  "currency": "USD",
  "merchantId": "M1",
  "timestamp": "2026-02-01T10:30:00Z"
}

Error 4xx without retry (can see in the logger when error 400 just only process once)
key: FORCE-503-001
body: 
{
  "transactionId": "TEST-4XX-TIME",
  "customerId": "CUST-BLACKLIST",
  "amount": 500,
  "currency": "USD",
  "merchantId": "M1",
  "timestamp": "2026-02-01T10:30:00Z"
}
