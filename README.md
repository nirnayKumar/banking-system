# Distributed Banking & Fraud Detection System

Event-driven banking microservices platform built with Spring Boot, Apache Kafka, Redis, MySQL, and the ELK stack.

## Overview

This project implements a decoupled backend for account management, fund transfers, real-time fraud screening, payment gateway orchestration, and customer notifications. Incoming transfers perform synchronous balance validation and deduction over OpenFeign to prevent double-spending, then hand off risk evaluation, OTP step-up verification, Saga-style refunds, and notifications to asynchronous Kafka workflows.

## Tech Stack

- **Backend:** Java 21, Spring Boot 4.1, Spring Cloud (`2025.1.x` Gateway WebFlux & OpenFeign), Lombok
- **Data & Caching:** MySQL 8.0 (Spring Data JPA / Hibernate), Redis
- **Messaging:** Apache Kafka, ZooKeeper (`confluentinc/cp-kafka:7.4.0`), Kafka UI
- **Payments:** `razorpay-java` (`1.4.10`) with pluggable `MockGateway` / `RazorpayGateway`
- **Observability:** Spring Boot Actuator, ECS structured JSON logging, Filebeat, Logstash, Elasticsearch, Kibana (`9.2.0`)
- **Tooling:** Docker Compose, Maven Wrapper (`mvnw`)

## Architecture

```mermaid
flowchart LR
    Client["Client"] -->|":8080"| GW["api-gateway"]
    GW -->|"/api/v1/accounts/**"| ACC["account-service (:8081)"]
    GW -->|"/api/v1/transactions/**"| TXN["transaction-service (:8082)"]
    GW -->|"/api/v1/payments/**"| PAY["payment-service (:8083)"]

    TXN -->|"OpenFeign (deduct/credit)"| ACC
    FRD["fraud-detection-service (:8084)"] -->|"OpenFeign (balance)"| ACC
    PAY -->|"OpenFeign (credit)"| ACC
    NOTIF["notification-service (:8085)"] -->|"OpenFeign (contact)"| ACC

    ACC --> DB1[("MySQL: account_db")]
    TXN --> DB2[("MySQL: transaction_db")]
    PAY --> DB3[("MySQL: payment_db")]

    GW <-->|"Rate Limit"| REDIS[("Redis (:6379)")]
    TXN <-->|"OTP TTL"| REDIS
    FRD <-->|"Velocity & Avg"| REDIS

    TXN <--> KAFKA[["Apache Kafka (:9092)"]]
    FRD <--> KAFKA
    ACC <-- KAFKA
    PAY --> KAFKA
    KAFKA --> NOTIF

    Logs["ECS Logs (./logs)"] --> FB["Filebeat -> Logstash -> Elasticsearch -> Kibana (:5601)"]
```

### Microservices

- **`api-gateway` (`:8080`)** — WebFlux gateway routing `/api/v1/accounts/**`, `/api/v1/transactions/**`, and `/api/v1/payments/**` with Redis-backed IP `RequestRateLimiter` filters (`10`/`10`/`6` req/s replenish rates) and `/actuator/gateway`.
- **`account-service` (`:8081`)** — System of record for accounts (`SAVINGS`, `CURRENT`, `FIXED_DEPOSIT`), balances, blocking, and contact lookup (`/contact`). Consumes `transaction.completed` (credits receiver) and `fraud.detected` (blocks sender).
- **`transaction-service` (`:8082`)** — Orchestrates transfers, OTP verification (`/verify`), and Saga refunds. Calls `account-service` via OpenFeign and publishes/consumes Kafka events.
- **`fraud-detection-service` (`:8084`)** — Stateless consumer of `transaction.initiated` that evaluates Redis-backed risk rules and emits `verification.required` or `fraud.check.clean`.
- **`payment-service` (`:8083`)** — Creates payment orders via `PaymentGateway` (`mock` or `razorpay`), processes `/webhook` callbacks (`payment.captured` / `payment.failed`) to credit accounts via OpenFeign, and publishes `payment.completed` / `payment.failed`.
- **`notification-service` (`:8085`)** — Consumes transaction, fraud, and payment events, fetches customer contact info via OpenFeign, and dispatches alerts through `NotificationProviderFactory`.

## Key Engineering Highlights

- **Database-per-Service Isolation:** Separate MySQL schemas (`account_db`, `transaction_db`, `payment_db`) keep service data models independent.
- **Saga Compensation & OTP Verification:** Flagged transfers move to `PENDING_VERIFICATION` with a 6-digit `SecureRandom` OTP stored in Redis (`5m` TTL). Expired or wrong OTPs trigger `compensateTransaction` (Feign credit back to sender, `FLAGGED` status, `transaction.refunded`), while wrong OTPs also publish `fraud.detected` to block the account.
- **Gateway Rate Limiting & Rule-Based Fraud Detection:** `api-gateway` enforces per-IP token-bucket rate limits in Redis (`RequestRateLimiter` + `RateLimiterConfig`), while `fraud-detection-service` evaluates 60-second velocity (`5` tx/min), rolling average multiplier (`5x`), and balance depletion (`90%` of live balance).
- **Centralized ECS Logging:** All six services emit Elastic Common Schema (ECS) JSON logs; Filebeat ships service logs to Logstash for JSON parsing and indexing into Elasticsearch (`spring-logs-YYYY.MM.dd`), searchable in Kibana.

## Engineering Decisions & Current Limitations

- **Sync Debit + Async Risk Evaluation:** Deducting the sender balance synchronously prevents double-spending while keeping fraud checks asynchronous, at the cost of requiring compensating refunds on verification failure.
- **Schema-less Kafka Payloads:** Consumers deserialize JSON into `HashMap` (`spring.json.use.type.headers=false`) to avoid shared DTO dependencies, though this weakens contract safety (e.g., `OtpGeneratedEvent` field names differ from what `NotificationEventConsumer` reads, and `transaction.refunded` uses `"acccountNumber"`).

## Local Setup

### Prerequisites

- **Java 21**
- **Docker** and **Docker Compose**
- **Maven** (or each module's `./mvnw` wrapper)

### Run Infrastructure & Services

```bash
# Start Docker infrastructure (MySQL, Redis, ZooKeeper, Kafka, Kafka UI, ELK) and all microservices
./start-all.sh
```

On Windows PowerShell without Bash, run `docker compose up -d` and then `./mvnw.cmd spring-boot:run` inside each service directory (starting `account-service` before `transaction-service`, `fraud-detection-service`, `payment-service`, and `notification-service`).

### Local Endpoints

- **API Gateway:** `http://localhost:8080`
- **Kafka UI:** `http://localhost:8000`
- **Kibana:** `http://localhost:5601`
- **Elasticsearch:** `http://localhost:9200`
- **Actuator Health:** `http://localhost:<8080-8085>/actuator/health`

