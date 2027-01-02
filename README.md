# Distributed Banking & Fraud Detection System

Event-driven banking microservices platform built with Spring Boot, Apache Kafka, Debezium CDC, Redis, MySQL, ELK, Prometheus, and Grafana.

## Overview

This project implements a decoupled backend for account management, fund transfers, real-time fraud screening, payment gateway orchestration, and customer notifications. Incoming transfers perform synchronous balance validation and deduction over OpenFeign to prevent double-spending, persist state and outbox events atomically in MySQL (streamed to Kafka via Debezium CDC), and execute fraud checks, OTP step-up verification, and Saga-style refunds asynchronously.

## Tech Stack

- **Backend:** Java 21, Spring Boot 4.1, Spring Cloud (`2025.1.x` Gateway WebFlux & OpenFeign), Lombok
- **Data & Caching:** MySQL 8.0 (Spring Data JPA / Hibernate), Redis
- **Messaging & CDC:** Apache Kafka, ZooKeeper (`confluentinc/cp-kafka:7.4.0`), Debezium Connect (`2.3.4.Final`), Kafka UI
- **Payments:** `razorpay-java` (`1.4.10`) with pluggable `MockGateway` / `RazorpayGateway`
- **Observability:** Spring Boot Actuator, Micrometer, Prometheus, Grafana, ECS structured JSON logging, Filebeat, Logstash, Elasticsearch, Kibana (`9.2.0`)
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
    TXN -->|"Transactional"| DB2[("MySQL: transaction_db + outbox")]
    PAY --> DB3[("MySQL: payment_db")]
    DB2 -->|"Binlog CDC"| DEB["Debezium Connect (:8003)"]

    GW <-->|"Rate Limit"| REDIS[("Redis (:6379)")]
    TXN <-->|"OTP TTL"| REDIS
    FRD <-->|"Velocity & Avg"| REDIS

    DEB -->|"EventRouter"| KAFKA[["Apache Kafka (:9092)"]]
    TXN <--> KAFKA
    FRD <--> KAFKA
    ACC <-- KAFKA
    PAY --> KAFKA
    KAFKA --> NOTIF

    Logs["ECS Logs (./logs)"] --> FB["Filebeat -> Logstash -> Elasticsearch -> Kibana (:5601)"]
    Metrics["/actuator/prometheus"] --> PROM["Prometheus (:9090) -> Grafana (:3000)"]
```

### Microservices

- **`api-gateway` (`:8080`)** — WebFlux gateway routing `/api/v1/accounts/**`, `/api/v1/transactions/**`, and `/api/v1/payments/**` with Redis-backed IP `RequestRateLimiter` filters (`10`/`10`/`6` req/s replenish rates) and `/actuator/gateway`.
- **`account-service` (`:8081`)** — System of record for accounts (`SAVINGS`, `CURRENT`, `FIXED_DEPOSIT`), balances, blocking, and contact lookup (`/contact`). Consumes `transaction.completed` (credits receiver) and `fraud.detected` (blocks sender).
- **`transaction-service` (`:8082`)** — Orchestrates transfers, OTP verification (`/verify`), and Saga refunds. Atomically persists transaction state and `outbox_events` (`TransactionStateService` + `OutboxService`) for Debezium CDC, and consumes `verification.required` / `fraud.check.clean`.
- **`fraud-detection-service` (`:8084`)** — Stateless consumer of `transaction.initiated` that evaluates Redis-backed risk rules and emits `verification.required` or `fraud.check.clean`.
- **`payment-service` (`:8083`)** — Creates payment orders via `PaymentGateway` (`mock` or `razorpay`), processes `/webhook` callbacks (`payment.captured` / `payment.failed`) to credit accounts via OpenFeign, and publishes `payment.completed` / `payment.failed`.
- **`notification-service` (`:8085`)** — Consumes transaction, fraud, and payment events, fetches customer contact info via OpenFeign, and dispatches alerts through `NotificationProviderFactory`.

## Key Engineering Highlights

- **Transactional Outbox & Debezium CDC:** `TransactionStateService` saves `Transaction` updates and `OutboxEvent` rows (`outbox_events`) inside one `@Transactional` MySQL boundary. Debezium Connect (`:8003`, auto-registered via `connector-register`) tails MySQL `ROW` binlogs and uses `EventRouter` SMT to route `transaction.initiated`, `transaction.completed`, `transaction.refunded`, and `fraud.detected` to Kafka without dual-write drift.
- **Database-per-Service Isolation:** Separate MySQL schemas (`account_db`, `transaction_db`, `payment_db`) keep domain models decoupled.
- **Saga Compensation & OTP Verification:** Flagged transfers enter `PENDING_VERIFICATION` with a 6-digit `SecureRandom` OTP in Redis (`5m` TTL). Expired or wrong OTPs trigger OpenFeign refunds and `recordCompensation` (`FLAGGED` + `transaction.refunded`), while wrong OTPs also emit `fraud.detected` to block the account.
- **Gateway Rate Limiting & Fraud Rules:** `api-gateway` enforces per-IP token-bucket limits in Redis (`RequestRateLimiter`), while `fraud-detection-service` checks 60s velocity (`5` tx/min), rolling average multiplier (`5x`), and balance depletion (`90%`).
- **Centralized Logging & Metrics:** All six services emit ECS JSON logs shipped by Filebeat (`observability/elk/filebeat.yml`) via Logstash to Elasticsearch/Kibana, and expose `/actuator/prometheus` scraped every 15s by Prometheus for Grafana.

## Engineering Decisions & Current Limitations

- **Sync Debit + Async Risk Evaluation:** Deducting the sender balance synchronously prevents double-spending while keeping fraud checks asynchronous, at the cost of requiring compensating refunds on verification failure.
- **Schema-less Kafka Payloads:** Consumers deserialize JSON into `HashMap` (`spring.json.use.type.headers=false`) to avoid shared DTO dependencies, though this weakens contract safety (e.g., `OtpGeneratedEvent` field names differ from what `NotificationEventConsumer` reads).
- **Current Gaps:** `verifyOtp` and `TransactionStateService` guard on `PROCESSING` status while `TransactionEventConsumer` transitions flagged transfers to `PENDING_VERIFICATION`; `SmsNotificationProvider` logs alerts via SLF4J rather than sending real SMS/SMTP emails; `/api/v1/payments/webhook` lacks Razorpay HMAC signature verification; no JWT auth is configured; and tests are limited to `contextLoads()` stubs.

## Local Setup

### Prerequisites

- **Java 21**
- **Docker** and **Docker Compose**
- **Maven** (or each module's `./mvnw` wrapper)

### Run Infrastructure & Services

```bash
# 1. Start Docker infrastructure (MySQL w/ binlog CDC, Redis, ZooKeeper, Kafka, Debezium Connect, Kafka UI, ELK, Prometheus, Grafana)
docker compose up -d

# 2. Start microservices (note: start-all.sh currently comments out docker compose and account-service)
cd account-service && ./mvnw spring-boot:run &
./start-all.sh
```

On Windows PowerShell without Bash, run `docker compose up -d` and `./mvnw.cmd spring-boot:run` inside each service directory (starting `account-service` before dependent services).

### Local Endpoints

- **API Gateway:** `http://localhost:8080`
- **Debezium Connect:** `http://localhost:8003`
- **Kafka UI:** `http://localhost:8000`
- **Grafana:** `http://localhost:3000`
- **Prometheus:** `http://localhost:9090`
- **Kibana:** `http://localhost:5601`
- **Elasticsearch:** `http://localhost:9200`
- **Actuator Health & Metrics:** `http://localhost:<8080-8085>/actuator/health` and `/actuator/prometheus`

