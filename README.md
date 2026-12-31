# Event-Driven Distributed Banking & Fraud Detection System

A multi-service banking backend built with **Java**, **Spring Boot**, **Spring Cloud**, **Apache Kafka**, **Redis**, and **MySQL**. The system separates account management, money transfers, rule-based fraud detection, payment gateway integration, and notifications into independent microservices connected through synchronous REST/OpenFeign calls and asynchronous Kafka event choreography with Saga-style compensating refunds.

---

## Table of Contents

- [A. Project Introduction](#a-project-introduction)
- [B. Key Features](#b-key-features)
- [C. Architecture Overview](#c-architecture-overview)
- [D. Technology Stack](#d-technology-stack)
- [E. Detailed Service Documentation](#e-detailed-service-documentation)
  - [1. API Gateway (`api-gateway`)](#1-api-gateway-api-gateway)
  - [2. Account Service (`account-service`)](#2-account-service-account-service)
  - [3. Transaction Service (`transaction-service`)](#3-transaction-service-transaction-service)
  - [4. Fraud Detection Service (`fraud-detection-service`)](#4-fraud-detection-service-fraud-detection-service)
  - [5. Payment Service (`payment-service`)](#5-payment-service-payment-service)
  - [6. Notification Service (`notification-service`)](#6-notification-service-notification-service)
- [F. Transaction Lifecycle](#f-transaction-lifecycle)
- [G. Fraud Detection Mechanism](#g-fraud-detection-mechanism)
- [H. Event-Driven Architecture](#h-event-driven-architecture)
- [I. Infrastructure and Observability](#i-infrastructure-and-observability)
- [J. Project Structure](#j-project-structure)
- [K. Getting Started](#k-getting-started)
- [L. API Documentation](#l-api-documentation)
- [M. Configuration and Environment Variables](#m-configuration-and-environment-variables)
- [N. Error Handling and Reliability](#n-error-handling-and-reliability)
- [O. Engineering Decisions and Technical Challenges](#o-engineering-decisions-and-technical-challenges)
- [P. Future Improvements](#p-future-improvements)

---

## A. Project Introduction

Modern digital banking platforms must balance immediate consistency for ledger deductions with low-latency, decoupled processing for risk checks, step-up authentication, and customer alerts. Executing fraud checks, OTP generation, and multi-channel alerting inline inside a single HTTP transfer request increases latency and couples failure domains.

This project implements a **microservices-based banking backend** structured around six independent Spring Boot services:

1. **API Gateway** for centralized WebFlux request routing.
2. **Account Service** as the system of record for customer accounts and balances.
3. **Transaction Service** as the transfer orchestrator and Saga coordinator.
4. **Fraud Detection Service** for asynchronous, Redis-backed rule evaluation.
5. **Payment Service** for external payment order creation and webhook ingestion.
6. **Notification Service** for consuming domain events and formatting user alerts.

**Architectural Highlight:** Fund deduction happens synchronously via OpenFeign so insufficient-balance or blocked-account requests fail fast, while fraud analysis, OTP step-up verification, account blocking, and compensating refunds run asynchronously over Apache Kafka and Redis.

---

## B. Key Features

- **Database-per-Service Isolation:** Separate MySQL schemas (`account_db`, `transaction_db`, `payment_db`) enforce bounded contexts across accounts, transfers, and payment gateway records.
- **Hybrid Sync + Async Transfer Orchestration:** `transaction-service` debits the sender synchronously via `AccountServiceClient` (OpenFeign), persists the transfer in `PROCESSING` state, and delegates risk evaluation to Kafka (`transaction.initiated`).
- **Redis-Backed Stateful Fraud Rules:** `fraud-detection-service` evaluates three configurable checks in real time:
  - Fixed-window transaction velocity (`fraud:velocity<accountNumber>` with 60s TTL).
  - Exponentially smoothed rolling transaction average (`fraud:avg_amount<accountNumber>`).
  - Balance-depletion ratio against live sender balance fetched via OpenFeign.
- **OTP Step-Up Verification & Saga Compensation:** Suspicious transfers transition to `PENDING_VERIFICATION` with a 6-digit `SecureRandom` OTP stored in Redis with configurable TTL (`otp-expiry-minutes`). Expired or invalid OTP submissions trigger a compensating credit back to the sender (`transaction.refunded`) and, for invalid OTPs, an account-blocking event (`fraud.detected`).
- **Pluggable Payment Gateway Strategy:** `payment-service` abstracts provider integrations behind a `PaymentGateway` interface, switching between `MockGateway` and `RazorpayGateway` via `@ConditionalOnProperty(name = "payment.provider")`.
- **Centralized Log Aggregation Pipeline:** Containerized Filebeat, Logstash, Elasticsearch, and Kibana (`9.2.0`) alongside Kafka UI (`provectuslabs/kafka-ui`) are provisioned via Docker Compose.

---

## C. Architecture Overview

### Communication Patterns

- **Synchronous HTTP (External & Inter-Service):**
  - Clients enter through `api-gateway` (`:8080`), which routes `/api/v1/accounts/**`, `/api/v1/transactions/**`, and `/api/v1/payments/**` to their respective services.
  - `transaction-service` calls `account-service` via OpenFeign for balance deductions (`PUT /deduct`) and Saga refunds (`PUT /credit`).
  - `fraud-detection-service` calls `account-service` via OpenFeign to read current account balance (`GET /balance`).
- **Asynchronous Event Streaming (Apache Kafka):**
  - Services publish and consume JSON-serialized domain events across Kafka topics (`transaction.initiated`, `verification.required`, `fraud.check.clean`, `transaction.otp.generated`, `transaction.completed`, `transaction.refunded`, `fraud.detected`, `payment.completed`, `payment.failed`).
- **Shared State & Caching (Redis):**
  - `fraud-detection-service` stores per-account 60-second velocity counters and rolling average transaction amounts.
  - `transaction-service` stores short-lived OTP codes for step-up transaction verification.
  - `api-gateway` includes a Redis-reactive `KeyResolver` bean for IP-based rate limiting (currently disabled in route configuration; see [Section E.1](#1-api-gateway-api-gateway)).

```mermaid
flowchart LR
    Client["Client / Caller"] -->|"HTTP :8080"| GW["api-gateway (:8080)"]

    GW -->|"/api/v1/accounts/**"| ACC["account-service (:8081)"]
    GW -->|"/api/v1/transactions/**"| TXN["transaction-service (:8082)"]
    GW -->|"/api/v1/payments/**"| PAY["payment-service (:8083)"]

    TXN -->|"OpenFeign: deduct / credit"| ACC
    FRD["fraud-detection-service (:8084)"] -->|"OpenFeign: get balance"| ACC

    ACC -->|"JPA"| MYSQL_ACC[("MySQL: account_db")]
    TXN -->|"JPA"| MYSQL_TXN[("MySQL: transaction_db")]
    PAY -->|"JPA"| MYSQL_PAY[("MySQL: payment_db")]

    TXN <-->|"OTP store / lookup"| REDIS[("Redis (:6379)")]
    FRD <-->|"Velocity & avg amount"| REDIS
    GW -.->|"KeyResolver defined (filter commented)"| REDIS

    TXN <-->|"Kafka Pub/Sub"| KAFKA[["Apache Kafka (:9092)"]]
    FRD <-->|"Kafka Pub/Sub"| KAFKA
    ACC <--|"Kafka Sub"| KAFKA
    PAY -->|"Kafka Pub"| KAFKA
    KAFKA -->|"Kafka Sub"| NOTIF["notification-service (:8085)"]

    PAY -.->|"payment.provider=razorpay"| RZP["Razorpay API"]
```

---

## D. Technology Stack

| Category | Technology | Purpose in This Project |
| :--- | :--- | :--- |
| **Language & Runtime** | Java 21 / Java 25 | `api-gateway`, `transaction-service`, `fraud-detection-service`, `payment-service`, and `notification-service` target Java 21; `account-service` targets Java 25. |
| **Application Framework** | Spring Boot 4.1.1 / 4.1.2 | Core microservice runtime, dependency injection, Spring Web MVC, validation, and auto-configuration. |
| **API Gateway** | Spring Cloud Gateway WebFlux (`2025.1.4`) | Non-blocking HTTP routing from `:8080` to downstream services (`account-service`, `transaction-service`, `payment-service`). |
| **Inter-Service HTTP** | Spring Cloud OpenFeign (`2025.1.3`) | Declarative REST clients in `transaction-service` and `fraud-detection-service` targeting `account-service`. |
| **Database & ORM** | MySQL 8.0, Spring Data JPA, Hibernate | Relational persistence for `account_db`, `transaction_db`, and `payment_db` with `ddl-auto=update`. |
| **Messaging** | Apache Kafka (`cp-kafka:7.4.0`), ZooKeeper (`7.4.0`), Spring Kafka | Asynchronous event backbone for transaction processing, fraud evaluation, OTP triggers, refunds, and alerts. |
| **Caching / Ephemeral State** | Redis (`redis:latest`), Spring Data Redis | Stores 60s velocity counters, rolling transaction averages, and OTP verification codes with TTL. |
| **Payment SDK** | `razorpay-java` (`1.4.10`) | Creates payment orders when `payment.provider=razorpay` is active. |
| **Observability & Logging** | Spring Boot Actuator, Filebeat, Logstash, Elasticsearch, Kibana (`9.2.0`), Kafka UI | Health/info/gateway endpoints, log file shipping to Elasticsearch, Kibana visualization, and Kafka topic inspection. |
| **Build & Boilerplate** | Maven Wrapper (`mvnw`), Lombok, Jackson Databind | Dependency management, compilation, and JSON serialization. |

---

## E. Detailed Service Documentation

### 1. API Gateway (`api-gateway`)

- **Port:** `8080`
- **Responsibility:** Single HTTP entry point routing external requests to backend microservices using Spring Cloud Gateway Server WebFlux.
- **Routing Configuration:**
  - `account-service` -> `http://localhost:8081` for `/api/v1/accounts/**`
  - `transaction-service` -> `http://localhost:8082` for `/api/v1/transactions/**`
  - `payment-service` -> `http://localhost:8083` for `/api/v1/payments/**`
- **Implementation Notes:**
  - `RateLimiterConfig` defines a `KeyResolver` bean extracting the caller's IP address (`getRemoteAddress().getAddress().getHostAddress()`), and `spring-boot-starter-data-redis-reactive` is present. However, the `RequestRateLimiter` filters in `application.properties` (written in the older `spring.cloud.gateway.routes` format) are commented out, so rate limiting is **not currently enforced** on active `spring.cloud.gateway.server.webflux.routes` routes.
  - Exposes Actuator endpoints `health`, `info`, and `gateway` (`read-only`).

### 2. Account Service (`account-service`)

- **Port:** `8081`
- **Responsibility:** Owns customer account lifecycle, balance updates, and account status (`ACTIVE`, `BLOCKED`, `CLOSED`).
- **Database & Entity (`account_db.accounts`):**
  - `Account`: UUID primary key (`id`), unique 12-digit `accountNumber`, `accountHolderName`, `email`, `phone`, `accountType` (`SAVINGS`, `CURRENT`, `FIXED_DEPOSIT`), `accountStatus` (`ACTIVE`, `BLOCKED`, `CLOSED`), `balance` (`DECIMAL(15,2)`), `dailyTransactionLimit` (`DECIMAL(15,2)`), `createdAt`, `updatedAt`.
- **Main Business Logic:**
  - `createAccount`: Verifies email uniqueness via `AccountRepository.existsByEmail`, generates a collision-checked 12-digit zero-padded account number with `SecureRandom`, sets status to `ACTIVE`, and assigns `dailyTransactionLimit` (`100000` for `SAVINGS`, `500000` for other types). Note: `dailyTransactionLimit` is stored at creation and is not enforced during `deductBalance`.
  - `deductBalance`: Ensures account exists, `accountStatus == ACTIVE`, and `balance >= amount` before subtracting.
  - `creditBalance` & `blockAccount`: Updates balance or sets `accountStatus = BLOCKED`.
- **Kafka Consumers (`AccountEventConsumer`, group `account-service-group`):**
  - `transaction.completed`: Reads `receiverAccountNumber` and `amount`, then credits the receiver account.
  - `fraud.detected`: Reads `accountNumber` and blocks the account.
- **Exception Handling:** `GlobalExceptionHandler` (`@RestControllerAdvice`) formats Bean Validation (`MethodArgumentNotValidException`) errors into a HTTP `400` map (`status`, `error`, `message`).

### 3. Transaction Service (`transaction-service`)

- **Port:** `8082`
- **Responsibility:** Orchestrates fund transfers, manages transaction state transitions, coordinates OTP verification, and executes Saga compensation on failures.
- **Database & Entity (`transaction_db.transaction`):**
  - `Transaction`: UUID primary key (`id`), `senderAccountNumber`, `receiverAccountNumber`, `amount`, `type` (`DEPOSIT`, `WITHDRAWL`, `PAYMENT`, `TRANSFER`), `status` (`PENDING`, `PROCESSING`, `PENDING_VERIFICATION`, `COMPLETED`, `FAILED`, `FLAGGED`), `description`, `failureReason`, `referenceNumber` (UUID), `createdAt`, `completedAt`.
- **Main Business Logic & External Dependencies:**
  - `transfer(TransactionRequest)`: Synchronously invokes `accountServiceClient.deductBalance(...)` against `account-service`, saves the `Transaction` as `PROCESSING` (`TRANSFER`), and publishes `TransactionInitiatedEvent` to `transaction.initiated`.
  - `verifyOtp(transactionId, otp)`: Looks up the OTP in Redis (`verification:otp<transactionId>`).
    - If `null` (expired/missing): calls `compensateTransaction(...)` to credit the sender via Feign, marks the transaction `FLAGGED`, and publishes to `transaction.refunded`.
    - If mismatched: deletes the Redis key, publishes `fraud.detected`, and executes `compensateTransaction(...)`.
    - If matched: deletes the Redis key and calls `completeTransaction(...)`.
  - `processCleanResult(transactionId)`: Invoked when `fraud.check.clean` is consumed; verifies status is `PROCESSING` and calls `completeTransaction(...)`.
- **Kafka Consumers (`TransactionEventConsumer`, group `transaction-service-group`):**
  - `verification.required`: Validates `PROCESSING` status, generates a 6-digit `SecureRandom` OTP, stores it in Redis with `otp-expiry-minutes` (`5`) TTL, transitions transaction to `PENDING_VERIFICATION`, and publishes `transaction.otp.generated`.
  - `fraud.check.clean`: Calls `transactionService.processCleanResult(transactionId)`.
  - **Payload Contract Note:** `completeTransaction` publishes `TransactionCompletedEvent` (`transactionId`, `senderAccountNumber`, `amount`, `description`) to `transaction.completed`, whereas downstream consumers (`AccountEventConsumer` and `NotificationEventConsumer`) also read `receiverAccountNumber`.

### 4. Fraud Detection Service (`fraud-detection-service`)

- **Port:** `8084`
- **Responsibility:** Stateless service (no RDBMS) performing real-time, rule-based anomaly evaluation on initiated transfers using Redis state and live account balances.
- **Kafka Consumer & Producers:**
  - Consumes `transaction.initiated` (`FraudDetectionEventConsumer`, group `fraud-service-group`).
  - Produces to `verification.required` (when flagged) or `fraud.check.clean` (when clean).
- **External Dependencies:**
  - `AccountServiceClient` (OpenFeign -> `account-service`) calls `GET /api/v1/accounts/{accountNumber}/balance`.
  - `RedisTemplate<String, String>` stores velocity windows and rolling average amounts.
- **Detailed Logic:** Documented in [Section G](#g-fraud-detection-mechanism).

### 5. Payment Service (`payment-service`)

- **Port:** `8083`
- **Responsibility:** Manages external payment order creation and payment provider webhook callbacks.
- **Database & Entity (`payment_db.payments`):**
  - `Payment`: UUID primary key (`id`), `accountNumber`, `providerPaymentId`, `providerOrderId`, `currency`, `amount` (`DECIMAL(15,2)`), `status` (`CREATED`, `PENDING`, `COMPLETED`, `FAILED`, `REFUNDED`), `provider` (`MOCK`, `RAZORPAY`), `description`, `failureReason`, `createdAt`, `updatedAt`.
- **Gateway Abstraction (`PaymentGateway`):**
  - `MockGateway` (`payment.provider=mock`, default): Generates `mock<UUID>` order IDs locally and parses flat `order_id` / `id` webhook fields.
  - `RazorpayGateway` (`payment.provider=razorpay`): Instantiates `RazorpayClient`, converts amount to minor units (`amount * 100`), creates a Razorpay order, and extracts `payload.payment.entity` on webhook callbacks.
- **Main Business Logic & Kafka Producers:**
  - `createPaymentOrder`: Generates a unique receipt (`rcpt_<timestamp><10-char-uuid>`), sets `currency = "USD/INR"`, calls `paymentGateway.createPaymentOrder(...)`, saves `Payment` (`CREATED`), and returns `PaymentOrderResponse`.
  - `handleWebhook`: Branches on `event` (`"payment.captured"` or `"payment.failed"`), updates `Payment` to `COMPLETED` or `FAILED`, and publishes to `payment.completed` or `payment.failed`.
- **CORS:** `CorsConfig` enables CORS on `/api/**` for `GET`, `POST`, `PUT`, `DELETE` with all headers allowed.

### 6. Notification Service (`notification-service`)

- **Port:** `8085`
- **Responsibility:** Consumes transaction, fraud, and payment events from Kafka and formats user-facing alerts.
- **Kafka Consumers (`NotificationEventConsumer`, group `notification-service-group`):**
  - Subscribes to `transaction.otp.generated`, `transaction.completed`, `fraud.detected`, `transaction.refunded`, `payment.completed`, and `payment.failed`.
- **Current Implementation Status:**
  - Although `spring-boot-starter-mail` is declared in `pom.xml`, `JavaMailSender` is not wired. `NotificationService.sendOtp(...)` logs the account number, subject, and message to SLF4J console output (`log.info`).

---

## F. Transaction Lifecycle

The diagram and steps below describe the transaction lifecycle implemented across `transaction-service`, `account-service`, `fraud-detection-service`, and `notification-service`.

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant GW as api-gateway
    participant TXN as transaction-service
    participant ACC as account-service
    participant KAFKA as Apache Kafka
    participant FRD as fraud-detection-service
    participant REDIS as Redis
    participant NOTIF as notification-service

    Client->>GW: POST /api/v1/transactions/transfer
    GW->>TXN: Forward transfer request
    TXN->>ACC: PUT /api/v1/accounts/{sender}/deduct?amount=...
    ACC-->>TXN: 200 OK (balance deducted)
    TXN->>TXN: Save Transaction (PROCESSING)
    TXN->>KAFKA: Publish transaction.initiated
    TXN-->>Client: 201 Created (TransactionResponse)

    KAFKA->>FRD: Consume transaction.initiated
    FRD->>ACC: GET /api/v1/accounts/{sender}/balance
    ACC-->>FRD: Sender balance
    FRD->>REDIS: Check/update velocity & rolling average

    alt Fraud Check Clean
        FRD->>KAFKA: Publish fraud.check.clean
        KAFKA->>TXN: Consume fraud.check.clean
        TXN->>TXN: Mark COMPLETED
        TXN->>KAFKA: Publish completion event
        KAFKA->>ACC: Consume transaction.completed (credit receiver)
        KAFKA->>NOTIF: Consume transaction.completed (debit/credit alerts)
    else Suspicious Activity Flagged
        FRD->>KAFKA: Publish verification.required
        KAFKA->>TXN: Consume verification.required
        TXN->>REDIS: Store 6-digit OTP (TTL 5m)
        TXN->>TXN: Update status -> PENDING_VERIFICATION
        TXN->>KAFKA: Publish transaction.otp.generated
        KAFKA->>NOTIF: Consume transaction.otp.generated (log alert)

        Client->>GW: POST /api/v1/transactions/{id}/verify?otp=...
        GW->>TXN: Forward verify request
        TXN->>REDIS: Fetch stored OTP

        alt Valid OTP
            TXN->>REDIS: Delete OTP
            TXN->>TXN: Mark COMPLETED
        else Expired / Missing OTP
            TXN->>ACC: PUT /api/v1/accounts/{sender}/credit?amount=...
            TXN->>TXN: Mark FLAGGED (Saga refund)
            TXN->>KAFKA: Publish transaction.refunded
            KAFKA->>NOTIF: Consume transaction.refunded
        else Wrong OTP
            TXN->>REDIS: Delete OTP
            TXN->>KAFKA: Publish fraud.detected
            KAFKA->>ACC: Consume fraud.detected (block sender)
            KAFKA->>NOTIF: Consume fraud.detected
            TXN->>ACC: PUT /api/v1/accounts/{sender}/credit?amount=...
            TXN->>TXN: Mark FLAGGED (Saga refund)
            TXN->>KAFKA: Publish transaction.refunded
        end
    end
```

### Step-by-Step Breakdown

1. **Initiation & Immediate Debit:** `TransactionController.transfer` invokes `TransactionService.transfer`, which calls `account-service` synchronously via Feign to validate that the sender account is `ACTIVE` and has sufficient funds, deducting `amount` immediately.
2. **Persistence & Event Emission:** `transaction-service` persists the `Transaction` with `status = PROCESSING`, `type = TRANSFER`, and a UUID `referenceNumber`, then emits `TransactionInitiatedEvent` to `transaction.initiated` keyed by `transactionId`.
3. **Asynchronous Fraud Evaluation:** `fraud-detection-service` consumes `transaction.initiated`, queries the sender's remaining balance via Feign (`GET /api/v1/accounts/{accountNumber}/balance`), and runs velocity, rolling-average, and balance-percentage checks against Redis.
4. **Branching Outcome:**
   - **Clean Path:** Publishes `fraud.check.clean` -> `transaction-service` transitions `PROCESSING` -> `COMPLETED` and sets `completedAt`.
   - **Verification Path:** Publishes `verification.required` -> `transaction-service` generates a 6-digit OTP (`SecureRandom`), stores it in Redis for `otp-expiry-minutes` (`5` minutes), sets status to `PENDING_VERIFICATION`, and emits `transaction.otp.generated`.
5. **OTP Verification & Saga Compensation:**
   - Calling `POST /api/v1/transactions/{transactionId}/verify?otp=...` checks Redis.
   - A matching OTP completes the transaction.
   - An expired/missing OTP refunds the sender via `accountServiceClient.creditBalance(...)`, marks the transaction `FLAGGED`, and publishes `transaction.refunded`.
   - A mismatched OTP emits `fraud.detected` (triggering `account-service` to mark the sender `BLOCKED`) and runs the same refund compensation.

---

## G. Fraud Detection Mechanism

Fraud evaluation in `fraud-detection-service` is **deterministic and rule-based** (no machine learning or AI models are used). Rules are evaluated sequentially inside `FraudDetectionService.performFraudChecks(...)` in the following order:

1. **Velocity Check (`isVelocityExceeded`)**
   - **Redis Key:** `fraud:velocity<accountNumber>`
   - **Mechanism:** Atomically increments the counter (`redisTemplate.opsForValue().increment(key)`). On the first transaction (`count == 1`), sets a `60`-second expiration window (`Duration.ofSeconds(60)`).
   - **Threshold:** Flags if `count > fraud.max-transaction-per-minute` (default: `5` transactions per 60 seconds).
   - **Reason:** `"Too many transactions in 60 seconds - Velocity time exceeded"`.

2. **Rolling Average Multiplier Check (`isAmountAboveAverageThreshold`)**
   - **Redis Key:** `fraud:avg_amount<accountNumber>`
   - **Mechanism:**
     - If no prior baseline exists (`avgStr == null`), stores the current `amount` as the initial average and passes.
     - Otherwise, computes `threshold = avgAmount * fraud.max-above-average-multiplier` (default multiplier: `5`).
     - Updates the rolling average in Redis using an unweighted midpoint: `newAvg = (avgAmount + amount) / 2` (`RoundingMode.HALF_UP`, scale `2`).
   - **Threshold:** Flags if `amount > threshold`.
   - **Reason:** `"Unusual transaction amount - exceeds 3x your average"` *(note: log/reason string says `3x` while `fraud.max-above-average-multiplier` is configured as `5`)*.

3. **Account Balance Percentage Check (`isAmountAboveBalanceThreshold`)**
   - **Mechanism:** If `balance > 0`, computes `maxAllowedAmount = balance * fraud.max-balance-percentage` (default: `0.90`).
   - **Threshold:** Flags if `amount > maxAllowedAmount` (note: `balance` is fetched *after* `transaction-service` has already deducted `amount` from the sender).
   - **Reason:** `"Unusual transaction amount - exceeds 90 % of your total balance"`.

If none of the three checks trigger, `performFraudChecks` returns `FraudCheckResult(false, null)` and `fraud-detection-service` publishes to `fraud.check.clean`.

---

## H. Event-Driven Architecture

### Serialization & Consumer Configuration

All Kafka-connected services configure:
- **Producer:** `StringSerializer` (key) and `org.springframework.kafka.support.serializer.JsonSerializer` (value).
- **Consumer:** `StringDeserializer` (key) and `JsonDeserializer` (value) with `spring.json.use.type.headers=false`, `spring.json.trusted.packages=java.util,java.lang`, and `spring.json.value.default.type=java.util.HashMap`, decoupling producers and consumers from shared Java DTO packages.
- **Offset Policy:** `auto-offset-reset=earliest` across all consumer groups.

### Kafka Topics Inventory

| Topic | Producer(s) | Consumer(s) & Group ID | Key | Payload Fields Produced |
| :--- | :--- | :--- | :--- | :--- |
| `transaction.initiated` | `transaction-service` | `fraud-detection-service` (`fraud-service-group`) | `transactionId` | `transactionId`, `amount`, `senderAccountNumber`, `receiverAccountNumber`, `description` |
| `verification.required` | `fraud-detection-service` | `transaction-service` (`transaction-service-group`) | `transactionId` | `transactionId`, `senderAccountNumber`, `amount`, `isFraud`, `reason` |
| `fraud.check.clean` | `fraud-detection-service` | `transaction-service` (`transaction-service-group`) | `transactionId` | `transactionId`, `senderAccountNumber`, `amount`, `isFraud`, `reason` |
| `transaction.otp.generated` | `transaction-service` | `notification-service` (`notification-service-group`) | `transactionId` | `transactionId`, `accountNumber`, `reason`, `otp`, `amount` |
| `transaction.completed` | `transaction-service` | `account-service` (`account-service-group`), `notification-service` (`notification-service-group`) | `transactionId` | Produced: `transactionId`, `senderAccountNumber`, `amount`, `description` *(consumers also read `receiverAccountNumber`)* |
| `transaction.refunded` | `transaction-service` | `notification-service` (`notification-service-group`) | `transactionId` | `transactionId`, `amount`, `acccountNumber` *(sic)*, `reason` |
| `fraud.detected` | `transaction-service` | `account-service` (`account-service-group`), `notification-service` (`notification-service-group`) | `transactionId` | `transactionId`, `accountNumber`, `reason` |
| `payment.completed` | `payment-service` | `notification-service` (`notification-service-group`) | `paymentId` | `paymentId`, `accountNumber`, `amount`, `providerPaymentId` *(consumer reads `razorPaymentId`)* |
| `payment.failed` | `payment-service` | `notification-service` (`notification-service-group`) | `paymentId` | `paymentId`, `accountNumber`, `amount`, `reason` |

---

## I. Infrastructure and Observability

`docker-compose.yml` provisions the supporting infrastructure stack on a shared `banking-network` bridge network. The Spring Boot microservices themselves are **not containerized** in `docker-compose.yml` and run locally on the host.

| Container | Image | Exposed Port(s) | Role |
| :--- | :--- | :--- | :--- |
| `mysql` | `mysql:8.0` | `3306` | Persistence for `account_db`, `transaction_db`, and `payment_db` (`mysql-data` volume). |
| `redis` | `redis:latest` | `6379` | Velocity counters, rolling averages, and OTP TTL storage. |
| `zookeeper` | `confluentinc/cp-zookeeper:7.4.0` | `2181` (internal) | Kafka cluster coordination with `srvr` healthcheck. |
| `kafka` | `confluentinc/cp-kafka:7.4.0` | `9092` (host), `29092` (Docker) | Event broker (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`). |
| `kafka-ui` | `provectuslabs/kafka-ui:latest` | `8000` -> `8080` | Web UI for inspecting Kafka topics, partitions, and messages. |
| `elasticsearch` | `docker.elastic.co/elasticsearch/elasticsearch:9.2.0` | `9200` | Single-node log index store (`ES_JAVA_OPTS=-Xms1g -Xmx1g`, security disabled). |
| `logstash` | `docker.elastic.co/logstash/logstash:9.2.0` | `5044` | Beats input (`elk/logstash.conf`) writing to `spring-logs-%{+YYYY.MM.dd}`. |
| `kibana` | `docker.elastic.co/kibana/kibana:9.2.0` | `5601` | Log search and dashboard UI connected to Elasticsearch. |
| `filebeat` | `docker.elastic.co/beats/filebeat:9.2.0` | — | Tails `./logs` mounted at `/var/log/spring:ro` (`elk/filebeat.yml`). |

### Observability Status (Implemented vs. Incomplete/Absent)

- **Spring Boot Actuator:** Implemented on all 6 services exposing `/actuator/health` and `/actuator/info` (plus `/actuator/gateway` on `api-gateway`).
- **Centralized Logging (ELK):**
  - `account-service` and `transaction-service` write to `../logs/<service>/app.log` and have matching `filestream` inputs in `elk/filebeat.yml`.
  - `fraud-detection-service` writes to `../logs/fraud-detection-service/app.log`, but `elk/filebeat.yml` does **not** include a `fraud-detection-service` input.
  - `payment-service` has a `filestream` input in `elk/filebeat.yml`, but does **not** set `logging.file.name` in `application.properties`.
  - `api-gateway` and `notification-service` do not configure `logging.file.name` or Filebeat inputs.
  - `elk/logstash.conf` contains an empty `filter {}` block (no Grok/JSON log parsing configured yet).
- **Metrics / Tracing:** Prometheus, Grafana, Micrometer registries, and distributed tracing (e.g., OpenTelemetry/Zipkin) are **not configured**.

---

## J. Project Structure

```text
banking-system/
├── docker-compose.yml                  # MySQL, Redis, Zookeeper, Kafka, Kafka UI, ELK Stack
├── elk/
│   ├── filebeat.yml                    # Filebeat inputs for account, transaction, payment logs
│   └── logstash.conf                   # Beats -> Elasticsearch (spring-logs-YYYY.MM.dd) pipeline
├── logs/                               # Local log output directory mounted by Filebeat
├── api-gateway/                        # Spring Cloud Gateway WebFlux (:8080)
│   ├── pom.xml
│   └── src/main/.../apigateway/
│       ├── ApiGatewayApplication.java
│       └── config/RateLimiterConfig.java
├── account-service/                    # Account CRUD & balance management (:8081)
│   ├── pom.xml
│   └── src/main/.../accountservice/
│       ├── controller/AccountController.java
│       ├── dto/
│       ├── entity/ (Account, AccountType, Accountstatus)
│       ├── exception/GlobalExceptionHandler.java
│       ├── repository/AccountRepository.java
│       └── service/ (AccountService, AccountEventConsumer)
├── transaction-service/                # Transfer orchestration, OTP & Saga (:8082)
│   ├── pom.xml
│   └── src/main/.../transactionservice/
│       ├── client/AccountServiceClient.java
│       ├── controller/TransactionController.java
│       ├── dto/
│       ├── entity/ (Transaction, TransactionStatus, TransactionType)
│       ├── event/ (TransactionInitiatedEvent, TransactionCompletedEvent)
│       ├── repository/TransactionRepository.java
│       └── service/ (TransactionService, TransactionEventConsumer)
├── payment-service/                    # Payment order & webhook handling (:8083)
│   ├── pom.xml
│   └── src/main/.../paymentservice/
│       ├── config/CorsConfig.java
│       ├── controller/PaymentController.java
│       ├── dto/
│       ├── entity/ (Payment, PaymentProvider, PaymentStatus)
│       ├── exception/PaymentGatewayException.java
│       ├── gateway/ (PaymentGateway, MockGateway, RazorpayGateway)
│       ├── repository/PaymentRepository.java
│       └── service/PaymentService.java
├── fraud-detection-service/            # Rule-based fraud engine (:8084)
│   ├── pom.xml
│   └── src/main/.../frauddetectionservice/
│       ├── client/AccountServiceClient.java
│       ├── model/FraudCheckResult.java
│       └── service/ (FraudDetectionService, FraudDetectionEventConsumer)
└── notification-service/               # Kafka event notification logger (:8085)
    ├── pom.xml
    └── src/main/.../notificationservice/
        └── service/ (NotificationService, NotificationEventConsumer)
```

*(The repository root also contains archived snapshots `api-gateway.zip`, `notification-service.zip`, and `payment-service.zip`.)*

---

## K. Getting Started

### Prerequisites

- **JDK 21** (and **JDK 25** if building `account-service` with its configured `<java.version>25</java.version>`)
- **Docker** and **Docker Compose**
- **Maven** (or use each service's bundled `mvnw` / `mvnw.cmd` wrapper)

### 1. Clone the Repository

```bash
git clone <repository-url>
cd banking-system
```

### 2. Configure Credentials & Environment

Before starting the infrastructure or services, review `docker-compose.yml` and each service's `application.properties`:
- Update MySQL credentials (`<MYSQL_ROOT_PASSWORD>`) consistently between `docker-compose.yml` and the datasource properties of `account-service`, `transaction-service`, and `payment-service`.
- Note that `payment-service/src/main/resources/application.properties` currently specifies `jdbc:mysql://localhost:3026/payment_db` whereas `docker-compose.yml` exposes MySQL on `3306`; align the port if running `payment-service` against the Compose MySQL instance.
- If using `payment.provider=razorpay`, supply valid `razorpay.key-id`, `razorpay.key-secret`, and `razorpay.webhook-secret` properties (using standard `=` syntax).

### 3. Start Infrastructure Services

```bash
docker compose up -d
```

Wait for `zookeeper` to become healthy and `kafka`, `mysql`, `redis`, and the ELK containers to initialize.

### 4. Database Setup

No manual SQL migration scripts are required. Each JPA-backed service configures `?createDatabaseIfNotExist=true` and `spring.jpa.hibernate.ddl-auto=update`, automatically creating `account_db`, `transaction_db`, and `payment_db` on startup.

### 5. Recommended Startup Order & Running Services

Start `account-service` before services that call it over OpenFeign (`transaction-service`, `fraud-detection-service`), and start backend services before sending traffic through `api-gateway`. Run each service from its module directory:

```bash
# Terminal 1 - Account Service (:8081)
cd account-service
./mvnw spring-boot:run   # Use .\mvnw.cmd spring-boot:run on Windows

# Terminal 2 - Fraud Detection Service (:8084)
cd fraud-detection-service
./mvnw spring-boot:run

# Terminal 3 - Transaction Service (:8082)
cd transaction-service
./mvnw spring-boot:run

# Terminal 4 - Payment Service (:8083)
cd payment-service
./mvnw spring-boot:run

# Terminal 5 - Notification Service (:8085)
cd notification-service
./mvnw spring-boot:run

# Terminal 6 - API Gateway (:8080)
cd api-gateway
./mvnw spring-boot:run
```

### 6. Verify Running Services

- **Actuator Health Checks:**
  - `GET http://localhost:8080/actuator/health` (also `/actuator/gateway/routes`)
  - `GET http://localhost:8081/actuator/health`
  - `GET http://localhost:8082/actuator/health`
  - `GET http://localhost:8083/actuator/health`
  - `GET http://localhost:8084/actuator/health`
  - `GET http://localhost:8085/actuator/health`
- **Kafka UI:** `http://localhost:8000`
- **Kibana:** `http://localhost:5601`
- **Elasticsearch:** `http://localhost:9200`

---

## L. API Documentation

> **Authentication Status:** No authentication or authorization layer (e.g., JWT, OAuth2, Spring Security) is currently implemented; all endpoints are open.

### Account Service (`/api/v1/accounts` — via Gateway `:8080` or `:8081`)

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/api/v1/accounts` | Create a new bank account (`201 Created`). |
| `GET` | `/api/v1/accounts/{accountNumber}` | Retrieve account details by 12-digit account number. |
| `GET` | `/api/v1/accounts/{accountNumber}/balance` | Return current account balance (`BigDecimal`). |
| `PUT` | `/api/v1/accounts/{accountNumber}/block` | Transition account status to `BLOCKED`. |
| `PUT` | `/api/v1/accounts/{accountNumber}/deduct?amount={amount}` | Validate `ACTIVE` status & balance, then deduct `amount`. |
| `PUT` | `/api/v1/accounts/{accountNumber}/credit?amount={amount}` | Credit `amount` to account balance. |

**Example: Create Account (`POST /api/v1/accounts`)**

```json
{
  "accountHolderName": "Alice Johnson",
  "email": "alice@example.com",
  "phone": "+15550101234",
  "accountType": "SAVINGS",
  "initialDeposit": 25000.00
}
```

### Transaction Service (`/api/v1/transactions` — via Gateway `:8080` or `:8082`)

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/api/v1/transactions/transfer` | Initiate a fund transfer (`201 Created`). |
| `GET` | `/api/v1/transactions/{transactionId}` | Fetch a single transaction by UUID. |
| `GET` | `/api/v1/transactions/account/{accountNumber}` | List transactions sent or received by an account (newest first). |
| `POST` | `/api/v1/transactions/{transactionId}/verify?otp={otp}` | Submit 6-digit OTP for `PENDING_VERIFICATION` transaction. |

**Example: Transfer Request (`POST /api/v1/transactions/transfer`)**

```json
{
  "senderAccountNumber": "000123456789",
  "receiverAccountNumber": "000987654321",
  "amount": 1500.00,
  "description": "Invoice settlement"
}
```

**Example: Transaction Response**

```json
{
  "id": "e3b0c442-98fc-1c14-9afb-4c8996fb9242",
  "senderAccountNumber": "000123456789",
  "receiverAccountNumber": "000987654321",
  "amount": 1500.00,
  "type": "TRANSFER",
  "status": "PROCESSING",
  "description": "Invoice settlement",
  "failureReason": null,
  "referenceNumber": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "createdAt": "2026-12-14T19:00:00",
  "completedAt": null
}
```

### Payment Service (`/api/v1/payments` — via Gateway `:8080` or `:8083`)

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/api/v1/payments/create` | Create a payment order via active `PaymentGateway` (`201 Created`). |
| `POST` | `/api/v1/payments/webhook` | Process `payment.captured` or `payment.failed` webhook payloads (`201 Created`). |

**Example: Create Payment Request (`POST /api/v1/payments/create`)**

```json
{
  "accountNumber": "000123456789",
  "amount": 500.00,
  "description": "Wallet top-up"
}
```

**Example: Payment Order Response**

```json
{
  "paymentId": "9a7b3c1d-1234-4e56-89ab-0123456789cd",
  "amount": 500.00,
  "currency": "USD/INR",
  "status": "CREATED",
  "providerKeyId": "mock_key",
  "providerOrderId": "mock550e8400-e29b-41d4-a716-446655440000"
}
```

---

## M. Configuration and Environment Variables

All services currently store configuration in `src/main/resources/application.properties`. Replace credentials with environment overrides or externalized secrets before any non-local use.

| Service | Key Properties | Default / Placeholder |
| :--- | :--- | :--- |
| **All Services** | `server.port` | `8080` (gateway), `8081` (account), `8082` (transaction), `8083` (payment), `8084` (fraud), `8085` (notification) |
| **Kafka Services** | `spring.kafka.bootstrap-servers` | `localhost:9092` |
| **MySQL Services** | `spring.datasource.url`<br>`spring.datasource.username`<br>`spring.datasource.password` | `jdbc:mysql://localhost:3306/<db_name>?createDatabaseIfNotExist=true` (`payment-service` currently uses `3026`)<br>`<MYSQL_USERNAME>`<br>`<MYSQL_PASSWORD>` |
| **Redis Services** | `spring.data.redis.host`<br>`spring.data.redis.port` | `localhost`<br>`6379` |
| **Transaction & Fraud** | `account.service.url` | `localhost:8081` |
| **Transaction Service** | `otp-expiry-minutes` | `5` |
| **Fraud Detection** | `fraud.max-transaction-per-minute`<br>`fraud.max-above-average-multiplier`<br>`fraud.max-balance-percentage` | `5`<br>`5`<br>`0.90` |
| **Payment Service** | `payment.provider`<br>`razorpay.key-id`<br>`razorpay.key-secret`<br>`razorpay.webhook-secret` | `mock` (`mock` or `razorpay`)<br>`<RAZORPAY_KEY_ID>`<br>`<RAZORPAY_KEY_SECRET>`<br>`<RAZORPAY_WEBHOOK_SECRET>` |

---

## N. Error Handling and Reliability

### Implemented Mechanisms

- **DTO Request Validation:** `CreateAccountRequest`, `TransactionRequest`, and `CreatePaymentRequest` use Jakarta Bean Validation (`@NotBlank`, `@Email`, `@NotNull`, `@Positive`) triggered by `@Valid` in controllers.
- **Controller Advice:** `account-service` implements `GlobalExceptionHandler` for `MethodArgumentNotValidException`. Other services rely on Spring Boot's default exception handling (`PaymentGatewayException` extends `RuntimeException`).
- **Kafka Consumer Error Isolation:** All `@KafkaListener` methods wrap processing in `try/catch` blocks that log errors without rethrowing, preventing poison-pill messages from blocking consumer partitions (at the cost of dropping failed messages).
- **Compensating Refunds:** `transaction-service` implements a Saga-style refund (`compensateTransaction`) that credits back the sender's balance via OpenFeign and emits `transaction.refunded` when OTP verification expires or fails.

### Reliability Gaps & Test Coverage

- **No `@Transactional` Boundaries:** Service methods (`transfer`, `deductBalance`, `creditBalance`, `verifyOtp`) do not declare `@Transactional`, and no pessimistic/optimistic locking (`@Version`) guards concurrent balance updates.
- **No Retries, Circuit Breakers, or Dead-Letter Queues:** OpenFeign calls have no Resilience4j circuit breaker/retry configuration, and Kafka consumers have no retry topics or DLQ.
- **No Event Idempotency:** Consumers do not track processed event IDs (only `TransactionEventConsumer.consumeVerificationRequired` and `TransactionService.processCleanResult` guard on `status == PROCESSING`).
- **No Webhook Signature Verification:** `PaymentController.handleWebhook` does not validate `X-Razorpay-Signature` against `razorpay.webhook-secret`.
- **Test Coverage:** Each module contains only the generated `@SpringBootTest` `contextLoads()` test; there are currently no unit, slice, or integration tests covering business rules, Kafka flows, or Redis operations.

## O. Engineering Decisions and Technical Challenges

- **Synchronous Deduction + Asynchronous Fraud Verification:** Deducting the sender's balance synchronously at transfer initiation prevents double-spending while `PROCESSING` transactions await asynchronous fraud checks. The trade-off is requiring explicit compensating credit calls (`compensateTransaction`) whenever verification fails or expires, and exposing a window where an account's balance is debited before `COMPLETED` status is reached.
- **Schema-less Map Deserialization in Kafka:** Disabling Spring Kafka type headers (`spring.json.use.type.headers=false`) and deserializing to `HashMap` eliminates shared event-library coupling between Maven projects, at the trade-off of losing compile-time payload contract checks (evidenced by key-name mismatches across services).
- **Redis for Real-Time Risk State:** Using Redis atomic `INCR` + `EXPIRE` provides O(1) velocity checks without querying `transaction_db` across services, while storing an incremental rolling average trades exact historical window precision for constant-memory lookups.
- **Strategy Pattern for Payment Providers:** Decoupling `PaymentService` from `RazorpayClient` via `PaymentGateway` and `@ConditionalOnProperty` allows local development and webhook testing with `MockGateway` without external API credentials.
- **Centralized ELK Logging:** Writing service logs to a shared host `./logs` directory tailed by Filebeat keeps logging dependencies out of application POMs while aggregating multi-service traces into Elasticsearch/Kibana.

---

## P. Future Improvements

The following items are **not implemented** in the current codebase and represent planned engineering work:

- **Payload & Configuration Alignment:** Add `receiverAccountNumber` to `TransactionCompletedEvent`, align `acccountNumber`/`razorPaymentId`/`currrency` payload keys and `consumeOtpGenerated` format arguments, fix Feign `account.service.url` scheme (`http://`) and `@PathVariable` binding, and align `payment-service` MySQL port (`3306`).
- **Security & Authentication:** Add Spring Security with OAuth2/JWT validation at `api-gateway` and role-based access control on internal account/deduct/credit endpoints, plus Razorpay HMAC-SHA256 webhook signature verification.
- **Transactional Outbox & Idempotency:** Adopt the Transactional Outbox pattern (or Debezium CDC) for atomic DB-write + Kafka-publish guarantees, add `@Transactional` with optimistic locking (`@Version`) on `Account` balances, and implement idempotency keys on `/transfer` and Kafka consumers.
- **Resilience & Observability:** Enable the Redis `RequestRateLimiter` on WebFlux gateway routes, add Resilience4j circuit breakers/retries on OpenFeign clients, configure Kafka dead-letter topics, integrate `JavaMailSender` in `notification-service`, and add Logstash Grok filters, Prometheus/Grafana metrics, and distributed tracing (`traceId`/`spanId`).
- **Automated Test Suite:** Implement unit tests (Mockito), WebMvc/JPA slice tests, and Testcontainers-based integration tests (MySQL, Redis, Kafka) beyond the existing `contextLoads()` stubs.
