# Order & Notification Microservices
### Event-Driven Architecture · Spring Boot 3.2 · Apache Kafka · Java 17

> Two independently deployable services communicating asynchronously via Kafka.
> The Order Service accepts and persists orders. The Notification Service reacts
> to order events and dispatches confirmation emails — with zero direct coupling
> between them.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture Overview](#2-architecture-overview)
3. [Architectural Decisions (ADRs)](#3-architectural-decisions-adrs)
4. [System Flow Diagrams](#4-system-flow-diagrams)
5. [Project Structure](#5-project-structure)
6. [Technology Stack](#6-technology-stack)
7. [Prerequisites](#7-prerequisites)
8. [Running the Project](#8-running-the-project)
9. [API Reference](#9-api-reference)
10. [Kafka Design](#10-kafka-design)
11. [Database Schema](#11-database-schema)
12. [Configuration Reference](#12-configuration-reference)
13. [Testing the System](#13-testing-the-system)
14. [Observability & Monitoring](#14-observability--monitoring)
15. [Known Limitations & Production Gaps](#15-known-limitations--production-gaps)
16. [Roadmap](#16-roadmap)

---

## 1. Project Overview

This project demonstrates a foundational **event-driven microservices pattern**
using Spring Boot and Apache Kafka. It is intentionally scoped to two services
to keep the learning surface focused, while applying the same architectural
principles used in large-scale production systems.

### What it does

| User action | System behaviour |
|---|---|
| `POST /api/orders` | Order is validated, persisted, and an event is published to Kafka |
| Kafka event fires | Notification Service independently receives it and sends a confirmation email |
| `GET /api/orders` | Returns all persisted orders from the H2 database |

### What makes this production-shaped

- Services are **completely decoupled** — neither knows the other exists at runtime
- Kafka events are **versioned contracts** — separate from the DB schema
- Consumer uses **ErrorHandlingDeserializer** — bad messages do not block partitions
- Producer uses **acks=all** — messages are not lost on broker restarts
- Validation is declared at the DTO layer — not scattered in business logic
- All config is **externalised** to application.yml — no hardcoded values in code

---

## 2. Architecture Overview

```
+-------------------------------------------------------------------------+
|                          LOCAL ENVIRONMENT                               |
|                                                                          |
|  +----------+    HTTP     +------------------------------------------+  |
|  |          |  POST /api  |           ORDER SERVICE  :8081           |  |
|  |  Client  |------------>|                                          |  |
|  | (curl /  |             |  OrderController                         |  |
|  | Postman) |             |       |                                  |  |
|  |          |             |       v                                  |  |
|  |          |<------------|  OrderService ---- H2 Database           |  |
|  |          |  201 Created|       |            (in-memory)           |  |
|  +----------+             |       v                                  |  |
|                           |  OrderEventProducer                      |  |
|                           |       |                                  |  |
|                           +-------+----------------------------------+  |
|                                   | publish(OrderPlacedEvent)            |
|                                   v                                      |
|                    +------------------------------+                      |
|                    |      KAFKA BROKER  :9092     |                      |
|                    |                              |                      |
|                    |  Topic: order-placed-topic   |                      |
|                    |  Partitions: 3               |                      |
|                    |  Retention: 7 days           |                      |
|                    +------------------------------+                      |
|                                   | consume(OrderPlacedEvent)            |
|                    +--------------v-----------------------------------+  |
|                    |       NOTIFICATION SERVICE  :8082               |  |
|                    |                                                  |  |
|                    |  OrderEventConsumer (@KafkaListener)             |  |
|                    |       |                                          |  |
|                    |       v                                          |  |
|                    |  NotificationService                             |  |
|                    |       |                                          |  |
|                    |       v                                          |  |
|                    |  EmailService  --> [logs simulated email]        |  |
|                    +--------------------------------------------------+  |
|                                                                          |
|  +------------------------+                                             |
|  |  KAFKA UI  :8090       |  <- visual dashboard, browse topics & msgs  |
|  +------------------------+                                             |
|  +------------------------+                                             |
|  |  H2 CONSOLE  :8081     |  <- browse orders table in browser          |
|  |  /h2-console           |                                             |
|  +------------------------+                                             |
+-------------------------------------------------------------------------+
```

### Service responsibilities

| Service | Port | Owns | Publishes | Consumes |
|---|---|---|---|---|
| order-service | 8081 | orders table (H2) | order-placed-topic | nothing |
| notification-service | 8082 | nothing | nothing | order-placed-topic |

---

## 3. Architectural Decisions (ADRs)

Architecture Decision Records document WHY something was built the way it was.
These are the decisions a tech lead or senior engineer would ask about in a review.

---

### ADR-001: Asynchronous communication via Kafka

**Status:** Accepted

**Context:**
The Order Service needs to trigger a notification when an order is placed.
Two options exist: synchronous (direct HTTP call) or asynchronous (message broker).

**Decision:**
Use Kafka as the communication channel. Order Service publishes an event.
Notification Service consumes it independently.

**Consequences:**

| Concern | Synchronous REST | Asynchronous Kafka |
|---|---|---|
| Notification Service down | Order fails | Order succeeds, event replayed later |
| Notification Service slow | Order API slows | No impact on order response time |
| Adding a third consumer | Must modify Order Service | Zero changes to Order Service |
| Debugging | Easy, one call chain | Harder, distributed trace needed |
| Complexity | Low | Medium |

**Why Kafka over RabbitMQ:**
Kafka retains messages for a configurable period (default 7 days). This means
replaying missed events is trivial — restart the consumer and it catches up
from the last committed offset. RabbitMQ deletes messages once consumed.

---

### ADR-002: Each service owns its own database

**Status:** Accepted

**Context:**
Should both services share one database, or should each own a separate schema?

**Decision:**
Each service has its own database. Order Service uses H2. Notification Service
has no database at all — it is stateless.

**Consequences:**
- Services can be deployed, scaled, and upgraded independently
- A schema migration in Order Service cannot break Notification Service
- No shared connection pool contention under load
- Cross-service queries are impossible — must go through events or APIs

**Why not shared DB:**
Shared databases are the most common cause of accidental coupling in microservices.
If both services read/write the same table, you cannot change that table's schema
without coordinating both deployments simultaneously.

---

### ADR-003: OrderPlacedEvent is a separate class from the Order entity

**Status:** Accepted

**Context:**
Should the Kafka message just be the serialized Order JPA entity?

**Decision:**
A dedicated OrderPlacedEvent class is published to Kafka, not the Order entity.

**Rationale:**

```
Order (entity)              OrderPlacedEvent (event)
---------------------       --------------------------
Mapped to DB table          Mapped to Kafka message schema
Has JPA annotations         Plain POJO, no framework coupling
Can change DB columns       Is a versioned public contract
Has internal fields         Contains only what consumers need
```

If Notification Service consumed the Order entity directly, adding a new
DB column would require redeploying Notification Service even if it does not
use that column. The event class breaks that dependency.

---

### ADR-004: Partition key is the orderId

**Status:** Accepted

**Context:**
Kafka uses the message key to decide which partition a message goes to.
What should the key be?

**Decision:**
Use orderId as the partition key via kafkaTemplate.send(topic, orderId, event).

**Consequences:**
- All events for the same orderId always land on the same partition
- Events for the same order are processed in the order they were produced
- Partition distribution is based on hash(orderId) % numPartitions

If the key were null, Kafka would round-robin across partitions. That would mean
two events for the same order could be consumed out of order by different threads.

---

### ADR-005: 3 partitions on the topic

**Status:** Accepted

**Context:**
How many partitions should order-placed-topic have?

**Decision:**
3 partitions. The consumer factory is configured with concurrency(3).

**Consequences:**
- Up to 3 consumer threads can read in parallel
- Maximum parallelism = min(partitions, consumer instances x concurrency)
- Partition count cannot be decreased after creation

**Rule of thumb for production:**
partitions = target throughput / throughput per partition.
For a service expecting 10,000 orders/sec with each partition handling ~3,000/sec,
you would want ~4 partitions.

---

### ADR-006: H2 in-memory database for Order Service

**Status:** Accepted for development

**Context:**
What database should the Order Service use locally?

**Decision:**
H2 in-memory database. Tables are created on startup and dropped on shutdown.

**Rationale:**
- Zero installation, no Docker container needed for the DB
- H2 Console gives a browser UI for inspection
- Spring Boot auto-configures it with the right dependencies on the classpath
- ddl-auto create-drop means the schema is always in sync with the entity

**Production replacement:**
Swap h2 dependency for postgresql, update the JDBC URL, and change
ddl-auto to validate. Use Flyway or Liquibase for schema migrations.

---

### ADR-007: ErrorHandlingDeserializer wraps JsonDeserializer on the consumer

**Status:** Accepted

**Context:**
What happens if a malformed JSON message lands on the topic?

**Decision:**
Wrap JsonDeserializer with ErrorHandlingDeserializer in KafkaConsumerConfig.

**What happens WITHOUT it:**
```
1. Bad JSON arrives at partition 1, offset 42
2. JsonDeserializer throws SerializationException
3. Consumer thread crashes
4. Spring retries the same message, same crash
5. Partition 1 is permanently blocked at offset 42
6. All subsequent orders on partition 1 are never processed
```

**What happens WITH it:**
```
1. Bad JSON arrives at partition 1, offset 42
2. ErrorHandlingDeserializer catches the exception
3. Sets record.value() to null
4. Consumer method logs the error, skips, commits offset
5. Consumer moves to offset 43, processing continues
```

---

## 4. System Flow Diagrams

### 4.1 Happy path — order placed successfully

```
Client       Controller    Service      H2 DB    Producer    Kafka    Consumer    Email
  |               |            |           |          |          |         |         |
  | POST /orders  |            |           |          |          |         |         |
  |-------------->|            |           |          |          |         |         |
  |               | placeOrder |           |          |          |         |         |
  |               |----------->|           |          |          |         |         |
  |               |            | save()    |          |          |         |         |
  |               |            |---------->|          |          |         |         |
  |               |            | Order{id} |          |          |         |         |
  |               |            |<----------|          |          |         |         |
  |               |            | publish() |          |          |         |         |
  |               |            |-----------|--------->|          |         |         |
  |               |            |           |          | send msg |         |         |
  |               |            |           |          |--------->|         |         |
  |               | Response   |           |          |          |         |         |
  |               |<-----------|           |          |          |         |         |
  | 201 Created   |            |           |          |          |         |         |
  |<--------------|            |           |          |          |         |         |
  |                                                              |         |         |
  | ========= CLIENT HAS RESPONSE. BELOW HAPPENS INDEPENDENTLY ========== |         |
  |                                                              |         |         |
  |                                                              | poll()  |         |
  |                                                              |-------->|         |
  |                                                              | Event   |         |
  |                                                              |-------->|         |
  |                                                              |         | process |
  |                                                              |         |-------->|
  |                                                              |         |  email  |
  |                                                              |         |  logged |
```

### 4.2 Notification Service is down — order still succeeds

```
Client        OrderService    H2 DB      Kafka      NotificationSvc
  |                |            |           |             [DOWN]
  |  POST /orders  |            |           |
  |--------------->|            |           |
  |                | save()     |           |
  |                |----------->|           |
  |                | Order{id}  |           |
  |                |<-----------|           |
  |                | publish    |           |
  |                |----------------------->|  stored OK
  |   201 Created  |            |           |
  |<---------------|            |           |
  |                |            |           |
  |                             |           |    [restarts later]
  |                             |           |<-------------------
  |                             |           |
  |                             |           | replays from last offset
  |                             |           |--------------------->
  |                             |           |   all missed events delivered
```

**Key insight:** The client received 201 Created regardless. When Notification
Service restarts, it reads auto-offset-reset: earliest and replays all
unprocessed messages from its last committed offset. No orders are lost.

### 4.3 Consumer group partition assignment

```
order-placed-topic
+---------------------------------------------------+
|  Partition 0   |   Partition 1   |  Partition 2   |
|  msgs 0..N     |   msgs 0..N     |  msgs 0..N     |
+--------+-------+---------+-------+-------+--------+
         |                 |               |
         v                 v               v
  +-----------+     +-----------+     +-----------+
  | Consumer  |     | Consumer  |     | Consumer  |
  | Thread 1  |     | Thread 2  |     | Thread 3  |
  |           |     |           |     |           |
  | group-id: |     | group-id: |     | group-id: |
  | notif-grp |     | notif-grp |     | notif-grp |
  +-----------+     +-----------+     +-----------+

  All three threads are inside the SAME notification-service process.
  Each message is delivered to EXACTLY ONE thread.
  = no duplicate emails, maximum throughput.
```

### 4.4 What would fan-out look like (future state)

```
order-placed-topic
         |
         |----------------------------------------+
         |                    |                   |
         v                    v                   v
  notification-group   analytics-group       audit-group
  (this service)       (future service)    (future service)
         |                    |                   |
         v                    v                   v
    send email          record metrics        write audit log

  Same topic, three independent consumer groups.
  Each group gets every message. Zero changes to Order Service.
  This is the fan-out / pub-sub pattern.
```

---

## 5. Project Structure

```
microservices-kafka/
|
+-- docker-compose.yml                   <- Kafka + Zookeeper + Kafka UI
+-- README.md
|
+-- order-service/                       -- SERVICE A --
|   +-- pom.xml
|   +-- src/main/
|       +-- resources/
|       |   +-- application.yml
|       +-- java/com/example/orderservice/
|           +-- OrderServiceApplication.java
|           +-- controller/
|           |   +-- OrderController.java       <- REST endpoints
|           +-- service/
|           |   +-- OrderService.java          <- business logic
|           +-- producer/
|           |   +-- OrderEventProducer.java    <- publishes to Kafka
|           +-- model/
|           |   +-- Order.java                 <- JPA entity
|           |   +-- OrderStatus.java           <- enum
|           +-- dto/
|           |   +-- OrderRequest.java          <- inbound API contract
|           |   +-- OrderResponse.java         <- outbound API contract
|           +-- event/
|           |   +-- OrderPlacedEvent.java      <- Kafka message payload
|           +-- repository/
|           |   +-- OrderRepository.java       <- Spring Data JPA
|           +-- config/
|               +-- KafkaTopicConfig.java      <- creates topic on startup
|               +-- KafkaProducerConfig.java   <- KafkaTemplate bean
|
+-- notification-service/                -- SERVICE B --
    +-- pom.xml
    +-- src/main/
        +-- resources/
        |   +-- application.yml
        +-- java/com/example/notificationservice/
            +-- NotificationServiceApplication.java
            +-- consumer/
            |   +-- OrderEventConsumer.java    <- @KafkaListener
            +-- service/
            |   +-- NotificationService.java   <- orchestrates notifications
            |   +-- EmailService.java          <- sends the email
            +-- event/
            |   +-- OrderPlacedEvent.java      <- must match order-service
            +-- config/
                +-- KafkaConsumerConfig.java   <- consumer factory
```

### Layer responsibilities

```
Controller  -> HTTP boundary. Validates input. Returns HTTP status codes.
Service     -> Business logic. Owns transactions. Orchestrates components.
Producer    -> Kafka outbound boundary. Serialises and sends events.
Consumer    -> Kafka inbound boundary. Deserialises and delegates to service.
Repository  -> Database boundary. Translates between entities and SQL.
Config      -> Infrastructure wiring only. No business logic.
Model       -> Database representation. JPA annotations live here only.
DTO         -> API representation. Validation annotations live here only.
Event       -> Kafka message contract. Stable and independently versioned.
```

---

## 6. Technology Stack

| Layer | Technology | Version | Why |
|---|---|---|---|
| Language | Java | 17 LTS | Current LTS with modern language features |
| Framework | Spring Boot | 3.2.0 | Auto-configuration, production-ready defaults |
| Messaging | Apache Kafka | 7.5.0 (Confluent) | Durable, replayable, high-throughput events |
| Persistence | Spring Data JPA | via Boot BOM | Zero-boilerplate repository pattern |
| Database | H2 in-memory | via Boot BOM | Zero-install local development database |
| Serialisation | Jackson JsonSerializer | via Boot BOM | Standard Kafka JSON serialisation |
| Validation | Jakarta Validation | via Boot BOM | Declarative input validation |
| Boilerplate | Lombok | 1.18.x | Eliminates getters, setters, builders |
| Container runtime | Docker + Compose | any recent | Reproducible local Kafka setup |
| Kafka dashboard | kafka-ui by Provectus | latest | Free browser UI for topics and messages |

---

## 7. Prerequisites

Check each before starting:

```bash
# Java 17 or later
java -version
# Expected: openjdk 17.x.x or higher

# Maven (or use ./mvnw wrapper bundled with the project, no install needed)
mvn -version
# Expected: Apache Maven 3.x.x

# Docker Desktop (or Docker Engine + Compose plugin)
docker --version
# Expected: Docker version 24.x or higher

docker compose version
# Expected: Docker Compose version v2.x
```

No Kafka installation needed — Docker handles it.
No database installation needed — H2 runs in-process.

---

## 8. Running the Project

### Step 1 — Start the infrastructure

```bash
# From the project root (where docker-compose.yml lives)
docker compose up -d
```

This starts three containers:

| Container | Port | Role |
|---|---|---|
| zookeeper | 2181 | Kafka coordination layer |
| kafka | 9092 | The message broker |
| kafka-ui | 8090 | Visual dashboard |

Verify all containers are healthy:

```bash
docker compose ps
```

Expected output:
```
NAME          IMAGE                           STATUS
kafka         confluentinc/cp-kafka:7.5.0     Up (healthy)
kafka-ui      provectuslabs/kafka-ui:latest   Up
zookeeper     confluentinc/cp-zookeeper:7.5.0 Up (healthy)
```

If Kafka is not healthy after 30 seconds, check the logs:
```bash
docker compose logs kafka
```

The most common cause is port 9092 already being in use on your machine.
Find what is using it: lsof -i :9092 (macOS/Linux) or netstat -ano | findstr 9092 (Windows).

---

### Step 2 — Start Order Service

Open Terminal 1:

```bash
cd order-service
./mvnw spring-boot:run
```

Wait for:
```
Started OrderServiceApplication in X.XXX seconds
```

Verify it is up:
```bash
curl http://localhost:8081/api/orders
# Expected: []
```

---

### Step 3 — Start Notification Service

Open Terminal 2:

```bash
cd notification-service
./mvnw spring-boot:run
```

Wait for:
```
Started NotificationServiceApplication in X.XXX seconds
[Consumer] Subscribed to topic(s): order-placed-topic
[Consumer] Successfully joined group with generation 1
```

---

### Step 4 — Place an order

Open Terminal 3:

```bash
curl -s -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "Alice Johnson",
    "customerEmail": "alice@example.com",
    "productName": "MacBook Pro 16-inch",
    "quantity": 1,
    "pricePerUnit": 2499.99
  }'
```

Expected response (201 Created):
```json
{
  "orderId": "3f2a1b4c-8e9d-4f7a-b2c1-1a2b3c4d5e6f",
  "customerName": "Alice Johnson",
  "customerEmail": "alice@example.com",
  "productName": "MacBook Pro 16-inch",
  "quantity": 1,
  "totalAmount": 2499.99,
  "status": "CONFIRMED",
  "placedAt": "2024-01-15T14:32:10.123456",
  "message": "Order placed successfully! Confirmation email will be sent shortly."
}
```

Switch to Terminal 2. You should see:
```
Received event from Kafka
  Topic     : order-placed-topic
  Partition : 1
  Offset    : 0
  OrderId   : 3f2a1b4c-...
==================================================
           ORDER CONFIRMATION EMAIL
==================================================
  TO      : alice@example.com
  SUBJECT : Order Confirmed - #3f2a1b4c-...
  Dear Alice Johnson,
  Your order has been successfully placed!
  Product : MacBook Pro 16-inch
  Total   : $2499.99
==================================================
```

---

### Step 5 — Explore the dashboards

**Kafka UI:**
```
http://localhost:8090
Topics -> order-placed-topic -> Messages
```

**H2 Console:**
```
http://localhost:8081/h2-console
JDBC URL  : jdbc:h2:mem:orderdb
Username  : sa
Password  : password
```

Run this query to see your orders:
```sql
SELECT id, customer_name, product_name, total_amount, status, placed_at
FROM orders
ORDER BY placed_at DESC;
```

---

### Stopping everything

```bash
# Ctrl+C in Terminal 1 and Terminal 2

# Stop containers, keep Kafka data
docker compose down

# Stop containers, wipe all data (clean slate)
docker compose down -v
```

---

## 9. API Reference

### Base URL: http://localhost:8081

---

#### POST /api/orders — Place a new order

Request body:
```json
{
  "customerName": "Alice Johnson",
  "customerEmail": "alice@example.com",
  "productName": "MacBook Pro 16-inch",
  "quantity": 1,
  "pricePerUnit": 2499.99
}
```

| Field | Type | Required | Constraints |
|---|---|---|---|
| customerName | String | Yes | Not blank |
| customerEmail | String | Yes | Valid email format |
| productName | String | Yes | Not blank |
| quantity | Integer | Yes | Min 1, Max 100 |
| pricePerUnit | Double | Yes | Min 0.01 |

Response 201 Created:
```json
{
  "orderId": "uuid",
  "customerName": "Alice Johnson",
  "customerEmail": "alice@example.com",
  "productName": "MacBook Pro 16-inch",
  "quantity": 1,
  "totalAmount": 2499.99,
  "status": "CONFIRMED",
  "placedAt": "2024-01-15T14:32:10",
  "message": "Order placed successfully! Confirmation email will be sent shortly."
}
```

Response 400 Bad Request (validation failure):
```json
{
  "errors": [
    "customerEmail: Must be a valid email address",
    "quantity: Quantity must be at least 1"
  ]
}
```

---

#### GET /api/orders — List all orders

```bash
curl http://localhost:8081/api/orders
```

Response 200 OK — array of order objects.

---

#### GET /api/orders/{orderId} — Get order by ID

```bash
curl http://localhost:8081/api/orders/3f2a1b4c-8e9d-4f7a-b2c1-1a2b3c4d5e6f
```

Response 200 OK — single order object.

---

#### GET /api/orders/customer/{email} — Get orders by email

```bash
curl "http://localhost:8081/api/orders/customer/alice@example.com"
```

Response 200 OK — array of order objects for that email.

---

### Notification Service — http://localhost:8082

The Notification Service has NO REST endpoints. It is purely event-driven.
All observable output appears in its console logs.

---

## 10. Kafka Design

### Topic: order-placed-topic

| Property | Value | Reason |
|---|---|---|
| Partitions | 3 | Allows 3 parallel consumers |
| Replication factor | 1 | Local dev only, use 3 in production |
| Retention | 7 days (default) | Messages survive consumer downtime |
| Cleanup policy | delete (default) | Old messages removed after retention |
| Key | orderId (UUID) | Ensures ordering per order |
| Value | JSON (OrderPlacedEvent) | Human-readable, schema flexible |

### Message schema

Key: orderId as a plain String

Value:
```json
{
  "orderId": "3f2a1b4c-8e9d-4f7a-b2c1-1a2b3c4d5e6f",
  "customerName": "Alice Johnson",
  "customerEmail": "alice@example.com",
  "productName": "MacBook Pro 16-inch",
  "quantity": 1,
  "totalAmount": 2499.99,
  "status": "CONFIRMED",
  "placedAt": "2024-01-15T14:32:10.123456"
}
```

### Consumer group

```
Group ID    : notification-group
Concurrency : 3 (one thread per partition)
Offset reset: earliest (replay from beginning on first start)
```

---

## 11. Database Schema

### Order Service — H2 in-memory

```sql
CREATE TABLE orders (
    id             VARCHAR(36)    PRIMARY KEY,
    customer_name  VARCHAR(255)   NOT NULL,
    customer_email VARCHAR(255)   NOT NULL,
    product_name   VARCHAR(255)   NOT NULL,
    quantity       INTEGER        NOT NULL,
    total_amount   DOUBLE         NOT NULL,
    status         VARCHAR(20)    NOT NULL,
    placed_at      TIMESTAMP      NOT NULL
);
```

This DDL is auto-generated by Hibernate from Order.java.
ddl-auto: create-drop recreates it fresh on every startup.

H2 Console: http://localhost:8081/h2-console
JDBC URL: jdbc:h2:mem:orderdb | Username: sa | Password: password

Useful queries:
```sql
SELECT * FROM orders ORDER BY placed_at DESC;
SELECT status, COUNT(*) AS total FROM orders GROUP BY status;
```

---

## 12. Configuration Reference

### Order Service

```yaml
server.port: 8081
spring.datasource.url: jdbc:h2:mem:orderdb
spring.jpa.hibernate.ddl-auto: create-drop
spring.jpa.show-sql: true
spring.kafka.bootstrap-servers: localhost:9092
spring.kafka.producer.acks: all
spring.kafka.producer.retries: 3
kafka.topic.order-placed: order-placed-topic
```

### Notification Service

```yaml
server.port: 8082
spring.kafka.bootstrap-servers: localhost:9092
spring.kafka.consumer.group-id: notification-group
spring.kafka.consumer.auto-offset-reset: earliest
kafka.topic.order-placed: order-placed-topic
```

### Environment variable overrides

Spring binds environment variables automatically. Use these to override
without editing the YAML files:

```bash
# Point both services to a remote Kafka
export SPRING_KAFKA_BOOTSTRAP_SERVERS=remote-host:9092

# Run order-service on a different port
export SERVER_PORT=9001
./mvnw spring-boot:run
```

---

## 13. Testing the System

### Scenario 1 — Valid order end-to-end

```bash
curl -s -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "Bob Smith",
    "customerEmail": "bob@example.com",
    "productName": "Sony WH-1000XM5",
    "quantity": 2,
    "pricePerUnit": 349.99
  }'
```

Expect 201 Created. Check notification-service logs for the email output.
Check Kafka UI for the event. Check H2 Console for the saved row.

---

### Scenario 2 — Validation failure

```bash
curl -s -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "",
    "customerEmail": "not-an-email",
    "quantity": 0
  }'
```

Expect 400 Bad Request with a list of validation errors.
Confirm NO Kafka event was published (nothing appears in notification-service logs).

---

### Scenario 3 — Multiple orders, observe partition distribution

```bash
for i in 1 2 3 4 5 6; do
  curl -s -X POST http://localhost:8081/api/orders \
    -H "Content-Type: application/json" \
    -d "{
      \"customerName\": \"Customer $i\",
      \"customerEmail\": \"customer$i@example.com\",
      \"productName\": \"Product $i\",
      \"quantity\": $i,
      \"pricePerUnit\": 99.99
    }" > /dev/null
  echo "Placed order $i"
done
```

Open Kafka UI -> Topics -> order-placed-topic -> Messages.
Observe how the 6 orders are spread across partitions 0, 1, and 2.

---

### Scenario 4 — Notification Service resilience (replay test)

```bash
# Step 1: Stop notification-service (Ctrl+C in Terminal 2)

# Step 2: Place 3 orders — all return 201 Created
for i in 1 2 3; do
  curl -s -X POST http://localhost:8081/api/orders \
    -H "Content-Type: application/json" \
    -d "{
      \"customerName\": \"Replay Test $i\",
      \"customerEmail\": \"replay$i@example.com\",
      \"productName\": \"Test Product\",
      \"quantity\": 1,
      \"pricePerUnit\": 10.00
    }" > /dev/null
  echo "Order $i placed while consumer was down"
done

# Step 3: Restart notification-service
cd notification-service && ./mvnw spring-boot:run
```

Watch all 3 missed events replay automatically in the logs.
The consumer picks up from where it left off using its committed offset.

---

### Scenario 5 — Monitor consumer lag in Kafka UI

```
1. Stop notification-service
2. Place several orders via the API
3. Open http://localhost:8090
4. Navigate to: Consumer Groups -> notification-group
5. Observe the Lag column increasing with each order
6. Restart notification-service
7. Watch the lag drop back to 0 as the consumer catches up
```

---

## 14. Observability & Monitoring

### Log events reference

| Message | Service | What it means |
|---|---|---|
| Order saved to DB with id=... | order | JPA save successful, UUID assigned |
| Publishing OrderPlacedEvent for orderId=... | order | About to send to Kafka |
| Event published successfully partition=X offset=Y | order | Kafka broker confirmed receipt |
| Failed to publish event for orderId=... | order | Kafka send failed after all retries |
| Received event from Kafka Topic=... Partition=X Offset=Y | notification | Consumer polled a message |
| Processing notification for orderId=... | notification | About to dispatch email |
| Notification processed successfully for orderId=... | notification | Email sent |
| Error processing event at partition=X offset=Y | notification | Business logic exception |

### Key things to watch

**In order-service logs:**
- Every order should show "Event published successfully"
- If you see "Failed to publish" — Kafka may be unreachable

**In notification-service logs:**
- Every received event should match an event published by order-service
- The offset number should increment sequentially per partition
- If the same offset appears twice — consumer restarted mid-processing (check for duplicate emails in production)

**In Kafka UI:**
- Consumer group lag should be 0 while notification-service is running
- Rising lag means the consumer is falling behind or is down

---

## 15. Known Limitations & Production Gaps

These are intentional simplifications. A senior engineer would address these before production.

| Gap | Current behaviour | Production solution |
|---|---|---|
| Dual write problem | DB save and Kafka publish are separate operations. If Kafka fails after the DB commit, the event is silently lost. | Outbox Pattern: write the event to an outbox DB table in the same transaction. A separate poller publishes and marks as sent. |
| No dead letter topic | Exceptions in the consumer are caught and logged. Bad messages are skipped. | Configure @RetryableTopic with a DLT. Failed messages park in order-placed-topic.DLT for manual review. |
| H2 in-memory database | Data is wiped on every restart. | Replace with PostgreSQL. Add Flyway for schema migrations. Change ddl-auto to validate. |
| No authentication | The API accepts requests from anyone. | Add Spring Security with JWT or OAuth2. |
| No distributed tracing | Impossible to trace a single order across both services in logs. | Add Micrometer Tracing + Zipkin. Each request gets a traceId that flows from HTTP through Kafka. |
| No health endpoints | No readiness or liveness probes for Kubernetes. | Add spring-boot-starter-actuator. Expose /actuator/health. |
| Shared event class duplicated | OrderPlacedEvent exists in both services. Field drift between copies causes silent null values. | Extract to a shared-events Maven module. Or use Confluent Schema Registry with Avro for schema enforcement. |
| No retry on consumer error | One exception = message skipped. | Add @RetryableTopic(attempts = 3, backoff = @Backoff(delay = 1000)). |
| Single Kafka broker | One broker = single point of failure. | 3 brokers, replication factor 3, min.insync.replicas 2. |
| No API versioning | Breaking changes to /api/orders break all clients. | Version the API: /api/v1/orders. |

---

## 16. Roadmap

Suggested next steps in order of learning value:

**Step 1 — Add Spring Boot Actuator (30 min)**
Add spring-boot-starter-actuator to both pom.xml files.
Access /actuator/health, /actuator/metrics, /actuator/info.
This is the first thing you add before any production deployment.

**Step 2 — Swap H2 for PostgreSQL (1 hour)**
Add a postgres service to docker-compose.yml.
Swap the H2 driver for postgresql in pom.xml.
Update datasource URL and credentials in application.yml.
Change ddl-auto from create-drop to validate.
Add Flyway for controlled schema migrations.

**Step 3 — Add dead letter topic (2 hours)**
Annotate the @KafkaListener method with @RetryableTopic.
Configure retries and backoff intervals.
Handle failed messages in a @DltHandler method.
See failed messages appear in Kafka UI under order-placed-topic.DLT.

**Step 4 — Add a third service — fan-out pattern (2 hours)**
Create analytics-service consuming order-placed-topic with group-id: analytics-group.
It receives every event independently of notification-service.
Zero changes needed to order-service or notification-service.
This demonstrates why event-driven architecture scales.

**Step 5 — Add distributed tracing (3 hours)**
Add micrometer-tracing-bridge-brave and zipkin-reporter-brave to both services.
Add Zipkin to docker-compose.yml.
Open http://localhost:9411 to trace an order from HTTP call to email delivery.
Every log line will carry a traceId linking the two services.

**Step 6 — Implement the Outbox Pattern (half day)**
This solves the dual-write problem (ADR gap above).
Add an outbox table to the Order Service database.
Write the event row inside the same JPA transaction as the Order.
Add a scheduled @Component that polls unprocessed outbox rows and publishes them.
Mark rows as published after successful Kafka send.
Now order + event are atomic — no silent data loss on Kafka failure.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Connection refused on startup | Kafka not ready | Wait 15s, run docker compose ps to check health |
| Consumer not receiving messages | notification-service started before topic existed | Restart notification-service after order-service is up and topic is created |
| ClassNotFoundException for OrderPlacedEvent | Package mismatch in trusted packages config | Confirm TRUSTED_PACKAGES in KafkaConsumerConfig matches your full package name |
| Field is null after deserialization | Field name mismatch between both OrderPlacedEvent copies | Both classes must have identical field names and types |
| Port 9092 already in use | Another Kafka or service on that port | macOS/Linux: lsof -i :9092. Windows: netstat -ano | findstr 9092. Kill the process or change the port. |
| H2 Console shows empty table | App restarted, H2 wiped | Expected behaviour — H2 is in-memory by design. Data does not survive restarts. |
| Consumer lag growing in Kafka UI | notification-service is down or overwhelmed | Check Terminal 2. Restart if needed. Increase concurrency if throughput is the issue. |
| totalAmount is wrong | Wrong formula | totalAmount = quantity x pricePerUnit, calculated in OrderService.placeOrder() |

---

*Built with Spring Boot 3.2 · Apache Kafka 7.5 · Java 17 · Runs entirely on your local machine, completely free*
