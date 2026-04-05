# Microservices with Spring Boot + Apache Kafka

Two independent Spring Boot services communicating **asynchronously** via Kafka.
100% free, runs entirely on your local machine.

---

## What's inside

```
microservices-kafka/
├── docker-compose.yml           ← starts Kafka + Zookeeper + Kafka UI (free)
├── order-service/               ← Service A  (port 8081)
│   └── src/main/java/com/example/orderservice/
│       ├── controller/          ← REST endpoint (receives HTTP requests)
│       ├── service/             ← business logic
│       ├── producer/            ← publishes events to Kafka
│       ├── model/               ← Order entity + OrderStatus enum
│       ├── dto/                 ← OrderRequest + OrderResponse
│       ├── event/               ← OrderPlacedEvent (the Kafka message)
│       ├── repository/          ← Spring Data JPA (H2 database)
│       └── config/              ← KafkaTopicConfig + KafkaProducerConfig
└── notification-service/        ← Service B  (port 8082)
    └── src/main/java/com/example/notificationservice/
        ├── consumer/            ← @KafkaListener (receives events from Kafka)
        ├── service/             ← NotificationService + EmailService
        ├── event/               ← OrderPlacedEvent (same contract, separate copy)
        └── config/              ← KafkaConsumerConfig
```

---

## The full flow

```
Client
  │
  │  POST /api/orders
  ▼
OrderController          (order-service :8081)
  │
  │  validates input
  ▼
OrderService
  │
  ├─── saves Order → H2 database (gets a UUID)
  │
  └─── publishes OrderPlacedEvent → Kafka "order-placed-topic"
         │
         │   HTTP 200 returned to client HERE (async — client doesn't wait)
         │
         ▼
     Kafka Broker (localhost:9092)
         │
         │   independently, moments later...
         ▼
     OrderEventConsumer   (notification-service :8082)
         │
         ▼
     NotificationService
         │
         ▼
     EmailService         (logs the confirmation email)
```

---

## Local setup — step by step

### Prerequisites
- Java 17+ → `java -version`
- Maven    → `mvn -version` (or use `./mvnw` wrapper)
- Docker   → `docker -version`

### Step 1 — Start Kafka (free, local, Docker-based)

```bash
docker compose up -d
```

Verify all containers are healthy:
```bash
docker compose ps
# zookeeper   Up
# kafka       Up
# kafka-ui    Up
```

Open the visual dashboard: http://localhost:8090

### Step 2 — Start Order Service

Open a terminal in the `order-service/` folder:

```bash
cd order-service
./mvnw spring-boot:run
```

Wait for: `Started OrderServiceApplication on port 8081`

### Step 3 — Start Notification Service

Open a SECOND terminal in the `notification-service/` folder:

```bash
cd notification-service
./mvnw spring-boot:run
```

Wait for: `Started NotificationServiceApplication on port 8082`

Both services run at the same time in separate terminals.

---

## Try it out

### Place an order

```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "Alice Johnson",
    "customerEmail": "alice@example.com",
    "productName": "MacBook Pro",
    "quantity": 1,
    "pricePerUnit": 1999.99
  }'
```

Expected response (201 Created):
```json
{
  "orderId": "a3f1c2d4-...",
  "customerName": "Alice Johnson",
  "productName": "MacBook Pro",
  "totalAmount": 1999.99,
  "status": "CONFIRMED",
  "message": "Order placed successfully! Confirmation email will be sent shortly."
}
```

Immediately check the **notification-service terminal** — you should see:
```
Received event from Kafka
  Topic     : order-placed-topic
  Partition : 1
  Offset    : 0
  OrderId   : a3f1c2d4-...
==================================================
           ORDER CONFIRMATION EMAIL
==================================================
  TO      : alice@example.com
  SUBJECT : Order Confirmed - #a3f1c2d4-...
  Dear Alice Johnson,
  Your order has been successfully placed!
  ...
==================================================
```

### Other endpoints

```bash
# Get all orders
curl http://localhost:8081/api/orders

# Get one order by ID (replace with your UUID)
curl http://localhost:8081/api/orders/a3f1c2d4-...

# Get orders by customer email
curl http://localhost:8081/api/orders/customer/alice@example.com
```

### View the H2 database

Open http://localhost:8081/h2-console

| Field    | Value                     |
|----------|---------------------------|
| JDBC URL | `jdbc:h2:mem:orderdb`     |
| Username | `sa`                      |
| Password | `password`                |

Then run:
```sql
SELECT * FROM ORDERS;
```

### View Kafka topics and messages

Open http://localhost:8090 → Topics → `order-placed-topic` → Messages

You'll see the raw JSON of every event published.

---

## Validation in action

Try sending a bad request:
```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "",
    "customerEmail": "not-an-email",
    "quantity": 0
  }'
```

You'll get a `400 Bad Request` automatically — no code needed, just the annotations
in `OrderRequest.java`.

---

## Understanding consumer groups

This project uses `group-id: notification-group`.

Run multiple instances of notification-service on different ports to see
Kafka distribute partitions across them. Each message is processed by only
one instance — no duplicate emails.

---

## How to stop everything

```bash
# Stop the Spring Boot apps: Ctrl+C in each terminal

# Stop and remove Docker containers
docker compose down
```

To also wipe all Kafka data (start fresh):
```bash
docker compose down -v
```

---

## What to build next

| Feature | How |
|---|---|
| Real emails | Add `spring-boot-starter-mail`, configure `spring.mail.*` |
| Persistent DB | Swap H2 for `mysql` or `postgres` in `pom.xml` + `application.yml` |
| Retry on failure | Add `@RetryableTopic` on the `@KafkaListener` |
| Dead letter queue | Use `@DltHandler` to catch messages that fail after retries |
| Multiple consumers | Add an Analytics Service on the same topic with a new `group-id` |
