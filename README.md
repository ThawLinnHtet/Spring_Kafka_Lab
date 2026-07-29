# Spring Kafka Lab

A Spring Boot project demonstrating common Kafka messaging patterns:

- **Transactional Outbox** — reliable event publishing via an outbox table
- **Retry with Dead Letter Topic (DLT)** — automatic retry with exponential backoff, then dead-lettering
- **Idempotent Consumer** — exactly-once business effect using PostgreSQL `ON CONFLICT DO NOTHING`

## Architecture

```
POST /api/orders
      │
      ▼
  OrderService ──► orders (table)
      │
      ▼
  outbox_entries (table)
      │
      ▼  (OutboxPoller polls every 1s)
      │
      ▼
  Kafka topic: order-created
      │
      ├──► NotificationConsumer  (@RetryableTopic → retry topics → -dlt)
      │
      └──► AnalyticsConsumer  (IdempotentAnalyticsService → processed_events + analytics_projections)
```

## Stack

- Java 17, Spring Boot 4.1, Spring Kafka
- PostgreSQL 16, Flyway
- Testcontainers, EmbeddedKafka

## Quick Start

```bash
# Start infrastructure
docker-compose up -d

# Run the app
mvn spring-boot:run

# Create an order
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cust-001","amount":49.99}'
```

- **pgAdmin**: http://localhost:5050 (admin@example.com / admin)
- **Kafka UI**: http://localhost:8085

## Tests

```bash
mvn test
```

All tests use Testcontainers PostgreSQL and EmbeddedKafka — no external dependencies required.
