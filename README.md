# SmartNotify — Event-Driven Notification Platform

Multi-channel notification engine (Email · SMS · Push) built on Apache Kafka with retry logic, exponential backoff, dead-letter queues, and idempotency keys for at-least-once delivery.

## Architecture

```
Client ──POST──▶ REST API ──▶ Kafka [notifications] ──▶ Consumer ──▶ Channel Dispatcher
                                                               │               │
                                                        on failure      on success
                                                               ▼               ▼
                                                   Kafka [retry]         MySQL (DELIVERED)
                                                               │
                                                        max retries?
                                                               ▼
                                                   Kafka [DLQ] ──▶ MySQL (DEAD_LETTERED)
```

## Stack
- **Java 21** + **Spring Boot 3.2**
- **Apache Kafka** (3 partitions, manual ACK, idempotent producer)
- **MySQL 8** (JPA/Hibernate)
- **Docker + Docker Compose**

## Quick Start

```bash
# 1. Clone & enter project
git clone <repo-url> && cd smart-notify

# 2. Spin up all infrastructure + app
docker-compose up --build

# Services:
#   App:      http://localhost:8080
#   Kafka UI: http://localhost:8090
#   MySQL:    localhost:3306
```

## API Endpoints

### Send a Notification
```http
POST /api/v1/notifications
Content-Type: application/json

{
  "channel": "EMAIL",
  "recipient": "user@example.com",
  "subject": "Welcome to SmartNotify",
  "body": "Hello from SmartNotify!",
  "idempotencyKey": "order-123-welcome"   // optional
}
```

### Get Notification Status
```http
GET /api/v1/notifications/{id}
```

### Dashboard Stats
```http
GET /api/v1/notifications/stats
```

## Key Design Decisions

| Concern | Solution |
|---|---|
| Exactly-once publish | Idempotent Kafka producer (`enable.idempotence=true`) |
| Duplicate suppression | Idempotency key stored in MySQL with unique constraint |
| At-least-once delivery | Manual ACK mode; offset only committed on success |
| Retry with backoff | Events re-published to `notifications-retry` topic; `retryCount` incremented |
| Dead-letter queue | After `maxRetryAttempts=3`, event moved to `notifications-dlq` |
| Multi-channel | Strategy pattern — `ChannelDispatcher` interface with Email/SMS/Push impls |
| Observability | Spring Actuator + Micrometer → Prometheus metrics at `/actuator/prometheus` |

## Running Tests

```bash
mvn test
```

## Connecting Real Channels

- **Email**: Set `MAIL_HOST`, `MAIL_PORT`, `MAIL_USER`, `MAIL_PASS` env vars (works with Mailtrap for dev)
- **SMS**: Add Twilio dependency, implement `SmsChannelDispatcher.dispatch()`
- **Push**: Add Firebase Admin SDK, implement `PushChannelDispatcher.dispatch()`
