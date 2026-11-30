# Async Payment Gateway

An asynchronous payment processing microservice built with FastAPI, PostgreSQL 16, and RabbitMQ. The service accepts payment requests over HTTP, atomically persists the payment and an outbox event in a single PostgreSQL transaction (Transactional Outbox), relays events to RabbitMQ in the background, simulates a payment gateway response (2-5s latency, 90% `succeeded` / 10% `failed`), and delivers the final status to the merchant via webhook.

## Tech Stack
- Python 3.12 (`uv`), FastAPI, Pydantic v2
- SQLAlchemy 2.0 (`asyncpg`), Alembic, PostgreSQL 16
- RabbitMQ, FastStream (`faststream[rabbit]`), `httpx`
- Docker, Docker Compose, `ruff`, `pytest`

## Architecture

```mermaid
flowchart TD
    Client(["Client"])
    Webhook(["Merchant Webhook URL"])

    subgraph API ["API (FastAPI)"]
        Router["src/api/router.py<br/>POST & GET /api/v1/payments"]
        PaymentSvc["src/services/payment.py<br/>PaymentService"]
        PaymentRepo["src/repositories/payment.py<br/>PaymentRepository"]
        OutboxRepo["src/repositories/outbox.py<br/>OutboxRepository"]
    end

    subgraph DB ["PostgreSQL 16"]
        PaymentsTable[("payments")]
        OutboxTable[("outbox")]
    end

    subgraph Workers ["Consumer + Outbox Relay (FastStream)"]
        Relay["src/workers/outbox_relay.py<br/>OutboxRelayWorker<br/>FOR UPDATE SKIP LOCKED"]
        Consumer["src/workers/consumer.py<br/>consume_payment_created<br/>3 retries (2s, 4s, 8s)"]
        Processor["src/services/processor.py<br/>PaymentProcessorService<br/>sleep(2..5s), 90/10"]
        WebhookSvc["src/services/webhook.py<br/>WebhookService<br/>3 retries (1s, 2s)"]
    end

    subgraph Broker ["RabbitMQ"]
        ExNew["Exchange: payments.new"]
        QNew["Queue: payments.new"]
        ExDLX["DLX: payments.dlx"]
        QDLQ["DLQ: payments.dlq"]
    end

    Client -->|"POST /api/v1/payments<br/>X-API-Key + Idempotency-Key"| Router
    Router --> PaymentSvc
    PaymentSvc -->|"Single Transaction"| PaymentRepo
    PaymentSvc -->|"Single Transaction"| OutboxRepo
    PaymentRepo --> PaymentsTable
    OutboxRepo --> OutboxTable

    OutboxTable -->|"Poll pending events"| Relay
    Relay -->|"publish"| ExNew
    ExNew --> QNew
    QNew --> Consumer
    Consumer --> Processor
    Processor -->|"UPDATE status"| PaymentsTable
    Processor --> WebhookSvc
    WebhookSvc -->|"HTTP POST"| Webhook
    Consumer -.->|"After 3 failures:<br/>reject(requeue=False)"| ExDLX
    ExDLX -.-> QDLQ
```

### Payment Flow

1. **`POST /api/v1/payments`** validates the `X-API-Key` and `Idempotency-Key` headers.
2. **`PaymentService`** creates a row in `payments` (`status = 'pending'`) and an event in `outbox` (`status = 'pending'`) inside a single `async with session.begin():` transaction. If the `Idempotency-Key` already exists with an identical payload, it returns the existing payment (`202 Accepted`); if the payload differs, it returns `409 Conflict`.
3. **`OutboxRelayWorker`** polls unprocessed events every second using `SELECT ... FROM outbox WHERE status = 'pending' ORDER BY created_at ASC LIMIT 50 FOR UPDATE SKIP LOCKED`, publishes them to `payments.new`, and marks them as `published`.
4. **FastStream Consumer** reads messages from `payments.new`, waits 2-5 seconds, assigns `succeeded` (90%) or `failed` (10%), records `processed_at` in PostgreSQL, and sends an HTTP POST to `webhook_url` (up to 3 attempts with 1s and 2s backoff).
5. If processing or webhook delivery fails, the consumer retries 3 times with exponential backoff (`2s`, `4s`, `8s`), then executes `msg.reject(requeue=False)`, routing the message via `payments.dlx` into `payments.dlq`.

---

## Quick Start

```bash
# Optionally copy .env.example to .env
# (docker-compose.yml already includes the same defaults)
cp .env.example .env

# Build and start postgres, rabbitmq, api, and consumer
docker compose up --build
```

On startup, `api` automatically runs database migrations (`alembic upgrade head`) and starts on `http://localhost:8000`.
- Swagger UI: http://localhost:8000/docs
- RabbitMQ UI: http://localhost:15672 (`guest` / `guest`)

---

## API Examples (`curl`)

### 1. Create a Payment (`202 Accepted`)
The service includes a built-in mock receiver at `http://api:8000/webhooks/mock` that accepts webhooks inside the Docker network and responds with `200 OK`:

```bash
curl -i -X POST "http://localhost:8000/api/v1/payments" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-api-key" \
  -H "Idempotency-Key: order-1001" \
  -d '{"amount":"150.50","currency":"USD","description":"Order #1001","metadata":{"order_id":"1001"},"webhook_url":"http://api:8000/webhooks/mock"}'
```

Response:
```json
{
  "payment_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "status": "pending",
  "created_at": "2026-11-22T22:00:00.123456Z"
}
```

### 2. Get Payment Status (`200 OK`)
After 2-5 seconds, the payment transitions to `succeeded` (90%) or `failed` (10%):

```bash
curl -i "http://localhost:8000/api/v1/payments/<PAYMENT_ID>" \
  -H "X-API-Key: dev-secret-api-key"
```

### 3. Retry with Same `Idempotency-Key` and Payload (`202 Accepted`)
Returns the same `payment_id` without creating duplicate database rows or queue messages:

```bash
curl -i -X POST "http://localhost:8000/api/v1/payments" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-api-key" \
  -H "Idempotency-Key: order-1001" \
  -d '{"amount":"150.50","currency":"USD","description":"Order #1001","metadata":{"order_id":"1001"},"webhook_url":"http://api:8000/webhooks/mock"}'
```

### 4. Retry with Same `Idempotency-Key` but Different Amount (`409 Conflict`)

```bash
curl -i -X POST "http://localhost:8000/api/v1/payments" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-api-key" \
  -H "Idempotency-Key: order-1001" \
  -d '{"amount":"999.00","currency":"USD","description":"Order #1001","metadata":{"order_id":"1001"},"webhook_url":"http://api:8000/webhooks/mock"}'
```

### 5. Verify Retries and Dead Letter Queue (`payments.dlq`)
Passing an unreachable `webhook_url` causes the consumer to update the payment status in PostgreSQL, retry delivery 3 times (`2s`, `4s`, `8s`), and route the message to `payments.dlq`:

```bash
curl -i -X POST "http://localhost:8000/api/v1/payments" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-api-key" \
  -H "Idempotency-Key: order-dlq-test" \
  -d '{"amount":"50.00","currency":"USD","description":"DLQ test","metadata":{"test":"dlq"},"webhook_url":"http://localhost:9999/dead-webhook"}'
```

---

## Local Tests and Linting

```bash
uv sync
uv run ruff check .
uv run ruff format --check .
uv run pytest -v
```

---

## Component Map

| Component | File | Class / Object | Method / Function / Attribute |
|---|---|---|---|
| HTTP router, dependencies, Pydantic schemas | `src/api/router.py`<br/>`src/api/dependencies.py`<br/>`src/api/schemas.py` | `APIRouter`<br/>`PaymentCreateRequest`<br/>`PaymentCreateResponse`<br/>`PaymentResponse` | `create_payment`<br/>`get_payment`<br/>`require_idempotency_key`<br/>`get_payment_service` |
| Payment creation & retrieval business logic | `src/services/payment.py` | `PaymentService`<br/>`IdempotencyConflictError`<br/>`PaymentNotFoundError` | `PaymentService.create_payment`<br/>`PaymentService.get_payment`<br/>`PaymentService._ensure_payload_matches` |
| Repositories (`BaseRepository`, `PaymentRepository`, `OutboxRepository`) | `src/repositories/base.py`<br/>`src/repositories/payment.py`<br/>`src/repositories/outbox.py` | `BaseRepository`<br/>`PaymentRepository`<br/>`OutboxRepository` | `PaymentRepository.create`<br/>`PaymentRepository.get_by_id`<br/>`PaymentRepository.get_by_idempotency_key`<br/>`PaymentRepository.update_status`<br/>`OutboxRepository.add_event`<br/>`OutboxRepository.fetch_unprocessed_with_lock`<br/>`OutboxRepository.mark_processed`<br/>`OutboxRepository.increment_retry` |
| `Payment` model (`payments` table, JSONB `"metadata"` -> `payment_metadata`) | `src/models/payment.py`<br/>`src/models/enums.py` | `Payment`<br/>`Currency`<br/>`PaymentStatus` | `id`, `amount`, `currency`, `description`, `payment_metadata`, `status`, `idempotency_key`, `webhook_url`, `created_at`, `processed_at` |
| `OutboxEvent` model (`outbox` table) | `src/models/outbox.py`<br/>`src/models/enums.py` | `OutboxEvent`<br/>`OutboxStatus` | `id`, `aggregate_id`, `event_type`, `payload`, `status`, `retry_count`, `created_at`, `processed_at` |
| Async Alembic migrations | `alembic/env.py`<br/>`alembic/versions/20261122_0001_initial_payments_and_outbox.py` | — | `run_async_migrations`<br/>`upgrade`<br/>`downgrade` |
| `X-API-Key` authentication (`401 Unauthorized`) | `src/core/security.py`<br/>`src/api/router.py` | `APIKeyHeader` | `is_valid_api_key`<br/>`verify_api_key` |
| Transactional Outbox Relay (`SELECT ... FOR UPDATE SKIP LOCKED`) | `src/workers/outbox_relay.py`<br/>`src/repositories/outbox.py` | `OutboxRelayWorker`<br/>`OutboxRepository` | `OutboxRelayWorker.process_batch`<br/>`OutboxRelayWorker.run_forever`<br/>`OutboxRepository.build_fetch_unprocessed_stmt` |
| RabbitMQ topology (`payments.new`, `payments.dlx`, `payments.dlq`) | `src/workers/consumer.py` | `RabbitBroker`<br/>`RabbitExchange`<br/>`RabbitQueue` | `payments_exchange`<br/>`payments_queue`<br/>`dlx_exchange`<br/>`dlq_queue`<br/>`declare_dlq_topology` |
| Consumer, retries (3 attempts: 2s, 4s, 8s) & DLQ routing | `src/workers/consumer.py` | `FastStream` | `consume_payment_created`<br/>`process_message_with_retry`<br/>`compute_consumer_backoff` |
| Payment gateway emulation (2-5s, 90% `succeeded` / 10% `failed`) | `src/services/processor.py` | `PaymentProcessorService` | `PaymentProcessorService.process_payment`<br/>`PaymentProcessorService._choose_terminal_status` |
| HTTP POST webhook delivery with retries & backoff | `src/services/webhook.py` | `WebhookService`<br/>`WebhookDeliveryError` | `WebhookService.send_payment_webhook`<br/>`WebhookService._deliver_with_retries`<br/>`WebhookService.compute_backoff_seconds` |
| Configuration, JSON logging & DB sessions | `src/core/config.py`<br/>`src/core/logging.py`<br/>`src/core/database.py` | `Settings`<br/>`JsonFormatter` | `get_settings`<br/>`setup_logging`<br/>`create_db_engine`<br/>`create_session_factory`<br/>`get_db_session` |
| Docker & auto-migrations on startup | `Dockerfile`<br/>`docker-compose.yml`<br/>`.env.example` | — | `services.postgres`<br/>`services.rabbitmq`<br/>`services.api`<br/>`services.consumer` |
