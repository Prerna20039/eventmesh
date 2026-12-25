
https://github.com/user-attachments/assets/95ec6705-4c63-4842-b85c-875cbfeab716

# EventMesh — Distributed Event-Driven Control Plane

EventMesh is a fault-tolerant, distributed event-driven architecture (EDA) system built with **Spring Boot**, **Apache Kafka**, **PostgreSQL**, **Redis**, and **Next.js**. It implements production backend patterns including **Idempotent Ingestion**, the **Transactional Outbox Pattern**, **Manual Kafka Offset Commits**, **Exponential Backoff Retries**, **Dead Letter Queues (DLQ)**, and **Manual Event Replay** via a real-time developer workbench.

---

## Architecture Flow

```text
Client / Simulator
       │
       ▼  POST /api/v1/events (Idempotency Key)
┌─────────────────────────┐
│   Event Ingestion API   │ ◄──► Redis (Idempotency Cache)
└───────────┬─────────────┘
            │ Single ACID Transaction
            ▼
┌─────────────────────────┐
│       PostgreSQL        │  (events + outbox_events tables)
└───────────┬─────────────┘
            │ Scheduled Outbox Poller
            ▼
┌─────────────────────────┐
│      Apache Kafka       │  (order-events, payment-events, notification-events)
└───────────┬─────────────┘
            │ 3 Partitions | Concurrency = 3 | Manual Offset Commit
            ▼
┌─────────────────────────┐      Failure (Attempt 1..3)     ┌───────────────────┐
│  Independent Consumers  │ ──────────────────────────────► │   retry-events    │
│ (order / payment / notif)│ ◄────────────────────────────── │ (2s → 4s → 8s)    │
└───────────┬─────────────┘                                 └───────────────────┘
            │ Max Retries Exhausted
            ▼
┌─────────────────────────┐      POST /api/v1/events/{id}/replay
│   dead-letter-events    │ ◄──────────────────────────────────── Next.js Control Plane
└─────────────────────────┘
```

---

## Key Features

* **Idempotent Event Ingestion:** Prevents duplicate processing using `idempotencyKey` checked against Redis and enforced via PostgreSQL unique constraints.
* **Transactional Outbox Pattern:** Atomically persists the event and its outbox record in a single database transaction, eliminating dual-write inconsistencies between PostgreSQL and Kafka.
* **Parallel Kafka Consumers:** Independent consumer groups (`order-group`, `payment-group`, `notification-group`) with `concurrency = 3` across 3-partition topics and manual offset commits (`ack.acknowledge()`) only after DB state updates succeed.
* **Fault Tolerance & Exponential Backoff:** Transient consumer failures are routed to `retry-events` with custom Kafka headers (`X-Retry-Count`, `X-Original-Topic`) and exponential backoff (`2s → 4s → 8s`).
* **Dead Letter Queue (DLQ) & Manual Replay:** Events exhausting max retries transition to `DEAD_LETTERED` and route to `dead-letter-events`. Operators can inspect payloads and trigger one-click replay back through the Outbox pipeline.
* **Real-Time Control Plane:** Next.js split-pane inspector with live KPI metrics, status filtering, search, formatted JSON payload inspection, and an interactive event/fault simulator.

---

## Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Backend** | Java, Spring Boot, Spring Kafka, Spring Data JPA, Flyway, Maven |
| **Messaging & Storage** | Apache Kafka, PostgreSQL 16, Redis 7 |
| **Frontend** | Next.js (App Router), TypeScript, Tailwind CSS, Lucide Icons |
| **Infrastructure & Tooling** | Docker Compose, Provectus Kafka UI |

---

## Local Setup

### Prerequisites

* Docker Desktop
* Java 21+ (Maven Wrapper included)
* Node.js 18+

### 1. Start Infrastructure (PostgreSQL, Redis, Kafka, Kafka UI)

```bash
docker compose up -d
```

* **Kafka UI:** `http://localhost:8085`

### 2. Run Spring Boot Backend

```bash
cd backend
./mvnw spring-boot:run
# On Windows PowerShell: .\mvnw.cmd spring-boot:run
```

* **Backend API:** `http://localhost:8080`

### 3. Run Next.js Control Plane

```bash
cd frontend
npm install
npm run dev
```

* **Dashboard:** `http://localhost:3000`

---

## API Reference

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/events` | Ingest a new event (idempotent via `idempotencyKey`) |
| `GET` | `/api/v1/events` | List recent events (optional `?status=PROCESSED\|RETRYING\|DEAD_LETTERED`) |
| `GET` | `/api/v1/events/metrics` | Fetch real-time counts for total, processed, retrying, DLQ, and pending outbox |
| `POST` | `/api/v1/events/{eventId}/replay` | Re-queue a `DEAD_LETTERED` event through the Transactional Outbox |

### Example Ingestion Payload

```json
{
  "idempotencyKey": "ord-1001",
  "eventType": "ORDER_CREATED",
  "sourceService": "checkout-service",
  "payload": {
    "orderId": 1001,
    "amount": 1499,
    "simulateFailure": false
  }
}
```

*(Set `"simulateFailure": true` to trigger the 2s → 4s → 8s exponential backoff retry cycle and DLQ routing.)*