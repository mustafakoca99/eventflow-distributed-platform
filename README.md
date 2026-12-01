# EventFlow — Distributed Event-Driven Automation Platform

[![.NET 10](https://img.shields.io/badge/.NET-10.0-512BD4?logo=dotnet)](https://dotnet.microsoft.com/)
[![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.7-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![RabbitMQ](https://img.shields.io/badge/RabbitMQ-4-FF6600?logo=rabbitmq&logoColor=white)](https://www.rabbitmq.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-Enabled-000000?logo=opentelemetry)](https://opentelemetry.io/)

**EventFlow** is a production-grade **Event-Driven Automation Platform** engineered for reliable distributed event ingestion, routing, processing, retry management, dead-letter replay, and real-time operational observability.

Designed to demonstrate enterprise distributed systems architecture:
> **Event-Driven Architecture · Distributed Systems · Message Reliability · Transactional Outbox · Idempotency · Real-Time Processing**

---

## Architecture

```mermaid
flowchart TB
    Client["React Dashboard / External APIs"] --> Gateway["API Gateway (YARP)<br/>JWT/API Key Auth · Sliding Window Rate Limiting"]
    Gateway --> Api["EventFlow.Api (.NET 10)<br/>Validation · Routing Engine · Outbox Relay · SignalR Hub"]
    Api <--> Redis[("Redis<br/>Distributed Idempotency")]
    Api <--> Db[("PostgreSQL (EF Core)<br/>Events · Outbox · DLQ · Audit")]
    Api -->|Transactional Outbox| Broker["RabbitMQ<br/>Topic Exchange · Retry TTL · DLX / DLQ"]
    Broker --> OrderWorker["Order Worker<br/>Inventory & Order Saga"]
    Broker --> PaymentWorker["Payment Worker<br/>Payment Authorization"]
    Broker --> NotificationWorker["Notification Worker<br/>Real-Time Alerts"]
    OrderWorker & PaymentWorker & NotificationWorker --> Db
    OrderWorker & PaymentWorker & NotificationWorker --> Redis
    OrderWorker & PaymentWorker & NotificationWorker -.->|Live Status| Api
    Api & Gateway & OrderWorker & PaymentWorker & NotificationWorker -.->|OTLP| Otel["OpenTelemetry Collector<br/>Jaeger · Prometheus"]
```

---

## Core Modules

| # | Module | Implementation Highlights |
|---|--------|---------------------------|
| 1 | **Event Management** | CloudEvents-style `EventEnvelope`, FluentValidation request validation, wildcard pattern-based `EventRoutingService`. |
| 2 | **Message Broker** | RabbitMQ 7.x async client with durable Topic Exchange (`eventflow.events`), worker queues (`orders`, `payments`, `notifications`), Retry TTL queues, and Dead Letter Exchange (`eventflow.dlx`). |
| 3 | **Idempotency Engine** | Distributed Redis `SET NX PX` deduplication at both API ingestion and consumer worker boundaries to guarantee effectively-once execution. |
| 4 | **Retry Engine** | Configurable Exponential Backoff with jitter (`ExponentialBackoffRetryPolicy`) routed via TTL-backed RabbitMQ retry queues. |
| 5 | **Dead Letter Management** | Captures exhausted poison messages in PostgreSQL + `eventflow.dlq` with one-click **Replay** (resets state, releases consumer idempotency lock, re-stages Outbox) and **Discard** operations. |
| 6 | **Transactional Outbox Pattern** | Atomically persists `EventMessage`, `OutboxMessage`, and `AuditLog` in a single database transaction; background `OutboxBackgroundProcessor` guarantees zero lost publishes. |
| 7 | **Real-Time Dashboard** | React + TypeScript + SignalR live stream, throughput area charts, failure-rate KPIs, E-Commerce Saga simulator with fault injection, and DLQ replay UI. |
| 8 | **Audit & Observability** | Immutable `AuditLog` trail per event & correlation ID + OpenTelemetry traces/metrics exported to Jaeger & Prometheus. |

---

## Repository Structure

```text
eventflow-distributed-platform/
├── src/
│   ├── ApiGateway/                 # YARP reverse proxy, JWT/API Key auth, sliding-window rate limiting
│   ├── EventFlow.Api/              # REST API, SignalR Hub (/hubs/events), Outbox relay worker
│   ├── EventFlow.Domain/           # Pure Clean Architecture entities, state machines & domain invariants
│   ├── EventFlow.Application/      # Ingestion, Routing, Retry Policy, Outbox Dispatcher, DLQ Service
│   ├── EventFlow.Infrastructure/   # EF Core + PostgreSQL, RabbitMQ broker, Redis idempotency, OpenTelemetry
│   ├── EventFlow.Workers/          # OrderWorker, PaymentWorker, NotificationWorker & reliable pipeline
│   └── EventFlow.Contracts/        # Shared event envelopes, integration contracts & API DTOs
├── frontend/                       # React 19 + TypeScript + Vite + SignalR + Recharts Dashboard
├── tests/
│   ├── UnitTests/                  # Domain state machines, Retry backoff, Outbox, Idempotency & DLQ tests
│   ├── IntegrationTests/           # WebApplicationFactory end-to-end HTTP, Outbox & DLQ replay tests
│   └── ArchitectureTests/          # NetArchTest Clean Architecture boundary enforcement
├── deploy/                         # Multi-stage Dockerfiles, Nginx, OTel Collector, Prometheus & k6 load test
├── docs/                           # Architecture guide & API reference
├── .github/workflows/ci.yml        # GitHub Actions CI pipeline
├── docker-compose.yml              # Full local distributed stack
└── EventFlow.sln
```

---

## Quick Start

### 1. Run Full Distributed Stack with Docker Compose
```bash
docker compose up --build
```

| Service | URL |
|---------|-----|
| **React Operations Dashboard** | `http://localhost:3000` |
| **API Gateway (YARP)** | `http://localhost:8080` |
| **EventFlow API (Direct)** | `http://localhost:5000` |
| **RabbitMQ Management UI** | `http://localhost:15672` (`eventflow` / `eventflow_secret`) |
| **Jaeger Distributed Tracing** | `http://localhost:16686` |
| **Prometheus Metrics** | `http://localhost:9090` |

### 2. Local Development (Without Docker)
By default, `EventFlow.Api` supports an in-memory mode for fast local iteration:
```bash
# Terminal 1 — Start API + Outbox + SignalR
dotnet run --project src/EventFlow.Api

# Terminal 2 — Start React Dashboard
cd frontend
npm install
npm run dev
```

---

## Testing & Verification

### Run All .NET Test Suites (Unit, Integration & Clean Architecture)
```bash
dotnet test EventFlow.sln --verbosity normal
```

### Run Load Tests (k6)
```bash
k6 run deploy/load-tests/eventflow-k6.js
```

---

## Documentation
- [Architecture Deep Dive](docs/architecture.md)
- [REST & SignalR API Reference](docs/api-reference.md)
