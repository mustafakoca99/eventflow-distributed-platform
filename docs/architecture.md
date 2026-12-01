# EventFlow Architecture Guide

## Overview

EventFlow is a **distributed, event-driven automation platform** built with **.NET 10**, **Clean Architecture**, **RabbitMQ**, **PostgreSQL**, **Redis**, **SignalR**, **React + TypeScript**, and **OpenTelemetry**.

It guarantees **at-least-once broker delivery** with **effectively-once business execution** by combining:
1. **Transactional Outbox Pattern** (PostgreSQL + EF Core)
2. **Distributed Idempotency Engine** (Redis `SET NX PX` at both ingestion and worker layers)
3. **Exponential Backoff Retry with Jitter** (RabbitMQ TTL-backed delay queues + DLX)
4. **Dead Letter Queue (DLQ) Management & Replay**
5. **Real-Time Observability** (SignalR push stream + OpenTelemetry tracing & metrics)

---

## System Topology

```mermaid
flowchart LR
    Client["React Dashboard / External APIs"] --> GW["API Gateway (YARP)<br/>Auth · Sliding Window Rate Limit"]
    GW --> API["EventFlow.Api<br/>Validation · Routing · Outbox · SignalR"]
    API <--> Redis[("Redis<br/>Idempotency Locks")]
    API <--> PG[("PostgreSQL<br/>Events · Outbox · DLQ · Audit")]
    API -->|Outbox Relay| RMQ["RabbitMQ<br/>Topic Exchange · Retry · DLX/DLQ"]
    RMQ --> OW["OrderWorker"]
    RMQ --> PW["PaymentWorker"]
    RMQ --> NW["NotificationWorker"]
    OW & PW & NW --> PG
    OW & PW & NW --> Redis
    OW & PW & NW -.->|Real-time Status| API
    API & OW & PW & NW & GW -.->|OTLP| OTEL["OpenTelemetry Collector<br/>Jaeger · Prometheus"]
```

---

## Clean Architecture Layer Boundaries

Enforced automatically by `tests/ArchitectureTests`:

| Layer | Project | Responsibilities | Forbidden Dependencies |
|-------|---------|-----------------|------------------------|
| **Contracts** | `EventFlow.Contracts` | Event envelopes, DTOs, routing constants | Domain, Application, Infrastructure, Api, Workers |
| **Domain** | `EventFlow.Domain` | Entities, state machines, invariants, domain exceptions | Application, Infrastructure, EF Core, RabbitMQ, Redis |
| **Application** | `EventFlow.Application` | Use cases, FluentValidation, Routing Engine, Retry Policy, Abstractions | Infrastructure, Api, Workers, EF Core, RabbitMQ, Redis |
| **Infrastructure** | `EventFlow.Infrastructure` | EF Core DbContext, Repositories, RabbitMQ Broker, Redis Store, OpenTelemetry | Api, Workers |
| **Presentation / Hosts** | `EventFlow.Api`, `EventFlow.Workers`, `ApiGateway` | HTTP/SignalR endpoints, RabbitMQ consumers, YARP gateway | — |

---

## RabbitMQ Exchange & Queue Topology

| Component | Type | Purpose |
|-----------|------|---------|
| `eventflow.events` | Topic Exchange (durable) | Primary routing exchange for all domain events |
| `eventflow.retry` | Direct Exchange (durable) | Schedules transient failures with exponential TTL backoff |
| `eventflow.dlx` | Topic Exchange (durable) | Dead Letter Exchange receiving poison messages |
| `eventflow.orders.queue` | Queue (`order.#`, `inventory.#`) | Consumed by `OrderWorker` |
| `eventflow.payments.queue` | Queue (`payment.#`) | Consumed by `PaymentWorker` |
| `eventflow.notifications.queue` | Queue (`notification.#`) | Consumed by `NotificationWorker` |
| `eventflow.dlq` | Queue (`#` on `eventflow.dlx`) | Persistent Dead Letter Queue |

---

## E-Commerce Event Choreography Example

1. Client calls `POST /api/events/simulate/ecommerce-order` (or `POST /api/events`).
2. `EventIngestionService` validates the payload, acquires a Redis idempotency lock, resolves the target route, and saves `EventMessage` + `OutboxMessage` + `AuditLog` in a single PostgreSQL transaction.
3. `OutboxBackgroundProcessor` publishes the envelope to RabbitMQ (`eventflow.events`) and marks the event `Queued`.
4. `OrderWorker` reserves inventory and emits `payment.requested` via the Outbox.
5. `PaymentWorker` authorizes payment and emits `notification.send` via the Outbox.
6. `NotificationWorker` dispatches the customer notification and marks the workflow complete.
7. Every stage transition broadcasts over **SignalR** (`/hubs/events`) to the React Dashboard and emits **OpenTelemetry** traces/metrics.
8. Any transient worker exception triggers **Exponential Backoff Retry** (`BaseDelay * 2^(attempt-1)` with ±20% jitter). Once `MaxRetries` is exhausted, the event is persisted in `dead_letter_messages`, routed to `eventflow.dlq`, and can be inspected and **replayed** from the Dashboard or REST API.
