# EventFlow API Reference

Base URL (via API Gateway): `http://localhost:8080`  
Direct API URL: `http://localhost:5000`

## Authentication

Optional JWT Bearer or `X-Api-Key` header enforcement can be toggled in `ApiGateway` via `Auth:RequireApiKey`.

### Issue Demo JWT Token
```http
POST /api/auth/token
Content-Type: application/json

{
  "username": "platform-operator",
  "role": "PlatformAdmin"
}
```

---

## Events

### Publish Event
```http
POST /api/events
Content-Type: application/json
Idempotency-Key: order-2026-0001
X-Correlation-Id: saga-9001

{
  "eventType": "order.created",
  "source": "ecommerce-order-service",
  "payload": {
    "orderId": "ORD-2026-0001",
    "customerId": "CUST-42",
    "customerEmail": "buyer@example.com",
    "totalAmount": 299.90,
    "currency": "USD"
  },
  "maxRetries": 3
}
```
- Returns `202 Accepted` on initial ingestion (`isDuplicate: false`).
- Returns `200 OK` if the same `Idempotency-Key` was already processed (`isDuplicate: true`).

### Simulate E-Commerce Order Saga
```http
POST /api/events/simulate/ecommerce-order
Content-Type: application/json

{
  "customerEmail": "buyer@acme.io",
  "totalAmount": 349.90,
  "currency": "USD",
  "simulateFailure": false,
  "failureStage": "payment"
}
```
Set `"simulateFailure": true` and `"failureStage": "order" | "payment" | "notification"` to watch exponential backoff retries and Dead Letter Queue capture in real time.

### List Events
```http
GET /api/events?status=Processed&eventType=order.created&take=50
```

### Get Event Detail & Audit Trail
```http
GET /api/events/{id}
```

---

## Dead Letter Queue (DLQ)

### List Dead Letters
```http
GET /api/dead-letters?status=Active&take=50
```

### Replay Dead-Lettered Event
```http
POST /api/dead-letters/{id}/replay
Content-Type: application/json

{
  "replayedBy": "sre-oncall",
  "reason": "Downstream payment provider recovered",
  "resetRetryCount": true
}
```

### Discard Dead-Lettered Event
```http
POST /api/dead-letters/{id}/discard?actor=sre-oncall&reason=DuplicatePoisonPill
```

---

## Routing Rules, Metrics & Audit

- `GET /api/routing-rules` — List priority-ordered routing rules
- `POST /api/routing-rules` — Create a wildcard routing rule (e.g. `billing.*`)
- `GET /api/metrics/dashboard` — Aggregated KPIs, failure rates, status breakdown, and 60-minute throughput series
- `GET /api/audit-logs?correlationId=...&take=100` — Immutable audit log stream
- `GET /health` — Service health probe

---

## Real-Time SignalR Hub

Connect to `/hubs/events`:
- **Server-to-Client Events**:
  - `EventUpdated(RealtimeEventNotification)` — Broadcast to all dashboard clients
  - `CorrelationUpdated(RealtimeEventNotification)` — Targeted to subscribers of a specific correlation ID
- **Client-to-Server Methods**:
  - `JoinCorrelationGroup(string correlationId)`
  - `LeaveCorrelationGroup(string correlationId)`
