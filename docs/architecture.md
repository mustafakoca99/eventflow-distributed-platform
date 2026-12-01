# EventFlow Mimari Rehberi

## Genel Bakış

EventFlow, **.NET 10**, **Clean Architecture**, **RabbitMQ**, **PostgreSQL**, **Redis**, **SignalR**, **React + TypeScript** ve **OpenTelemetry** teknolojileriyle geliştirilmiş **dağıtık ve olay tabanlı (event-driven) bir otomasyon platformu**dur.

Platform, mesajlaşma katmanında **en az bir kez teslimat (at-least-once delivery)** ve iş mantığı katmanında **etkili olarak tek seferlik yürütme (effectively-once processing)** garantisini şu beş mekanizmanın birleşimiyle sağlar:

1. **Transactional Outbox Pattern** (PostgreSQL + EF Core)
2. **Dağıtık Idempotency Motoru** (Hem alım hem worker katmanında Redis `SET NX PX`)
3. **Jitter Destekli Exponential Backoff Retry** (RabbitMQ TTL tabanlı gecikme kuyrukları + DLX)
4. **Dead Letter Queue (DLQ) Yönetimi ve Tekrar Oynatma (Replay)**
5. **Gerçek Zamanlı Gözlemlenebilirlik** (SignalR anlık akış + OpenTelemetry izleme ve metrikler)

---

## Sistem Topolojisi

```mermaid
flowchart LR
    Client["React Panel / Harici API'ler"] --> GW["API Gateway (YARP)<br/>Kimlik Doğrulama · Hız Sınırlama"]
    GW --> API["EventFlow.Api<br/>Doğrulama · Yönlendirme · Outbox · SignalR"]
    API <--> Redis[("Redis<br/>Idempotency Kilitleri")]
    API <--> PG[("PostgreSQL<br/>Events · Outbox · DLQ · Audit")]
    API -->|Outbox Dağıtıcısı| RMQ["RabbitMQ<br/>Topic Exchange · Retry · DLX/DLQ"]
    RMQ --> OW["OrderWorker"]
    RMQ --> PW["PaymentWorker"]
    RMQ --> NW["NotificationWorker"]
    OW & PW & NW --> PG
    OW & PW & NW --> Redis
    OW & PW & NW -.->|Canlı Durum| API
    API & OW & PW & NW & GW -.->|OTLP| OTEL["OpenTelemetry Collector<br/>Jaeger · Prometheus"]
```

---

## Clean Architecture Katman Sınırları

Katman kuralları `tests/ArchitectureTests` altındaki `NetArchTest` testleriyle otomatik olarak denetlenir:

| Katman | Proje | Sorumluluklar | Yasaklı Bağımlılıklar |
|--------|-------|---------------|-----------------------|
| **Contracts** | `EventFlow.Contracts` | Olay zarfları (`EventEnvelope`), DTO'lar, yönlendirme sabitleri | Domain, Application, Infrastructure, Api, Workers |
| **Domain** | `EventFlow.Domain` | Varlıklar (Entities), durum makineleri, iş kuralları, domain istisnaları | Application, Infrastructure, EF Core, RabbitMQ, Redis |
| **Application** | `EventFlow.Application` | Kullanım senaryoları, FluentValidation, Yönlendirme Motoru, Retry Politikası, Soyutlamalar | Infrastructure, Api, Workers, EF Core, RabbitMQ, Redis |
| **Infrastructure** | `EventFlow.Infrastructure` | EF Core DbContext, Repository'ler, RabbitMQ Broker, Redis deposu, OpenTelemetry | Api, Workers |
| **Sunum / Host** | `EventFlow.Api`, `EventFlow.Workers`, `ApiGateway` | HTTP/SignalR uç noktaları, RabbitMQ tüketicileri, YARP ağ geçidi | — |

---

## RabbitMQ Exchange ve Kuyruk Topolojisi

| Bileşen | Tür | Görev |
|---------|-----|-------|
| `eventflow.events` | Topic Exchange (kalıcı) | Tüm alan olaylarının ana yönlendirme merkezi |
| `eventflow.retry` | Direct Exchange (kalıcı) | Geçici hatalarda üstel gecikmeli yeniden deneme yönlendirmesi |
| `eventflow.dlx` | Topic Exchange (kalıcı) | Deneme hakkı dolan mesajların taşındığı Dead Letter Exchange |
| `eventflow.orders.queue` | Kuyruk (`order.#`, `inventory.#`) | `OrderWorker` tarafından tüketilir |
| `eventflow.payments.queue` | Kuyruk (`payment.#`) | `PaymentWorker` tarafından tüketilir |
| `eventflow.notifications.queue` | Kuyruk (`notification.#`) | `NotificationWorker` tarafından tüketilir |
| `eventflow.dlq` | Kuyruk (`eventflow.dlx` üzerinde `#`) | Kalıcı Dead Letter kuyruğu |

---

## E-Ticaret Olay Koreografisi (Adım Adım)

1. İstemci `POST /api/events/simulate/ecommerce-order` (veya `POST /api/events`) uç noktasını çağırır.
2. `EventIngestionService`, yükü doğrular, Redis üzerinde idempotency kilidi alır, hedef rotayı belirler ve `EventMessage` + `OutboxMessage` + `AuditLog` kayıtlarını tek bir PostgreSQL işleminde (transaction) veritabanına yazar.
3. `OutboxBackgroundProcessor`, bekleyen outbox kaydını RabbitMQ (`eventflow.events`) üzerine yayınlar ve olayı `Queued` durumuna geçirir.
4. `OrderWorker`, stok rezervasyonunu gerçekleştirir ve Outbox üzerinden `payment.requested` olayını yayınlar.
5. `PaymentWorker`, ödeme provizyonunu tamamlar ve Outbox üzerinden `notification.send` olayını yayınlar.
6. `NotificationWorker`, müşteriye onay bildirimini iletir ve süreci `Processed` olarak sonlandırır.
7. Her durum geçişi **SignalR** (`/hubs/events`) ile React paneline anlık olarak gönderilir ve **OpenTelemetry** üzerinden trace/metrik olarak dışa aktarılır.
8. Bir worker işleme sırasında hata alırsa **Exponential Backoff Retry** (`BaseDelay * 2^(deneme-1)` + ±%20 jitter) devreye girer. `MaxRetries` sınırı aşıldığında olay `dead_letter_messages` tablosuna ve `eventflow.dlq` kuyruğuna aktarılır; operatörler panelden veya REST API üzerinden mesajı inceleyip yeniden oynatabilir (**Replay**).
