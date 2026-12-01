# EventFlow — Dağıtık Olay Tabanlı Otomasyon Platformu

[![.NET 10](https://img.shields.io/badge/.NET-10.0-512BD4?logo=dotnet)](https://dotnet.microsoft.com/)
[![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.7-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![RabbitMQ](https://img.shields.io/badge/RabbitMQ-4-FF6600?logo=rabbitmq&logoColor=white)](https://www.rabbitmq.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-Aktif-000000?logo=opentelemetry)](https://opentelemetry.io/)

**EventFlow**, şirketlerin farklı sistemlerinden gelen olayları (event) tek merkezde toplayan, doğrulayan, yönlendiren, güvenilir şekilde işleyen ve ilgili servislere dağıtan **üretim seviyesinde (production-grade) bir Olay Tabanlı Otomasyon Platformu**dur.

Basit bir mesajlaşma uygulaması değil; dağıtık sistemlerde mesaj güvenilirliğini ve uçtan uca gözlemlenebilirliği kanıtlamak üzere tasarlanmıştır:
> **Event-Driven Architecture · Distributed Systems · Message Reliability · Transactional Outbox · Idempotency · Real-Time Processing**

---

## Örnek Senaryo: E-Ticaret Sipariş Akışı

1. Müşteri yeni bir sipariş oluşturur (`order.created`).
2. `EventFlow.Api` olayı doğrular, **Redis Idempotency** kilidi ile tekilleştirir ve **Transactional Outbox** deseniyle tek bir PostgreSQL işleminde (transaction) kaydeder.
3. Outbox dağıtıcısı olayı **RabbitMQ** Topic Exchange (`eventflow.events`) üzerine yayınlar.
4. `OrderWorker` stoğu rezerve eder ve `payment.requested` olayını tetikler; `PaymentWorker` ödemeyi alır ve `notification.send` olayını tetikler; `NotificationWorker` kullanıcıya bildirim gönderir.
5. Her aşamadaki durum değişikliği **SignalR** üzerinden React yönetim paneline gerçek zamanlı olarak yansıtılır.
6. Geçici hatalarda **Exponential Backoff (üstel geri çekilme)** ile otomatik yeniden deneme yapılır; deneme hakkı tükenen mesajlar **Dead Letter Queue (DLQ)** yapısına taşınır ve panelden tek tıkla tekrar oynatılabilir (**Replay**).

---

## Sistem Mimarisi

```mermaid
flowchart TB
    Client["React Yönetim Paneli / Harici API'ler"] --> Gateway["API Gateway (YARP)<br/>JWT & API Key Doğrulama · Rate Limiting"]
    Gateway --> Api["EventFlow.Api (.NET 10)<br/>Doğrulama · Yönlendirme · Outbox · SignalR Hub"]
    Api <--> Redis[("Redis<br/>Dağıtık Idempotency")]
    Api <--> Db[("PostgreSQL (EF Core)<br/>Events · Outbox · DLQ · Audit")]
    Api -->|Transactional Outbox| Broker["RabbitMQ<br/>Topic Exchange · Retry TTL · DLX / DLQ"]
    Broker --> OrderWorker["Order Worker<br/>Stok & Sipariş Süreci"]
    Broker --> PaymentWorker["Payment Worker<br/>Ödeme İşlemleri"]
    Broker --> NotificationWorker["Notification Worker<br/>Gerçek Zamanlı Bildirim"]
    OrderWorker & PaymentWorker & NotificationWorker --> Db
    OrderWorker & PaymentWorker & NotificationWorker --> Redis
    OrderWorker & PaymentWorker & NotificationWorker -.->|Canlı Durum| Api
    Api & Gateway & OrderWorker & PaymentWorker & NotificationWorker -.->|OTLP| Otel["OpenTelemetry Collector<br/>Jaeger · Prometheus"]
```

---

## Teknoloji Yığını

| Katman | Teknoloji |
|--------|-----------|
| **Backend** | .NET 10, C# |
| **API Gateway** | YARP Reverse Proxy, Sliding Window Rate Limiting, JWT / API Key |
| **Mesajlaşma (Broker)** | RabbitMQ (Topic Exchange, TTL Retry Kuyrukları, DLX/DLQ) |
| **Önbellek & Tekilleştirme** | Redis (`SET NX PX` dağıtık idempotency) |
| **Veritabanı & ORM** | PostgreSQL 17, Entity Framework Core 10 |
| **Gerçek Zamanlı İletişim** | SignalR (`/hubs/events`) |
| **Frontend** | React 19, TypeScript, Vite, Recharts |
| **Gözlemlenebilirlik** | OpenTelemetry, Jaeger, Prometheus |
| **Dağıtım & CI/CD** | Docker Compose, GitHub Actions, k6 Yük Testi |

---

## Geliştirilen Modüller

| # | Modül | Öne Çıkan Özellikler |
|---|-------|----------------------|
| 1 | **Event Management** | CloudEvents uyumlu `EventEnvelope`, FluentValidation ile şema doğrulama, wildcard destekli öncelikli yönlendirme motoru (`EventRoutingService`). |
| 2 | **Message Broker** | RabbitMQ 7.x asenkron istemci; kalıcı Topic Exchange (`eventflow.events`), işçi kuyrukları (`orders`, `payments`, `notifications`), TTL tabanlı Retry kuyrukları ve Dead Letter Exchange (`eventflow.dlx`). |
| 3 | **Idempotency Engine** | Hem API alımında hem de tüketici worker katmanında Redis `SET NX PX` kilidi ile aynı olayın mükerrer işlenmesini engelleme. |
| 4 | **Retry Engine** | Jitter destekli üstel geri çekilme politikası (`ExponentialBackoffRetryPolicy`) ve RabbitMQ TTL gecikme kuyrukları. |
| 5 | **Dead Letter Management** | Deneme hakkı dolan mesajları PostgreSQL ve `eventflow.dlq` üzerinde saklama, hata detayını inceleme, **Tekrar Oynatma (Replay)** ve **İptal (Discard)** yönetimi. |
| 6 | **Outbox Pattern** | `EventMessage`, `OutboxMessage` ve `AuditLog` kayıtlarını tek veritabanı işleminde atomik kaydetme ve arka plan `OutboxBackgroundProcessor` ile kayıpsız yayın garantisi. |
| 7 | **Gerçek Zamanlı Dashboard** | React + TypeScript + SignalR canlı olay akışı, 60 dakikalık işlem hacmi grafiği, hata oranı KPI kartları, hata enjeksiyonlu e-ticaret simülatörü ve DLQ yönetim konsolu. |
| 8 | **Audit & Monitoring** | Her olay ve `CorrelationId` için değiştirilemez `AuditLog` geçmişi, OpenTelemetry dağıtık izleme (tracing) ve özel performans metrikleri. |

---

## Depo (Repository) Yapısı

```text
eventflow-distributed-platform/
├── src/
│   ├── ApiGateway/                 # YARP reverse proxy, JWT/API Key doğrulama, hız sınırlama
│   ├── EventFlow.Api/              # REST API, SignalR Hub (/hubs/events), Outbox dağıtıcı servisi
│   ├── EventFlow.Domain/           # Clean Architecture çekirdeği: varlıklar, durum makineleri ve kurallar
│   ├── EventFlow.Application/      # Ingestion, Routing, Retry, Outbox Dispatcher ve DLQ iş mantığı
│   ├── EventFlow.Infrastructure/   # EF Core + PostgreSQL, RabbitMQ, Redis idempotency, OpenTelemetry
│   ├── EventFlow.Workers/          # OrderWorker, PaymentWorker, NotificationWorker ve güvenilir işleme hattı
│   └── EventFlow.Contracts/        # Paylaşılan olay zarfları, entegrasyon sözleşmeleri ve DTO'lar
├── frontend/                       # React 19 + TypeScript + SignalR + Recharts Yönetim Paneli
├── tests/
│   ├── UnitTests/                  # Domain durum makinesi, Retry backoff, Outbox, Idempotency ve DLQ testleri
│   ├── IntegrationTests/           # WebApplicationFactory ile uçtan uca HTTP, Outbox ve DLQ Replay testleri
│   └── ArchitectureTests/          # NetArchTest ile Clean Architecture katman sınır testleri
├── deploy/                         # Çok aşamalı Dockerfile'lar, Nginx, OTel Collector, Prometheus ve k6 testi
├── docs/                           # Türkçe mimari rehberi ve API dokümantasyonu
├── .github/workflows/ci.yml        # GitHub Actions CI/CD hattı
├── docker-compose.yml              # Tam dağıtık ortam kurulumu
└── EventFlow.sln
```

---

## Kurulum ve Çalıştırma

### 1. Docker Compose ile Tam Dağıtık Ortam (Önerilen)
```bash
docker compose up --build
```

| Servis | Adres |
|--------|-------|
| **React Yönetim Paneli** | `http://localhost:3000` |
| **API Gateway (YARP)** | `http://localhost:8080` |
| **EventFlow API (Doğrudan)** | `http://localhost:5000` |
| **RabbitMQ Yönetim Paneli** | `http://localhost:15672` (`eventflow` / `eventflow_secret`) |
| **Jaeger Dağıtık İzleme (Tracing)** | `http://localhost:16686` |
| **Prometheus Metrikleri** | `http://localhost:9090` |

### 2. Docker Olmadan Lokal Geliştirme
`EventFlow.Api`, hızlı lokal geliştirme için varsayılan olarak bellek içi (InMemory) çalışma modunu destekler:
```bash
# Terminal 1 — API, Outbox ve SignalR başlatma
dotnet run --project src/EventFlow.Api

# Terminal 2 — React yönetim panelini başlatma
cd frontend
npm install
npm run dev
```

---

## Testler ve Doğrulama

### Tüm .NET Test Paketlerini Çalıştırma (Unit, Integration & Architecture)
```bash
dotnet test EventFlow.sln --verbosity normal
```
- **UnitTests**: Domain kuralları, üstel geri çekilme (exponential backoff), idempotency tekilleştirme, outbox yayını ve DLQ replay.
- **IntegrationTests**: Gerçek ASP.NET Core hattı üzerinden HTTP uç noktaları, doğrulama, metrikler ve DLQ tekrar oynatma.
- **ArchitectureTests**: `Domain` ve `Application` katmanlarının altyapı bağımlılıklarından (EF Core, RabbitMQ, Redis vb.) izole kaldığının otomatik kontrolü.

### Yük Testi (k6)
```bash
k6 run deploy/load-tests/eventflow-k6.js
```

---

## Ek Dokümantasyon
- [Mimari ve Sistem Tasarımı Rehberi](docs/architecture.md)
- [REST API ve SignalR Referansı](docs/api-reference.md)
