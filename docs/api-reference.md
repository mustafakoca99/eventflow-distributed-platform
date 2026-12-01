# EventFlow API ve SignalR Referansı

Temel Adres (API Gateway üzerinden): `http://localhost:8080`  
Doğrudan API Adresi: `http://localhost:5000`

---

## Kimlik Doğrulama (Authentication)

`ApiGateway` üzerinde `Auth:RequireApiKey` ayarı etkinleştirildiğinde tüm `/api/*` istekleri için geçerli bir `Bearer` JWT token veya `X-Api-Key` başlığı zorunlu hale gelir.

### Demo JWT Token Alma
```http
POST /api/auth/token
Content-Type: application/json

{
  "username": "platform-operatoru",
  "role": "PlatformAdmin"
}
```

---

## Olay Yönetimi (Events)

### Olay Yayınlama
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
    "customerEmail": "musteri@ornek.com",
    "totalAmount": 299.90,
    "currency": "USD"
  },
  "maxRetries": 3
}
```
- İlk kez gönderilen olayda `202 Accepted` (`isDuplicate: false`) döner.
- Aynı `Idempotency-Key` ile tekrar gönderildiğinde mükerrer işleme engellenir ve `200 OK` (`isDuplicate: true`) döner.

### E-Ticaret Sipariş Akışı Simülasyonu
```http
POST /api/events/simulate/ecommerce-order
Content-Type: application/json

{
  "customerEmail": "alici@acme.io",
  "totalAmount": 349.90,
  "currency": "USD",
  "simulateFailure": false,
  "failureStage": "payment"
}
```
Üstel geri çekilme (retry) ve Dead Letter Queue akışını canlı test etmek için `"simulateFailure": true` ve `"failureStage": "order" | "payment" | "notification"` değerlerini kullanabilirsiniz.

### Olayları Listeleme
```http
GET /api/events?status=Processed&eventType=order.created&take=50
```

### Olay Detayı ve Audit Geçmişi
```http
GET /api/events/{id}
```

---

## Dead Letter Queue (DLQ) Yönetimi

### Hatalı Mesajları Listeleme
```http
GET /api/dead-letters?status=Active&take=50
```

### Dead-Letter Mesajını Tekrar Oynatma (Replay)
```http
POST /api/dead-letters/{id}/replay
Content-Type: application/json

{
  "replayedBy": "sre-ekibi",
  "reason": "Ödeme servisi tekrar erişilebilir oldu",
  "resetRetryCount": true
}
```

### Dead-Letter Mesajını İptal Etme (Discard)
```http
POST /api/dead-letters/{id}/discard?actor=sre-ekibi&reason=GecersizVeri
```

---

## Yönlendirme Kuralları, Metrikler ve Denetim Kayıtları

- `GET /api/routing-rules` — Öncelik sırasına göre tüm yönlendirme kurallarını listeler.
- `POST /api/routing-rules` — Wildcard destekli yeni yönlendirme kuralı oluşturur (ör. `billing.*`).
- `GET /api/metrics/dashboard` — Son 24 saatlik toplam olay sayısı, başarı/hata oranları, ortalama işleme süresi ve 60 dakikalık zaman serisini döner.
- `GET /api/audit-logs?correlationId=...&take=100` — Değiştirilemez işlem geçmişini (audit log) listeler.
- `GET /health` — Servis sağlık kontrolü uç noktasıdır.

---

## Gerçek Zamanlı SignalR Hub

Bağlantı adresi: `/hubs/events`

- **Sunucudan İstemciye (Server → Client) Olaylar**:
  - `EventUpdated(RealtimeEventNotification)`: Bağlı tüm dashboard istemcilerine yayınlanır.
  - `CorrelationUpdated(RealtimeEventNotification)`: Belirli bir `CorrelationId` grubuna abone olan istemcilere yayınlanır.
- **İstemciden Sunucuya (Client → Server) Metotlar**:
  - `JoinCorrelationGroup(string correlationId)`
  - `LeaveCorrelationGroup(string correlationId)`
