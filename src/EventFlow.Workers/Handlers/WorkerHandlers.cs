using System.Text.Json;
using EventFlow.Application.Services;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Requests;
using EventFlow.Workers.Processing;
using Microsoft.Extensions.Logging;

namespace EventFlow.Workers.Handlers;

public sealed class OrderWorkerHandler : IEventWorkerHandler
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);
    private readonly EventIngestionService _ingestionService;
    private readonly ILogger<OrderWorkerHandler> _logger;

    public OrderWorkerHandler(EventIngestionService ingestionService, ILogger<OrderWorkerHandler> logger)
    {
        _ingestionService = ingestionService;
        _logger = logger;
    }

    public string ConsumerName => "OrderWorker";
    public string QueueName => EventRouting.OrderQueue;

    public async Task<string> HandleAsync(EventEnvelope envelope, CancellationToken cancellationToken = default)
    {
        await Task.Delay(Random.Shared.Next(60, 180), cancellationToken);

        if (envelope.EventType.Equals(EventTypes.OrderCreated, StringComparison.OrdinalIgnoreCase))
        {
            var payload = JsonSerializer.Deserialize<OrderCreatedPayload>(envelope.PayloadJson, SerializerOptions);
            if (payload is null)
                throw new InvalidOperationException("OrderCreated payload could not be parsed.");

            if (payload.SimulateFailure &&
                (string.IsNullOrWhiteSpace(payload.FailureStage) || payload.FailureStage.Equals("order", StringComparison.OrdinalIgnoreCase)))
            {
                throw new InvalidOperationException($"Simulated inventory lock timeout for order {payload.OrderId}.");
            }

            var itemCount = payload.Items?.Sum(i => i.Quantity) ?? 1;
            _logger.LogInformation("OrderWorker reserved {ItemCount} items for OrderId={OrderId}", itemCount, payload.OrderId);

            // Emit downstream payment.requested event via Transactional Outbox
            await _ingestionService.IngestAsync(new PublishEventRequest
            {
                EventType = EventTypes.PaymentRequested,
                Source = ConsumerName,
                CorrelationId = envelope.CorrelationId,
                CausationId = envelope.EventId.ToString(),
                IdempotencyKey = $"payment-requested:{payload.OrderId}",
                RoutingKey = EventTypes.PaymentRequested,
                Payload = new
                {
                    payload.OrderId,
                    payload.CustomerId,
                    payload.CustomerEmail,
                    Amount = payload.TotalAmount,
                    payload.Currency,
                    payload.SimulateFailure,
                    payload.FailureStage
                },
                MaxRetries = envelope.MaxRetries
            }, ConsumerName, cancellationToken);

            return $"Inventory reserved ({itemCount} units) for {payload.OrderId}; dispatched payment.requested.";
        }

        return $"OrderWorker processed '{envelope.EventType}' successfully.";
    }
}

public sealed class PaymentWorkerHandler : IEventWorkerHandler
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);
    private readonly EventIngestionService _ingestionService;
    private readonly ILogger<PaymentWorkerHandler> _logger;

    public PaymentWorkerHandler(EventIngestionService ingestionService, ILogger<PaymentWorkerHandler> logger)
    {
        _ingestionService = ingestionService;
        _logger = logger;
    }

    public string ConsumerName => "PaymentWorker";
    public string QueueName => EventRouting.PaymentQueue;

    public async Task<string> HandleAsync(EventEnvelope envelope, CancellationToken cancellationToken = default)
    {
        await Task.Delay(Random.Shared.Next(80, 220), cancellationToken);

        using var doc = JsonDocument.Parse(envelope.PayloadJson);
        var root = doc.RootElement;

        var orderId = root.TryGetProperty("orderId", out var o) ? o.GetString() ?? "UNKNOWN" : "UNKNOWN";
        var email = root.TryGetProperty("customerEmail", out var e) ? e.GetString() ?? "customer@eventflow.io" : "customer@eventflow.io";
        var amount = root.TryGetProperty("amount", out var a) && a.TryGetDecimal(out var dec) ? dec : 0m;
        var currency = root.TryGetProperty("currency", out var c) ? c.GetString() ?? "USD" : "USD";
        var simulateFailure = root.TryGetProperty("simulateFailure", out var sf) && sf.GetBoolean();
        var failureStage = root.TryGetProperty("failureStage", out var fs) ? fs.GetString() : null;

        if (simulateFailure && string.Equals(failureStage, "payment", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"Simulated payment gateway 503 error for order {orderId}.");
        }

        var paymentId = $"PAY-{Guid.NewGuid().ToString("N")[..8].ToUpperInvariant()}";
        _logger.LogInformation("PaymentWorker captured {Amount} {Currency} for OrderId={OrderId} PaymentId={PaymentId}",
            amount, currency, orderId, paymentId);

        // Chain to NotificationWorker via Transactional Outbox
        await _ingestionService.IngestAsync(new PublishEventRequest
        {
            EventType = EventTypes.NotificationSend,
            Source = ConsumerName,
            CorrelationId = envelope.CorrelationId,
            CausationId = envelope.EventId.ToString(),
            IdempotencyKey = $"notification-send:{orderId}",
            RoutingKey = EventTypes.NotificationSend,
            Payload = new
            {
                OrderId = orderId,
                PaymentId = paymentId,
                Recipient = email,
                Channel = "Email+RealtimePush",
                Message = $"Order {orderId} confirmed and paid ({amount:F2} {currency}).",
                SimulateFailure = simulateFailure,
                FailureStage = failureStage
            },
            MaxRetries = envelope.MaxRetries
        }, ConsumerName, cancellationToken);

        return $"Payment {paymentId} authorized ({amount:F2} {currency}); dispatched notification.send.";
    }
}

public sealed class NotificationWorkerHandler : IEventWorkerHandler
{
    private readonly ILogger<NotificationWorkerHandler> _logger;

    public NotificationWorkerHandler(ILogger<NotificationWorkerHandler> logger)
    {
        _logger = logger;
    }

    public string ConsumerName => "NotificationWorker";
    public string QueueName => EventRouting.NotificationQueue;

    public async Task<string> HandleAsync(EventEnvelope envelope, CancellationToken cancellationToken = default)
    {
        await Task.Delay(Random.Shared.Next(40, 120), cancellationToken);

        using var doc = JsonDocument.Parse(envelope.PayloadJson);
        var root = doc.RootElement;

        var orderId = root.TryGetProperty("orderId", out var o) ? o.GetString() ?? "UNKNOWN" : "UNKNOWN";
        var recipient = root.TryGetProperty("recipient", out var r) ? r.GetString() ?? "customer@eventflow.io" : "customer@eventflow.io";
        var simulateFailure = root.TryGetProperty("simulateFailure", out var sf) && sf.GetBoolean();
        var failureStage = root.TryGetProperty("failureStage", out var fs) ? fs.GetString() : null;

        if (simulateFailure && string.Equals(failureStage, "notification", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"Simulated SMTP provider rate-limit failure for {recipient}.");
        }

        _logger.LogInformation("NotificationWorker sent confirmation for OrderId={OrderId} to Recipient={Recipient}", orderId, recipient);
        return $"Notification delivered to {recipient} for order {orderId}.";
    }
}
