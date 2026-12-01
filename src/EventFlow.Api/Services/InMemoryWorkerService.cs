using System.Diagnostics;
using System.Text.Json;
using EventFlow.Application.Abstractions;
using EventFlow.Application.Services;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Requests;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;
using EventFlow.Infrastructure.Messaging;
using EventFlow.Infrastructure.Observability;

namespace EventFlow.Api.Services;

/// <summary>
/// Standalone Docker-free worker loop that consumes from InMemoryMessageBroker so the full
/// Order -> Payment -> Notification -> Retry -> DLQ -> Replay flow works locally without RabbitMQ.
/// </summary>
public sealed class InMemoryWorkerBackgroundService : BackgroundService
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);
    private static readonly TimeSpan ConsumerIdempotencyTtl = TimeSpan.FromHours(24);

    private readonly InMemoryMessageBroker _broker;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<InMemoryWorkerBackgroundService> _logger;

    public InMemoryWorkerBackgroundService(
        InMemoryMessageBroker broker,
        IServiceScopeFactory scopeFactory,
        ILogger<InMemoryWorkerBackgroundService> logger)
    {
        _broker = broker;
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("InMemoryWorkerBackgroundService active (standalone Docker-free mode).");

        await foreach (var (routingKey, envelope) in _broker.Reader.ReadAllAsync(stoppingToken))
        {
            _ = Task.Run(() => ProcessMessageAsync(routingKey, envelope, stoppingToken), stoppingToken);
        }
    }

    private async Task ProcessMessageAsync(string routingKey, EventEnvelope envelope, CancellationToken ct)
    {
        var consumerName = ResolveConsumer(routingKey);

        using var scope = _scopeFactory.CreateScope();
        var sp = scope.ServiceProvider;

        var eventRepo = sp.GetRequiredService<IEventRepository>();
        var dlqRepo = sp.GetRequiredService<IDeadLetterRepository>();
        var auditRepo = sp.GetRequiredService<IAuditLogRepository>();
        var idempotencyStore = sp.GetRequiredService<IIdempotencyStore>();
        var retryPolicy = sp.GetRequiredService<IRetryPolicy>();
        var uow = sp.GetRequiredService<IUnitOfWork>();
        var notifier = sp.GetRequiredService<IRealtimeNotifier>();
        var ingestion = sp.GetRequiredService<EventIngestionService>();
        var clock = sp.GetRequiredService<IClock>();

        var acquired = await idempotencyStore.TryAcquireAsync(envelope.IdempotencyKey, envelope.EventId, consumerName, ConsumerIdempotencyTtl, ct);
        if (!acquired)
            return;

        var sw = Stopwatch.StartNew();
        var eventEntity = await eventRepo.GetByIdAsync(envelope.EventId, ct);

        try
        {
            if (eventEntity is not null && eventEntity.Status != EventStatus.Processed)
            {
                eventEntity.MarkProcessing();
                await auditRepo.AddAsync(AuditLog.Create(
                    envelope.EventId,
                    envelope.CorrelationId,
                    "WORKER_PROCESSING_STARTED",
                    consumerName,
                    $"{consumerName} picked up '{envelope.EventType}' (Attempt {envelope.RetryCount + 1}).",
                    AuditSeverity.Info,
                    clock.UtcNow), ct);
                await uow.SaveChangesAsync(ct);
            }

            await notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                envelope.EventId,
                envelope.EventType,
                envelope.Source,
                envelope.CorrelationId,
                EventStatus.Processing.ToString(),
                consumerName,
                $"Processing {envelope.EventType} (attempt {envelope.RetryCount + 1})",
                envelope.RetryCount,
                clock.UtcNow), ct);

            var outcome = await ExecuteConsumerLogicAsync(consumerName, envelope, ingestion, ct);
            sw.Stop();

            eventEntity?.MarkProcessed(clock.UtcNow);
            await auditRepo.AddAsync(AuditLog.Create(
                envelope.EventId,
                envelope.CorrelationId,
                "WORKER_PROCESSED",
                consumerName,
                $"{outcome} ({sw.ElapsedMilliseconds} ms)",
                AuditSeverity.Info,
                clock.UtcNow), ct);
            await uow.SaveChangesAsync(ct);

            EventFlowTelemetry.EventsProcessed.Add(1, new KeyValuePair<string, object?>("worker", consumerName));
            EventFlowTelemetry.ProcessingDurationMs.Record(sw.Elapsed.TotalMilliseconds, new KeyValuePair<string, object?>("worker", consumerName));

            await notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                envelope.EventId,
                envelope.EventType,
                envelope.Source,
                envelope.CorrelationId,
                EventStatus.Processed.ToString(),
                consumerName,
                outcome,
                envelope.RetryCount,
                clock.UtcNow), ct);
        }
        catch (Exception ex)
        {
            sw.Stop();
            var now = clock.UtcNow;

            if (retryPolicy.ShouldRetry(envelope.RetryCount, envelope.MaxRetries))
            {
                var nextAttempt = envelope.RetryCount + 1;
                var delay = retryPolicy.CalculateDelay(nextAttempt);

                await idempotencyStore.ReleaseAsync(envelope.IdempotencyKey, consumerName, ct);

                if (eventEntity is not null && eventEntity.CanRetry())
                    eventEntity.ScheduleRetry(ex.Message, delay, now);

                await auditRepo.AddAsync(AuditLog.Create(
                    envelope.EventId,
                    envelope.CorrelationId,
                    "WORKER_RETRY_SCHEDULED",
                    consumerName,
                    $"Attempt {nextAttempt}/{envelope.MaxRetries} failed: {ex.Message}. Exponential backoff: {delay.TotalSeconds:F1}s.",
                    AuditSeverity.Warning,
                    now), ct);
                await uow.SaveChangesAsync(ct);

                await _broker.PublishRetryAsync(envelope with { RetryCount = nextAttempt }, delay, ct);

                await notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                    envelope.EventId,
                    envelope.EventType,
                    envelope.Source,
                    envelope.CorrelationId,
                    EventStatus.Retrying.ToString(),
                    consumerName,
                    $"Retry {nextAttempt}/{envelope.MaxRetries} scheduled in {delay.TotalSeconds:F1}s: {ex.Message}",
                    nextAttempt,
                    now), ct);
            }
            else
            {
                eventEntity?.MoveToDeadLetter(ex.Message);

                var dlq = DeadLetterMessage.Create(
                    envelope.EventId,
                    envelope.EventType,
                    envelope.Source,
                    envelope.RoutingKey,
                    consumerName,
                    envelope.PayloadJson,
                    ex.Message,
                    ex.StackTrace,
                    envelope.RetryCount + 1,
                    now);

                await dlqRepo.AddAsync(dlq, ct);
                await auditRepo.AddAsync(AuditLog.Create(
                    envelope.EventId,
                    envelope.CorrelationId,
                    "MOVED_TO_DEAD_LETTER",
                    consumerName,
                    $"Exhausted {envelope.MaxRetries} retries. Routed to DLQ ({dlq.Id}): {ex.Message}",
                    AuditSeverity.Critical,
                    now), ct);
                await uow.SaveChangesAsync(ct);

                await _broker.PublishDeadLetterAsync(envelope, consumerName, ex.Message, ct);

                await notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                    envelope.EventId,
                    envelope.EventType,
                    envelope.Source,
                    envelope.CorrelationId,
                    EventStatus.DeadLettered.ToString(),
                    "Dead Letter Queue",
                    $"Moved to DLQ after {envelope.RetryCount + 1} failures: {ex.Message}",
                    envelope.RetryCount,
                    now), ct);
            }
        }
    }

    private static string ResolveConsumer(string routingKey) => routingKey switch
    {
        var k when k.StartsWith("payment.", StringComparison.OrdinalIgnoreCase) => "PaymentWorker",
        var k when k.StartsWith("notification.", StringComparison.OrdinalIgnoreCase) => "NotificationWorker",
        _ => "OrderWorker"
    };

    private static async Task<string> ExecuteConsumerLogicAsync(
        string consumerName,
        EventEnvelope envelope,
        EventIngestionService ingestion,
        CancellationToken ct)
    {
        await Task.Delay(Random.Shared.Next(250, 500), ct);

        if (consumerName == "OrderWorker" && envelope.EventType.Equals(EventTypes.OrderCreated, StringComparison.OrdinalIgnoreCase))
        {
            var payload = JsonSerializer.Deserialize<OrderCreatedPayload>(envelope.PayloadJson, SerializerOptions)
                ?? throw new InvalidOperationException("OrderCreated payload invalid.");

            if (payload.SimulateFailure &&
                !envelope.Headers.ContainsKey("x-replayed-from-dlq") &&
                (string.IsNullOrWhiteSpace(payload.FailureStage) || payload.FailureStage.Equals("order", StringComparison.OrdinalIgnoreCase)))
            {
                throw new InvalidOperationException($"Simulated inventory lock timeout for order {payload.OrderId}.");
            }

            var itemCount = payload.Items?.Sum(i => i.Quantity) ?? 1;

            await ingestion.IngestAsync(new PublishEventRequest
            {
                EventType = EventTypes.PaymentRequested,
                Source = "OrderWorker",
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
            }, "OrderWorker", ct);

            return $"Inventory reserved ({itemCount} units) for {payload.OrderId}; dispatched payment.requested.";
        }

        if (consumerName == "PaymentWorker")
        {
            using var doc = JsonDocument.Parse(envelope.PayloadJson);
            var root = doc.RootElement;
            var orderId = root.TryGetProperty("orderId", out var o) ? o.GetString() ?? "UNKNOWN" : "UNKNOWN";
            var email = root.TryGetProperty("customerEmail", out var e) ? e.GetString() ?? "customer@eventflow.io" : "customer@eventflow.io";
            var amount = root.TryGetProperty("amount", out var a) && a.TryGetDecimal(out var dec) ? dec : 0m;
            var currency = root.TryGetProperty("currency", out var c) ? c.GetString() ?? "USD" : "USD";
            var simulateFailure = root.TryGetProperty("simulateFailure", out var sf) && sf.GetBoolean();
            var failureStage = root.TryGetProperty("failureStage", out var fs) ? fs.GetString() : null;

            if (simulateFailure &&
                !envelope.Headers.ContainsKey("x-replayed-from-dlq") &&
                string.Equals(failureStage, "payment", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException($"Simulated payment gateway 503 error for order {orderId}.");
            }

            var paymentId = $"PAY-{Guid.NewGuid().ToString("N")[..8].ToUpperInvariant()}";

            await ingestion.IngestAsync(new PublishEventRequest
            {
                EventType = EventTypes.NotificationSend,
                Source = "PaymentWorker",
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
            }, "PaymentWorker", ct);

            return $"Payment {paymentId} authorized ({amount:F2} {currency}); dispatched notification.send.";
        }

        if (consumerName == "NotificationWorker")
        {
            using var doc = JsonDocument.Parse(envelope.PayloadJson);
            var root = doc.RootElement;
            var orderId = root.TryGetProperty("orderId", out var o) ? o.GetString() ?? "UNKNOWN" : "UNKNOWN";
            var recipient = root.TryGetProperty("recipient", out var r) ? r.GetString() ?? "customer@eventflow.io" : "customer@eventflow.io";
            var simulateFailure = root.TryGetProperty("simulateFailure", out var sf) && sf.GetBoolean();
            var failureStage = root.TryGetProperty("failureStage", out var fs) ? fs.GetString() : null;

            if (simulateFailure &&
                !envelope.Headers.ContainsKey("x-replayed-from-dlq") &&
                string.Equals(failureStage, "notification", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException($"Simulated SMTP provider rate-limit failure for {recipient}.");
            }

            return $"Notification delivered to {recipient} for order {orderId}.";
        }

        return $"{consumerName} processed '{envelope.EventType}' successfully.";
    }
}
