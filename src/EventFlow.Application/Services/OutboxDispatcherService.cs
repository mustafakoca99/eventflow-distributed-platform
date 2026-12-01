using System.Text.Json;
using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;
using Microsoft.Extensions.Logging;

namespace EventFlow.Application.Services;

public sealed class OutboxDispatcherService
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);

    private readonly IOutboxRepository _outboxRepository;
    private readonly IEventRepository _eventRepository;
    private readonly IAuditLogRepository _auditRepository;
    private readonly IMessageBroker _messageBroker;
    private readonly IRetryPolicy _retryPolicy;
    private readonly IUnitOfWork _unitOfWork;
    private readonly IRealtimeNotifier _notifier;
    private readonly IClock _clock;
    private readonly ILogger<OutboxDispatcherService> _logger;

    public OutboxDispatcherService(
        IOutboxRepository outboxRepository,
        IEventRepository eventRepository,
        IAuditLogRepository auditRepository,
        IMessageBroker messageBroker,
        IRetryPolicy retryPolicy,
        IUnitOfWork unitOfWork,
        IRealtimeNotifier notifier,
        IClock clock,
        ILogger<OutboxDispatcherService> logger)
    {
        _outboxRepository = outboxRepository;
        _eventRepository = eventRepository;
        _auditRepository = auditRepository;
        _messageBroker = messageBroker;
        _retryPolicy = retryPolicy;
        _unitOfWork = unitOfWork;
        _notifier = notifier;
        _clock = clock;
        _logger = logger;
    }

    public async Task<int> DispatchPendingBatchAsync(int batchSize = 25, CancellationToken cancellationToken = default)
    {
        var now = _clock.UtcNow;
        var batch = await _outboxRepository.GetPendingBatchAsync(batchSize, now, cancellationToken);
        if (batch.Count == 0)
            return 0;

        var publishedCount = 0;

        foreach (var outbox in batch)
        {
            outbox.MarkProcessing();
            try
            {
                var envelope = JsonSerializer.Deserialize<EventEnvelope>(outbox.PayloadJson, SerializerOptions)
                    ?? throw new InvalidOperationException($"Cannot deserialize EventEnvelope for outbox {outbox.Id}");

                await _messageBroker.PublishAsync(outbox.Exchange, outbox.RoutingKey, envelope, cancellationToken);

                outbox.MarkPublished(_clock.UtcNow);
                var ev = await _eventRepository.GetByIdAsync(outbox.EventId, cancellationToken);
                if (ev is not null && ev.Status is EventStatus.Pending or EventStatus.Retrying)
                {
                    ev.MarkQueued(_clock.UtcNow);
                }

                await _auditRepository.AddAsync(AuditLog.Create(
                    outbox.EventId,
                    envelope.CorrelationId,
                    "OUTBOX_PUBLISHED",
                    "outbox-dispatcher",
                    $"Published to exchange '{outbox.Exchange}' with routing key '{outbox.RoutingKey}'.",
                    AuditSeverity.Info,
                    _clock.UtcNow), cancellationToken);

                await _notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                    outbox.EventId,
                    outbox.EventType,
                    envelope.Source,
                    envelope.CorrelationId,
                    EventStatus.Queued.ToString(),
                    "RabbitMQ Broker",
                    $"Dispatched via Outbox to {outbox.RoutingKey}",
                    envelope.RetryCount,
                    _clock.UtcNow), cancellationToken);

                publishedCount++;
            }
            catch (Exception ex)
            {
                var delay = _retryPolicy.CalculateDelay(outbox.AttemptCount + 1);
                outbox.MarkAttemptFailed(ex.Message, delay, maxAttempts: 5, nowUtc: _clock.UtcNow);

                await _auditRepository.AddAsync(AuditLog.Create(
                    outbox.EventId,
                    outbox.EventId.ToString("N"),
                    "OUTBOX_PUBLISH_FAILED",
                    "outbox-dispatcher",
                    $"Attempt {outbox.AttemptCount} failed: {ex.Message}. Next retry delay: {delay.TotalSeconds:F1}s.",
                    AuditSeverity.Error,
                    _clock.UtcNow), cancellationToken);

                _logger.LogError(ex, "Failed to dispatch OutboxId={OutboxId} EventId={EventId}", outbox.Id, outbox.EventId);
            }
        }

        await _unitOfWork.SaveChangesAsync(cancellationToken);
        return publishedCount;
    }
}
