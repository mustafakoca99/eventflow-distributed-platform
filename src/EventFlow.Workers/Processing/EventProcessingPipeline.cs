using System.Diagnostics;
using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;
using EventFlow.Infrastructure.Observability;
using Microsoft.Extensions.Logging;

namespace EventFlow.Workers.Processing;

public interface IEventWorkerHandler
{
    string ConsumerName { get; }
    string QueueName { get; }
    Task<string> HandleAsync(EventEnvelope envelope, CancellationToken cancellationToken = default);
}

public sealed class EventProcessingPipeline
{
    private static readonly TimeSpan ConsumerIdempotencyTtl = TimeSpan.FromHours(24);

    private readonly IEventRepository _eventRepository;
    private readonly IDeadLetterRepository _deadLetterRepository;
    private readonly IAuditLogRepository _auditRepository;
    private readonly IIdempotencyStore _idempotencyStore;
    private readonly IMessageBroker _messageBroker;
    private readonly IRetryPolicy _retryPolicy;
    private readonly IUnitOfWork _unitOfWork;
    private readonly IRealtimeNotifier _notifier;
    private readonly IClock _clock;
    private readonly ILogger<EventProcessingPipeline> _logger;

    public EventProcessingPipeline(
        IEventRepository eventRepository,
        IDeadLetterRepository deadLetterRepository,
        IAuditLogRepository auditRepository,
        IIdempotencyStore idempotencyStore,
        IMessageBroker messageBroker,
        IRetryPolicy retryPolicy,
        IUnitOfWork unitOfWork,
        IRealtimeNotifier notifier,
        IClock clock,
        ILogger<EventProcessingPipeline> logger)
    {
        _eventRepository = eventRepository;
        _deadLetterRepository = deadLetterRepository;
        _auditRepository = auditRepository;
        _idempotencyStore = idempotencyStore;
        _messageBroker = messageBroker;
        _retryPolicy = retryPolicy;
        _unitOfWork = unitOfWork;
        _notifier = notifier;
        _clock = clock;
        _logger = logger;
    }

    public async Task ExecuteAsync(
        EventEnvelope envelope,
        IEventWorkerHandler handler,
        CancellationToken cancellationToken = default)
    {
        using var activity = EventFlowTelemetry.ActivitySource.StartActivity($"worker.consume.{handler.ConsumerName}", ActivityKind.Consumer);
        activity?.SetTag("event.id", envelope.EventId.ToString());
        activity?.SetTag("event.type", envelope.EventType);
        activity?.SetTag("event.correlation_id", envelope.CorrelationId);
        activity?.SetTag("worker.name", handler.ConsumerName);

        var acquired = await _idempotencyStore.TryAcquireAsync(
            envelope.IdempotencyKey,
            envelope.EventId,
            handler.ConsumerName,
            ConsumerIdempotencyTtl,
            cancellationToken);

        if (!acquired)
        {
            _logger.LogWarning(
                "Consumer {Consumer} skipped duplicate EventId={EventId} Key={Key}",
                handler.ConsumerName, envelope.EventId, envelope.IdempotencyKey);
            return;
        }

        var sw = Stopwatch.StartNew();
        var eventEntity = await _eventRepository.GetByIdAsync(envelope.EventId, cancellationToken);

        try
        {
            if (eventEntity is not null && eventEntity.Status is not EventStatus.Processed)
            {
                eventEntity.MarkProcessing();
                await _auditRepository.AddAsync(AuditLog.Create(
                    envelope.EventId,
                    envelope.CorrelationId,
                    "WORKER_PROCESSING_STARTED",
                    handler.ConsumerName,
                    $"{handler.ConsumerName} picked up '{envelope.EventType}' (Attempt {envelope.RetryCount + 1}).",
                    AuditSeverity.Info,
                    _clock.UtcNow), cancellationToken);
                await _unitOfWork.SaveChangesAsync(cancellationToken);
            }

            await _notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                envelope.EventId,
                envelope.EventType,
                envelope.Source,
                envelope.CorrelationId,
                EventStatus.Processing.ToString(),
                handler.ConsumerName,
                $"Processing {envelope.EventType} (attempt {envelope.RetryCount + 1})",
                envelope.RetryCount,
                _clock.UtcNow), cancellationToken);

            var outcomeMessage = await handler.HandleAsync(envelope, cancellationToken);

            sw.Stop();

            if (eventEntity is not null)
            {
                eventEntity.MarkProcessed(_clock.UtcNow);
            }

            await _auditRepository.AddAsync(AuditLog.Create(
                envelope.EventId,
                envelope.CorrelationId,
                "WORKER_PROCESSED",
                handler.ConsumerName,
                $"{outcomeMessage} ({sw.ElapsedMilliseconds} ms)",
                AuditSeverity.Info,
                _clock.UtcNow), cancellationToken);
            await _unitOfWork.SaveChangesAsync(cancellationToken);

            EventFlowTelemetry.EventsProcessed.Add(1,
                new KeyValuePair<string, object?>("worker", handler.ConsumerName),
                new KeyValuePair<string, object?>("event.type", envelope.EventType));
            EventFlowTelemetry.ProcessingDurationMs.Record(sw.Elapsed.TotalMilliseconds,
                new KeyValuePair<string, object?>("worker", handler.ConsumerName));

            await _notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                envelope.EventId,
                envelope.EventType,
                envelope.Source,
                envelope.CorrelationId,
                EventStatus.Processed.ToString(),
                handler.ConsumerName,
                outcomeMessage,
                envelope.RetryCount,
                _clock.UtcNow), cancellationToken);
        }
        catch (Exception ex)
        {
            sw.Stop();
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);

            await HandleFailureAsync(envelope, eventEntity, handler, ex, cancellationToken);
        }
    }

    private async Task HandleFailureAsync(
        EventEnvelope envelope,
        EventMessage? eventEntity,
        IEventWorkerHandler handler,
        Exception ex,
        CancellationToken cancellationToken)
    {
        var now = _clock.UtcNow;

        if (_retryPolicy.ShouldRetry(envelope.RetryCount, envelope.MaxRetries))
        {
            var nextAttempt = envelope.RetryCount + 1;
            var delay = _retryPolicy.CalculateDelay(nextAttempt);

            // Release idempotency lock so the retry attempt can execute
            await _idempotencyStore.ReleaseAsync(envelope.IdempotencyKey, handler.ConsumerName, cancellationToken);

            if (eventEntity is not null && eventEntity.CanRetry())
            {
                eventEntity.ScheduleRetry(ex.Message, delay, now);
            }

            var retryEnvelope = envelope with { RetryCount = nextAttempt };
            await _messageBroker.PublishRetryAsync(retryEnvelope, delay, cancellationToken);

            await _auditRepository.AddAsync(AuditLog.Create(
                envelope.EventId,
                envelope.CorrelationId,
                "WORKER_RETRY_SCHEDULED",
                handler.ConsumerName,
                $"Attempt {nextAttempt}/{envelope.MaxRetries} failed: {ex.Message}. Exponential backoff: {delay.TotalSeconds:F1}s.",
                AuditSeverity.Warning,
                now), cancellationToken);
            await _unitOfWork.SaveChangesAsync(cancellationToken);

            EventFlowTelemetry.EventsRetried.Add(1,
                new KeyValuePair<string, object?>("worker", handler.ConsumerName),
                new KeyValuePair<string, object?>("event.type", envelope.EventType));

            await _notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                envelope.EventId,
                envelope.EventType,
                envelope.Source,
                envelope.CorrelationId,
                EventStatus.Retrying.ToString(),
                handler.ConsumerName,
                $"Retry {nextAttempt}/{envelope.MaxRetries} scheduled in {delay.TotalSeconds:F1}s: {ex.Message}",
                nextAttempt,
                now), cancellationToken);

            _logger.LogWarning(ex,
                "{Consumer} failed EventId={EventId}; scheduled retry {Attempt}/{Max} in {DelayMs}ms.",
                handler.ConsumerName, envelope.EventId, nextAttempt, envelope.MaxRetries, (int)delay.TotalMilliseconds);
        }
        else
        {
            if (eventEntity is not null)
            {
                eventEntity.MoveToDeadLetter(ex.Message);
            }

            var deadLetter = DeadLetterMessage.Create(
                originalEventId: envelope.EventId,
                eventType: envelope.EventType,
                source: envelope.Source,
                routingKey: envelope.RoutingKey,
                consumerName: handler.ConsumerName,
                payloadJson: envelope.PayloadJson,
                errorMessage: ex.Message,
                stackTrace: ex.StackTrace,
                failureCount: envelope.RetryCount + 1,
                failedAtUtc: now);

            await _deadLetterRepository.AddAsync(deadLetter, cancellationToken);
            await _auditRepository.AddAsync(AuditLog.Create(
                envelope.EventId,
                envelope.CorrelationId,
                "MOVED_TO_DEAD_LETTER",
                handler.ConsumerName,
                $"Exhausted {envelope.MaxRetries} retries. Routed to DLQ ({deadLetter.Id}): {ex.Message}",
                AuditSeverity.Critical,
                now), cancellationToken);
            await _unitOfWork.SaveChangesAsync(cancellationToken);

            await _messageBroker.PublishDeadLetterAsync(envelope, handler.ConsumerName, ex.Message, cancellationToken);

            EventFlowTelemetry.EventsFailed.Add(1,
                new KeyValuePair<string, object?>("worker", handler.ConsumerName),
                new KeyValuePair<string, object?>("event.type", envelope.EventType));

            await _notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
                envelope.EventId,
                envelope.EventType,
                envelope.Source,
                envelope.CorrelationId,
                EventStatus.DeadLettered.ToString(),
                "Dead Letter Queue",
                $"Moved to DLQ after {envelope.RetryCount + 1} failures: {ex.Message}",
                envelope.RetryCount,
                now), cancellationToken);

            _logger.LogError(ex,
                "{Consumer} exhausted retries for EventId={EventId}. Persisted DeadLetterId={DeadLetterId}.",
                handler.ConsumerName, envelope.EventId, deadLetter.Id);
        }
    }
}
