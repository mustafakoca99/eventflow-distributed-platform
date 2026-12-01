using EventFlow.Domain.Enums;
using EventFlow.Domain.Exceptions;

namespace EventFlow.Domain.Entities;

public sealed class EventMessage
{
    public Guid Id { get; private set; }
    public string EventType { get; private set; } = string.Empty;
    public string Source { get; private set; } = string.Empty;
    public string CorrelationId { get; private set; } = string.Empty;
    public string? CausationId { get; private set; }
    public string IdempotencyKey { get; private set; } = string.Empty;
    public string RoutingKey { get; private set; } = string.Empty;
    public string SchemaVersion { get; private set; } = "1.0";
    public string PayloadJson { get; private set; } = "{}";
    public string HeadersJson { get; private set; } = "{}";
    public EventStatus Status { get; private set; }
    public int RetryCount { get; private set; }
    public int MaxRetries { get; private set; }
    public string? LastError { get; private set; }
    public DateTimeOffset OccurredAtUtc { get; private set; }
    public DateTimeOffset? PublishedAtUtc { get; private set; }
    public DateTimeOffset? ProcessedAtUtc { get; private set; }
    public DateTimeOffset? NextRetryAtUtc { get; private set; }

    private EventMessage() { }

    public static EventMessage Create(
        string eventType,
        string source,
        string correlationId,
        string idempotencyKey,
        string routingKey,
        string payloadJson,
        string headersJson = "{}",
        string? causationId = null,
        string schemaVersion = "1.0",
        int maxRetries = 3,
        Guid? id = null,
        DateTimeOffset? occurredAtUtc = null)
    {
        if (string.IsNullOrWhiteSpace(eventType))
            throw new DomainException("INVALID_EVENT_TYPE", "EventType is required.");
        if (string.IsNullOrWhiteSpace(source))
            throw new DomainException("INVALID_SOURCE", "Source is required.");
        if (string.IsNullOrWhiteSpace(idempotencyKey))
            throw new DomainException("INVALID_IDEMPOTENCY_KEY", "IdempotencyKey is required.");
        if (string.IsNullOrWhiteSpace(routingKey))
            throw new DomainException("INVALID_ROUTING_KEY", "RoutingKey is required.");
        if (maxRetries is < 0 or > 10)
            throw new DomainException("INVALID_MAX_RETRIES", "MaxRetries must be between 0 and 10.");

        return new EventMessage
        {
            Id = id ?? Guid.NewGuid(),
            EventType = eventType.Trim(),
            Source = source.Trim(),
            CorrelationId = string.IsNullOrWhiteSpace(correlationId) ? Guid.NewGuid().ToString("N") : correlationId.Trim(),
            CausationId = string.IsNullOrWhiteSpace(causationId) ? null : causationId.Trim(),
            IdempotencyKey = idempotencyKey.Trim(),
            RoutingKey = routingKey.Trim(),
            SchemaVersion = string.IsNullOrWhiteSpace(schemaVersion) ? "1.0" : schemaVersion.Trim(),
            PayloadJson = string.IsNullOrWhiteSpace(payloadJson) ? "{}" : payloadJson,
            HeadersJson = string.IsNullOrWhiteSpace(headersJson) ? "{}" : headersJson,
            Status = EventStatus.Pending,
            RetryCount = 0,
            MaxRetries = maxRetries,
            OccurredAtUtc = occurredAtUtc ?? DateTimeOffset.UtcNow
        };
    }

    public void MarkQueued(DateTimeOffset? timestampUtc = null)
    {
        if (Status is EventStatus.Processed or EventStatus.Cancelled)
            throw new InvalidStateTransitionException(nameof(EventMessage), Status.ToString(), EventStatus.Queued.ToString());

        Status = EventStatus.Queued;
        PublishedAtUtc = timestampUtc ?? DateTimeOffset.UtcNow;
    }

    public void MarkProcessing()
    {
        if (Status is EventStatus.Processed or EventStatus.Cancelled)
            throw new InvalidStateTransitionException(nameof(EventMessage), Status.ToString(), EventStatus.Processing.ToString());

        Status = EventStatus.Processing;
    }

    public void MarkProcessed(DateTimeOffset? timestampUtc = null)
    {
        if (Status is EventStatus.Cancelled)
            throw new InvalidStateTransitionException(nameof(EventMessage), Status.ToString(), EventStatus.Processed.ToString());

        Status = EventStatus.Processed;
        ProcessedAtUtc = timestampUtc ?? DateTimeOffset.UtcNow;
        LastError = null;
        NextRetryAtUtc = null;
    }

    public bool CanRetry() => RetryCount < MaxRetries;

    public void ScheduleRetry(string error, TimeSpan backoffDelay, DateTimeOffset? nowUtc = null)
    {
        if (!CanRetry())
            throw new InvalidStateTransitionException(nameof(EventMessage), Status.ToString(), EventStatus.Retrying.ToString());

        var now = nowUtc ?? DateTimeOffset.UtcNow;
        RetryCount++;
        Status = EventStatus.Retrying;
        LastError = error;
        NextRetryAtUtc = now.Add(backoffDelay);
    }

    public void MoveToDeadLetter(string error)
    {
        Status = EventStatus.DeadLettered;
        LastError = error;
        NextRetryAtUtc = null;
    }

    public void ResetForReplay(bool resetRetryCount = true)
    {
        if (Status is not (EventStatus.DeadLettered or EventStatus.Retrying or EventStatus.Pending))
            throw new InvalidStateTransitionException(nameof(EventMessage), Status.ToString(), EventStatus.Pending.ToString());

        if (resetRetryCount)
            RetryCount = 0;

        Status = EventStatus.Pending;
        LastError = null;
        NextRetryAtUtc = null;
        ProcessedAtUtc = null;
    }

    public double? GetProcessingDurationMs()
    {
        if (ProcessedAtUtc is null) return null;
        return Math.Max(0, (ProcessedAtUtc.Value - OccurredAtUtc).TotalMilliseconds);
    }
}
