using EventFlow.Domain.Enums;

namespace EventFlow.Domain.Entities;

public sealed class OutboxMessage
{
    public Guid Id { get; private set; }
    public Guid EventId { get; private set; }
    public string EventType { get; private set; } = string.Empty;
    public string Exchange { get; private set; } = string.Empty;
    public string RoutingKey { get; private set; } = string.Empty;
    public string PayloadJson { get; private set; } = "{}";
    public OutboxStatus Status { get; private set; }
    public int AttemptCount { get; private set; }
    public string? LastError { get; private set; }
    public DateTimeOffset CreatedAtUtc { get; private set; }
    public DateTimeOffset? NextAttemptAtUtc { get; private set; }
    public DateTimeOffset? PublishedAtUtc { get; private set; }

    private OutboxMessage() { }

    public static OutboxMessage Create(
        Guid eventId,
        string eventType,
        string exchange,
        string routingKey,
        string payloadJson,
        DateTimeOffset? createdAtUtc = null)
    {
        return new OutboxMessage
        {
            Id = Guid.NewGuid(),
            EventId = eventId,
            EventType = eventType,
            Exchange = exchange,
            RoutingKey = routingKey,
            PayloadJson = payloadJson,
            Status = OutboxStatus.Pending,
            AttemptCount = 0,
            CreatedAtUtc = createdAtUtc ?? DateTimeOffset.UtcNow
        };
    }

    public void MarkProcessing()
    {
        Status = OutboxStatus.Processing;
    }

    public void MarkPublished(DateTimeOffset? timestampUtc = null)
    {
        Status = OutboxStatus.Published;
        PublishedAtUtc = timestampUtc ?? DateTimeOffset.UtcNow;
        LastError = null;
        NextAttemptAtUtc = null;
    }

    public void MarkAttemptFailed(string error, TimeSpan backoff, int maxAttempts = 5, DateTimeOffset? nowUtc = null)
    {
        var now = nowUtc ?? DateTimeOffset.UtcNow;
        AttemptCount++;
        LastError = error;

        if (AttemptCount >= maxAttempts)
        {
            Status = OutboxStatus.Failed;
            NextAttemptAtUtc = null;
        }
        else
        {
            Status = OutboxStatus.Pending;
            NextAttemptAtUtc = now.Add(backoff);
        }
    }
}
