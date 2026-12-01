using EventFlow.Domain.Enums;
using EventFlow.Domain.Exceptions;

namespace EventFlow.Domain.Entities;

public sealed class DeadLetterMessage
{
    public Guid Id { get; private set; }
    public Guid OriginalEventId { get; private set; }
    public string EventType { get; private set; } = string.Empty;
    public string Source { get; private set; } = string.Empty;
    public string RoutingKey { get; private set; } = string.Empty;
    public string ConsumerName { get; private set; } = string.Empty;
    public string PayloadJson { get; private set; } = "{}";
    public string ErrorMessage { get; private set; } = string.Empty;
    public string? StackTrace { get; private set; }
    public int FailureCount { get; private set; }
    public DeadLetterStatus Status { get; private set; }
    public DateTimeOffset FailedAtUtc { get; private set; }
    public DateTimeOffset? ReplayedAtUtc { get; private set; }
    public string? ReplayedBy { get; private set; }
    public string? ReplayReason { get; private set; }

    private DeadLetterMessage() { }

    public static DeadLetterMessage Create(
        Guid originalEventId,
        string eventType,
        string source,
        string routingKey,
        string consumerName,
        string payloadJson,
        string errorMessage,
        string? stackTrace,
        int failureCount,
        DateTimeOffset? failedAtUtc = null)
    {
        return new DeadLetterMessage
        {
            Id = Guid.NewGuid(),
            OriginalEventId = originalEventId,
            EventType = eventType,
            Source = source,
            RoutingKey = routingKey,
            ConsumerName = consumerName,
            PayloadJson = payloadJson,
            ErrorMessage = errorMessage,
            StackTrace = stackTrace,
            FailureCount = Math.Max(1, failureCount),
            Status = DeadLetterStatus.Active,
            FailedAtUtc = failedAtUtc ?? DateTimeOffset.UtcNow
        };
    }

    public void MarkReplayed(string replayedBy, string? reason = null, DateTimeOffset? replayedAtUtc = null)
    {
        if (Status != DeadLetterStatus.Active)
            throw new InvalidStateTransitionException(nameof(DeadLetterMessage), Status.ToString(), DeadLetterStatus.Replayed.ToString());

        Status = DeadLetterStatus.Replayed;
        ReplayedBy = string.IsNullOrWhiteSpace(replayedBy) ? "system" : replayedBy.Trim();
        ReplayReason = reason;
        ReplayedAtUtc = replayedAtUtc ?? DateTimeOffset.UtcNow;
    }

    public void Discard(string actor, string? reason = null)
    {
        if (Status != DeadLetterStatus.Active)
            throw new InvalidStateTransitionException(nameof(DeadLetterMessage), Status.ToString(), DeadLetterStatus.Discarded.ToString());

        Status = DeadLetterStatus.Discarded;
        ReplayedBy = string.IsNullOrWhiteSpace(actor) ? "system" : actor.Trim();
        ReplayReason = reason;
        ReplayedAtUtc = DateTimeOffset.UtcNow;
    }
}
