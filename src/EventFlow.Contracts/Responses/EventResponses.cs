namespace EventFlow.Contracts.Responses;

public sealed record PublishEventResponse(
    Guid EventId,
    string EventType,
    string Status,
    string CorrelationId,
    string IdempotencyKey,
    string RoutingKey,
    bool IsDuplicate,
    DateTimeOffset AcceptedAtUtc);

public sealed record EventSummaryDto(
    Guid Id,
    string EventType,
    string Source,
    string CorrelationId,
    string IdempotencyKey,
    string RoutingKey,
    string Status,
    int RetryCount,
    int MaxRetries,
    string? LastError,
    DateTimeOffset OccurredAtUtc,
    DateTimeOffset? ProcessedAtUtc);

public sealed record EventDetailDto(
    Guid Id,
    string EventType,
    string Source,
    string CorrelationId,
    string? CausationId,
    string IdempotencyKey,
    string RoutingKey,
    string SchemaVersion,
    string PayloadJson,
    string HeadersJson,
    string Status,
    int RetryCount,
    int MaxRetries,
    string? LastError,
    DateTimeOffset OccurredAtUtc,
    DateTimeOffset? PublishedAtUtc,
    DateTimeOffset? ProcessedAtUtc,
    IReadOnlyList<AuditLogDto> AuditTrail);

public sealed record DeadLetterDto(
    Guid Id,
    Guid OriginalEventId,
    string EventType,
    string Source,
    string RoutingKey,
    string ConsumerName,
    string PayloadJson,
    string ErrorMessage,
    string? StackTrace,
    int FailureCount,
    string Status,
    DateTimeOffset FailedAtUtc,
    DateTimeOffset? ReplayedAtUtc,
    string? ReplayedBy);

public sealed record AuditLogDto(
    Guid Id,
    Guid? EventId,
    string CorrelationId,
    string Action,
    string Actor,
    string Details,
    string Severity,
    DateTimeOffset CreatedAtUtc);

public sealed record RoutingRuleDto(
    Guid Id,
    string Name,
    string EventTypePattern,
    string TargetExchange,
    string TargetRoutingKey,
    string TargetConsumer,
    int Priority,
    bool IsEnabled,
    DateTimeOffset CreatedAtUtc);

public sealed record EventStatusBreakdownDto(
    string Status,
    int Count);

public sealed record TimeSeriesPointDto(
    string Bucket,
    int Total,
    int Succeeded,
    int Failed);

public sealed record DashboardMetricsDto(
    long TotalEvents,
    long ProcessedEvents,
    long FailedEvents,
    long RetryingEvents,
    long PendingOutboxCount,
    long ActiveDeadLetters,
    double FailureRatePercent,
    double AverageProcessingTimeMs,
    IReadOnlyList<EventStatusBreakdownDto> StatusBreakdown,
    IReadOnlyList<TimeSeriesPointDto> ThroughputTimeline);

public sealed record RealtimeEventNotification(
    Guid EventId,
    string EventType,
    string Source,
    string CorrelationId,
    string Status,
    string Stage,
    string Message,
    int RetryCount,
    DateTimeOffset TimestampUtc);
