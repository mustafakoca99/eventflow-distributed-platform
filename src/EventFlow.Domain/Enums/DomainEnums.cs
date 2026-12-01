namespace EventFlow.Domain.Enums;

public enum EventStatus
{
    Pending = 0,
    Queued = 1,
    Processing = 2,
    Processed = 3,
    Retrying = 4,
    DeadLettered = 5,
    Cancelled = 6
}

public enum OutboxStatus
{
    Pending = 0,
    Processing = 1,
    Published = 2,
    Failed = 3
}

public enum DeadLetterStatus
{
    Active = 0,
    Replayed = 1,
    Discarded = 2
}

public enum AuditSeverity
{
    Info = 0,
    Warning = 1,
    Error = 2,
    Critical = 3
}
