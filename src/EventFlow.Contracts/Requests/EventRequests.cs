namespace EventFlow.Contracts.Requests;

public sealed record PublishEventRequest
{
    public required string EventType { get; init; }
    public required string Source { get; init; }
    public string? CorrelationId { get; init; }
    public string? CausationId { get; init; }
    public string? IdempotencyKey { get; init; }
    public string? RoutingKey { get; init; }
    public string SchemaVersion { get; init; } = "1.0";
    public required object Payload { get; init; }
    public Dictionary<string, string>? Headers { get; init; }
    public int MaxRetries { get; init; } = 3;
}

public sealed record ReplayDeadLetterRequest
{
    public string? ReplayedBy { get; init; }
    public string? Reason { get; init; }
    public bool ResetRetryCount { get; init; } = true;
}

public sealed record CreateRoutingRuleRequest
{
    public required string Name { get; init; }
    public required string EventTypePattern { get; init; }
    public required string TargetExchange { get; init; }
    public required string TargetRoutingKey { get; init; }
    public required string TargetConsumer { get; init; }
    public int Priority { get; init; } = 100;
    public bool IsEnabled { get; init; } = true;
}

public sealed record SimulateEcommerceOrderRequest
{
    public string? CustomerId { get; init; }
    public string? CustomerEmail { get; init; }
    public decimal TotalAmount { get; init; } = 249.90m;
    public string Currency { get; init; } = "USD";
    public bool SimulateFailure { get; init; }
    public string? FailureStage { get; init; }
}
