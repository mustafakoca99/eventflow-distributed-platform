namespace EventFlow.Contracts.Events;

public static class EventTypes
{
    public const string OrderCreated = "order.created";
    public const string OrderCancelled = "order.cancelled";
    public const string InventoryReserved = "inventory.reserved";
    public const string InventoryFailed = "inventory.failed";
    public const string PaymentRequested = "payment.requested";
    public const string PaymentSucceeded = "payment.succeeded";
    public const string PaymentFailed = "payment.failed";
    public const string NotificationSend = "notification.send";
    public const string NotificationSent = "notification.sent";
}

public static class EventRouting
{
    public const string ExchangeName = "eventflow.events";
    public const string RetryExchangeName = "eventflow.retry";
    public const string DeadLetterExchangeName = "eventflow.dlx";

    public const string OrderQueue = "eventflow.orders.queue";
    public const string PaymentQueue = "eventflow.payments.queue";
    public const string NotificationQueue = "eventflow.notifications.queue";
    public const string DeadLetterQueue = "eventflow.dlq";
}

public sealed record EventEnvelope
{
    public Guid EventId { get; init; } = Guid.NewGuid();
    public required string EventType { get; init; }
    public required string Source { get; init; }
    public string CorrelationId { get; init; } = Guid.NewGuid().ToString("N");
    public string? CausationId { get; init; }
    public required string IdempotencyKey { get; init; }
    public required string RoutingKey { get; init; }
    public string SchemaVersion { get; init; } = "1.0";
    public DateTimeOffset OccurredAtUtc { get; init; } = DateTimeOffset.UtcNow;
    public required string PayloadJson { get; init; }
    public Dictionary<string, string> Headers { get; init; } = new();
    public int RetryCount { get; init; }
    public int MaxRetries { get; init; } = 3;
}
