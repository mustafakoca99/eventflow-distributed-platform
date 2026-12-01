namespace EventFlow.Contracts.Events;

public sealed record OrderLineItem(
    string Sku,
    string ProductName,
    int Quantity,
    decimal UnitPrice);

public sealed record OrderCreatedPayload(
    string OrderId,
    string CustomerId,
    string CustomerEmail,
    decimal TotalAmount,
    string Currency,
    IReadOnlyList<OrderLineItem> Items,
    bool SimulateFailure = false,
    string? FailureStage = null);

public sealed record InventoryReservedPayload(
    string OrderId,
    string ReservationId,
    int ReservedItemCount,
    DateTimeOffset ReservedAtUtc);

public sealed record PaymentProcessedPayload(
    string OrderId,
    string PaymentId,
    decimal Amount,
    string Currency,
    string Status,
    DateTimeOffset ProcessedAtUtc);

public sealed record NotificationDispatchedPayload(
    string OrderId,
    string Recipient,
    string Channel,
    string Template,
    string Message,
    DateTimeOffset SentAtUtc);
