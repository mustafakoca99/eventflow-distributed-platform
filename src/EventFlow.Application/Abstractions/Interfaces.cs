using EventFlow.Contracts.Events;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;

namespace EventFlow.Application.Abstractions;

public interface IClock
{
    DateTimeOffset UtcNow { get; }
}

public interface IUnitOfWork
{
    Task<int> SaveChangesAsync(CancellationToken cancellationToken = default);
}

public interface IEventRepository
{
    Task AddAsync(EventMessage eventMessage, CancellationToken cancellationToken = default);
    Task<EventMessage?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default);
    Task<EventMessage?> GetByIdempotencyKeyAsync(string idempotencyKey, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<EventMessage>> ListAsync(
        EventStatus? status = null,
        string? eventType = null,
        string? correlationId = null,
        int take = 50,
        CancellationToken cancellationToken = default);
    Task<IReadOnlyList<EventMessage>> GetRecentAsync(DateTimeOffset sinceUtc, CancellationToken cancellationToken = default);
}

public interface IOutboxRepository
{
    Task AddAsync(OutboxMessage message, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<OutboxMessage>> GetPendingBatchAsync(int batchSize, DateTimeOffset nowUtc, CancellationToken cancellationToken = default);
    Task<long> CountPendingAsync(CancellationToken cancellationToken = default);
}

public interface IDeadLetterRepository
{
    Task AddAsync(DeadLetterMessage message, CancellationToken cancellationToken = default);
    Task<DeadLetterMessage?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<DeadLetterMessage>> ListAsync(DeadLetterStatus? status = null, int take = 50, CancellationToken cancellationToken = default);
    Task<long> CountActiveAsync(CancellationToken cancellationToken = default);
}

public interface IRoutingRuleRepository
{
    Task AddAsync(RoutingRule rule, CancellationToken cancellationToken = default);
    Task<RoutingRule?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<RoutingRule>> GetActiveRulesOrderedAsync(CancellationToken cancellationToken = default);
    Task<IReadOnlyList<RoutingRule>> ListAllAsync(CancellationToken cancellationToken = default);
}

public interface IAuditLogRepository
{
    Task AddAsync(AuditLog log, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<AuditLog>> GetByEventIdAsync(Guid eventId, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<AuditLog>> ListRecentAsync(string? correlationId = null, int take = 100, CancellationToken cancellationToken = default);
}

public interface IMessageBroker
{
    Task PublishAsync(
        string exchange,
        string routingKey,
        EventEnvelope envelope,
        CancellationToken cancellationToken = default);

    Task PublishRetryAsync(
        EventEnvelope envelope,
        TimeSpan delay,
        CancellationToken cancellationToken = default);

    Task PublishDeadLetterAsync(
        EventEnvelope envelope,
        string consumerName,
        string errorMessage,
        CancellationToken cancellationToken = default);
}

public interface IIdempotencyStore
{
    Task<bool> TryAcquireAsync(
        string key,
        Guid eventId,
        string consumerName,
        TimeSpan ttl,
        CancellationToken cancellationToken = default);

    Task<bool> ExistsAsync(string key, string consumerName, CancellationToken cancellationToken = default);
    Task ReleaseAsync(string key, string consumerName, CancellationToken cancellationToken = default);
}

public interface IRealtimeNotifier
{
    Task NotifyEventUpdateAsync(RealtimeEventNotification notification, CancellationToken cancellationToken = default);
}

public interface IRetryPolicy
{
    bool ShouldRetry(int currentRetryCount, int maxRetries);
    TimeSpan CalculateDelay(int retryAttempt);
}
