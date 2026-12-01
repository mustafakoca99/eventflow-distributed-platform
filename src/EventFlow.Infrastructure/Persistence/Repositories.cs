using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Events;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;
using Microsoft.EntityFrameworkCore;

namespace EventFlow.Infrastructure.Persistence;

public sealed class EventRepository(EventFlowDbContext db) : IEventRepository
{
    public async Task AddAsync(EventMessage eventMessage, CancellationToken cancellationToken = default)
        => await db.Events.AddAsync(eventMessage, cancellationToken);

    public Task<EventMessage?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default)
        => db.Events.FirstOrDefaultAsync(x => x.Id == id, cancellationToken);

    public Task<EventMessage?> GetByIdempotencyKeyAsync(string idempotencyKey, CancellationToken cancellationToken = default)
        => db.Events.FirstOrDefaultAsync(x => x.IdempotencyKey == idempotencyKey, cancellationToken);

    public async Task<IReadOnlyList<EventMessage>> ListAsync(
        EventStatus? status = null,
        string? eventType = null,
        string? correlationId = null,
        int take = 50,
        CancellationToken cancellationToken = default)
    {
        var query = db.Events.AsNoTracking().AsQueryable();

        if (status.HasValue)
            query = query.Where(x => x.Status == status.Value);
        if (!string.IsNullOrWhiteSpace(eventType))
            query = query.Where(x => x.EventType == eventType);
        if (!string.IsNullOrWhiteSpace(correlationId))
            query = query.Where(x => x.CorrelationId == correlationId);

        return await query
            .OrderByDescending(x => x.OccurredAtUtc)
            .Take(Math.Clamp(take, 1, 200))
            .ToListAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<EventMessage>> GetRecentAsync(DateTimeOffset sinceUtc, CancellationToken cancellationToken = default)
    {
        return await db.Events.AsNoTracking()
            .Where(x => x.OccurredAtUtc >= sinceUtc)
            .OrderByDescending(x => x.OccurredAtUtc)
            .ToListAsync(cancellationToken);
    }
}

public sealed class OutboxRepository(EventFlowDbContext db) : IOutboxRepository
{
    public async Task AddAsync(OutboxMessage message, CancellationToken cancellationToken = default)
        => await db.OutboxMessages.AddAsync(message, cancellationToken);

    public async Task<IReadOnlyList<OutboxMessage>> GetPendingBatchAsync(
        int batchSize,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        return await db.OutboxMessages
            .Where(x => x.Status == OutboxStatus.Pending && (x.NextAttemptAtUtc == null || x.NextAttemptAtUtc <= nowUtc))
            .OrderBy(x => x.CreatedAtUtc)
            .Take(Math.Clamp(batchSize, 1, 100))
            .ToListAsync(cancellationToken);
    }

    public Task<long> CountPendingAsync(CancellationToken cancellationToken = default)
        => db.OutboxMessages.LongCountAsync(x => x.Status == OutboxStatus.Pending, cancellationToken);
}

public sealed class DeadLetterRepository(EventFlowDbContext db) : IDeadLetterRepository
{
    public async Task AddAsync(DeadLetterMessage message, CancellationToken cancellationToken = default)
        => await db.DeadLetterMessages.AddAsync(message, cancellationToken);

    public Task<DeadLetterMessage?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default)
        => db.DeadLetterMessages.FirstOrDefaultAsync(x => x.Id == id, cancellationToken);

    public async Task<IReadOnlyList<DeadLetterMessage>> ListAsync(
        DeadLetterStatus? status = null,
        int take = 50,
        CancellationToken cancellationToken = default)
    {
        var query = db.DeadLetterMessages.AsNoTracking().AsQueryable();
        if (status.HasValue)
            query = query.Where(x => x.Status == status.Value);

        return await query
            .OrderByDescending(x => x.FailedAtUtc)
            .Take(Math.Clamp(take, 1, 200))
            .ToListAsync(cancellationToken);
    }

    public Task<long> CountActiveAsync(CancellationToken cancellationToken = default)
        => db.DeadLetterMessages.LongCountAsync(x => x.Status == DeadLetterStatus.Active, cancellationToken);
}

public sealed class RoutingRuleRepository(EventFlowDbContext db) : IRoutingRuleRepository
{
    public async Task AddAsync(RoutingRule rule, CancellationToken cancellationToken = default)
        => await db.RoutingRules.AddAsync(rule, cancellationToken);

    public Task<RoutingRule?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default)
        => db.RoutingRules.FirstOrDefaultAsync(x => x.Id == id, cancellationToken);

    public async Task<IReadOnlyList<RoutingRule>> GetActiveRulesOrderedAsync(CancellationToken cancellationToken = default)
    {
        return await db.RoutingRules.AsNoTracking()
            .Where(x => x.IsEnabled)
            .OrderBy(x => x.Priority)
            .ThenBy(x => x.CreatedAtUtc)
            .ToListAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<RoutingRule>> ListAllAsync(CancellationToken cancellationToken = default)
    {
        return await db.RoutingRules.AsNoTracking()
            .OrderBy(x => x.Priority)
            .ThenBy(x => x.CreatedAtUtc)
            .ToListAsync(cancellationToken);
    }
}

public sealed class AuditLogRepository(EventFlowDbContext db) : IAuditLogRepository
{
    public async Task AddAsync(AuditLog log, CancellationToken cancellationToken = default)
        => await db.AuditLogs.AddAsync(log, cancellationToken);

    public async Task<IReadOnlyList<AuditLog>> GetByEventIdAsync(Guid eventId, CancellationToken cancellationToken = default)
    {
        return await db.AuditLogs.AsNoTracking()
            .Where(x => x.EventId == eventId)
            .OrderBy(x => x.CreatedAtUtc)
            .ToListAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<AuditLog>> ListRecentAsync(
        string? correlationId = null,
        int take = 100,
        CancellationToken cancellationToken = default)
    {
        var query = db.AuditLogs.AsNoTracking().AsQueryable();
        if (!string.IsNullOrWhiteSpace(correlationId))
            query = query.Where(x => x.CorrelationId == correlationId);

        return await query
            .OrderByDescending(x => x.CreatedAtUtc)
            .Take(Math.Clamp(take, 1, 250))
            .ToListAsync(cancellationToken);
    }
}

public static class DatabaseSeeder
{
    public static async Task EnsureSeededAsync(EventFlowDbContext db, CancellationToken cancellationToken = default)
    {
        await db.Database.EnsureCreatedAsync(cancellationToken);

        if (!await db.RoutingRules.AnyAsync(cancellationToken))
        {
            db.RoutingRules.AddRange(
                RoutingRule.Create("Order Lifecycle Events", "order.*", EventRouting.ExchangeName, "order.created", "OrderWorker", 10),
                RoutingRule.Create("Inventory Reservations", "inventory.*", EventRouting.ExchangeName, "inventory.reserved", "OrderWorker", 20),
                RoutingRule.Create("Payment Processing", "payment.*", EventRouting.ExchangeName, "payment.requested", "PaymentWorker", 30),
                RoutingRule.Create("Customer Notifications", "notification.*", EventRouting.ExchangeName, "notification.send", "NotificationWorker", 40)
            );
            await db.SaveChangesAsync(cancellationToken);
        }
    }
}
