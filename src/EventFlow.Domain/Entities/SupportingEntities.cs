using System.Text.RegularExpressions;
using EventFlow.Domain.Enums;
using EventFlow.Domain.Exceptions;

namespace EventFlow.Domain.Entities;

public sealed class IdempotencyRecord
{
    public Guid Id { get; private set; }
    public string Key { get; private set; } = string.Empty;
    public Guid EventId { get; private set; }
    public string ConsumerName { get; private set; } = string.Empty;
    public DateTimeOffset CreatedAtUtc { get; private set; }
    public DateTimeOffset ExpiresAtUtc { get; private set; }

    private IdempotencyRecord() { }

    public static IdempotencyRecord Create(
        string key,
        Guid eventId,
        string consumerName,
        TimeSpan ttl,
        DateTimeOffset? nowUtc = null)
    {
        if (string.IsNullOrWhiteSpace(key))
            throw new DomainException("INVALID_KEY", "Idempotency key is required.");

        var now = nowUtc ?? DateTimeOffset.UtcNow;
        return new IdempotencyRecord
        {
            Id = Guid.NewGuid(),
            Key = key.Trim(),
            EventId = eventId,
            ConsumerName = string.IsNullOrWhiteSpace(consumerName) ? "ingestion" : consumerName.Trim(),
            CreatedAtUtc = now,
            ExpiresAtUtc = now.Add(ttl)
        };
    }

    public bool IsExpired(DateTimeOffset? nowUtc = null) => (nowUtc ?? DateTimeOffset.UtcNow) >= ExpiresAtUtc;
}

public sealed class RoutingRule
{
    public Guid Id { get; private set; }
    public string Name { get; private set; } = string.Empty;
    public string EventTypePattern { get; private set; } = string.Empty;
    public string TargetExchange { get; private set; } = string.Empty;
    public string TargetRoutingKey { get; private set; } = string.Empty;
    public string TargetConsumer { get; private set; } = string.Empty;
    public int Priority { get; private set; }
    public bool IsEnabled { get; private set; }
    public DateTimeOffset CreatedAtUtc { get; private set; }

    private RoutingRule() { }

    public static RoutingRule Create(
        string name,
        string eventTypePattern,
        string targetExchange,
        string targetRoutingKey,
        string targetConsumer,
        int priority = 100,
        bool isEnabled = true)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new DomainException("INVALID_RULE_NAME", "Routing rule name is required.");
        if (string.IsNullOrWhiteSpace(eventTypePattern))
            throw new DomainException("INVALID_PATTERN", "EventTypePattern is required.");
        if (string.IsNullOrWhiteSpace(targetExchange) || string.IsNullOrWhiteSpace(targetRoutingKey))
            throw new DomainException("INVALID_TARGET", "TargetExchange and TargetRoutingKey are required.");

        return new RoutingRule
        {
            Id = Guid.NewGuid(),
            Name = name.Trim(),
            EventTypePattern = eventTypePattern.Trim(),
            TargetExchange = targetExchange.Trim(),
            TargetRoutingKey = targetRoutingKey.Trim(),
            TargetConsumer = targetConsumer.Trim(),
            Priority = priority,
            IsEnabled = isEnabled,
            CreatedAtUtc = DateTimeOffset.UtcNow
        };
    }

    public bool Matches(string eventType)
    {
        if (!IsEnabled || string.IsNullOrWhiteSpace(eventType))
            return false;

        if (string.Equals(EventTypePattern, eventType, StringComparison.OrdinalIgnoreCase))
            return true;

        var regexPattern = "^" + Regex.Escape(EventTypePattern)
            .Replace("\\*", ".*")
            .Replace("\\#", ".*") + "$";

        return Regex.IsMatch(eventType, regexPattern, RegexOptions.IgnoreCase);
    }

    public void SetEnabled(bool enabled) => IsEnabled = enabled;
}

public sealed class AuditLog
{
    public Guid Id { get; private set; }
    public Guid? EventId { get; private set; }
    public string CorrelationId { get; private set; } = string.Empty;
    public string Action { get; private set; } = string.Empty;
    public string Actor { get; private set; } = string.Empty;
    public string Details { get; private set; } = string.Empty;
    public AuditSeverity Severity { get; private set; }
    public DateTimeOffset CreatedAtUtc { get; private set; }

    private AuditLog() { }

    public static AuditLog Create(
        Guid? eventId,
        string correlationId,
        string action,
        string actor,
        string details,
        AuditSeverity severity = AuditSeverity.Info,
        DateTimeOffset? createdAtUtc = null)
    {
        return new AuditLog
        {
            Id = Guid.NewGuid(),
            EventId = eventId,
            CorrelationId = string.IsNullOrWhiteSpace(correlationId) ? "system" : correlationId.Trim(),
            Action = action.Trim(),
            Actor = string.IsNullOrWhiteSpace(actor) ? "system" : actor.Trim(),
            Details = details,
            Severity = severity,
            CreatedAtUtc = createdAtUtc ?? DateTimeOffset.UtcNow
        };
    }
}
