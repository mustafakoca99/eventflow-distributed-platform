using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;

namespace EventFlow.Application.Services;

public sealed class EventQueryService
{
    private readonly IEventRepository _eventRepository;
    private readonly IOutboxRepository _outboxRepository;
    private readonly IDeadLetterRepository _deadLetterRepository;
    private readonly IAuditLogRepository _auditRepository;
    private readonly IClock _clock;

    public EventQueryService(
        IEventRepository eventRepository,
        IOutboxRepository outboxRepository,
        IDeadLetterRepository deadLetterRepository,
        IAuditLogRepository auditRepository,
        IClock clock)
    {
        _eventRepository = eventRepository;
        _outboxRepository = outboxRepository;
        _deadLetterRepository = deadLetterRepository;
        _auditRepository = auditRepository;
        _clock = clock;
    }

    public async Task<IReadOnlyList<EventSummaryDto>> ListEventsAsync(
        EventStatus? status = null,
        string? eventType = null,
        string? correlationId = null,
        int take = 50,
        CancellationToken cancellationToken = default)
    {
        var events = await _eventRepository.ListAsync(status, eventType, correlationId, take, cancellationToken);
        return events.Select(e => new EventSummaryDto(
            e.Id,
            e.EventType,
            e.Source,
            e.CorrelationId,
            e.IdempotencyKey,
            e.RoutingKey,
            e.Status.ToString(),
            e.RetryCount,
            e.MaxRetries,
            e.LastError,
            e.OccurredAtUtc,
            e.ProcessedAtUtc)).ToList();
    }

    public async Task<EventDetailDto?> GetEventDetailAsync(Guid id, CancellationToken cancellationToken = default)
    {
        var e = await _eventRepository.GetByIdAsync(id, cancellationToken);
        if (e is null) return null;

        var logs = await _auditRepository.GetByEventIdAsync(id, cancellationToken);
        return new EventDetailDto(
            e.Id,
            e.EventType,
            e.Source,
            e.CorrelationId,
            e.CausationId,
            e.IdempotencyKey,
            e.RoutingKey,
            e.SchemaVersion,
            e.PayloadJson,
            e.HeadersJson,
            e.Status.ToString(),
            e.RetryCount,
            e.MaxRetries,
            e.LastError,
            e.OccurredAtUtc,
            e.PublishedAtUtc,
            e.ProcessedAtUtc,
            logs.Select(MapAudit).ToList());
    }

    public async Task<IReadOnlyList<AuditLogDto>> ListAuditLogsAsync(
        string? correlationId = null,
        int take = 100,
        CancellationToken cancellationToken = default)
    {
        var logs = await _auditRepository.ListRecentAsync(correlationId, take, cancellationToken);
        return logs.Select(MapAudit).ToList();
    }

    public async Task<DashboardMetricsDto> GetDashboardMetricsAsync(CancellationToken cancellationToken = default)
    {
        var now = _clock.UtcNow;
        var recentEvents = await _eventRepository.GetRecentAsync(now.AddHours(-24), cancellationToken);
        var pendingOutbox = await _outboxRepository.CountPendingAsync(cancellationToken);
        var activeDlq = await _deadLetterRepository.CountActiveAsync(cancellationToken);

        var total = recentEvents.Count;
        var processed = recentEvents.Count(e => e.Status == EventStatus.Processed);
        var failed = recentEvents.Count(e => e.Status == EventStatus.DeadLettered);
        var retrying = recentEvents.Count(e => e.Status == EventStatus.Retrying);

        var failureRate = total == 0 ? 0.0 : Math.Round((double)failed / total * 100.0, 2);

        var durations = recentEvents
            .Select(e => e.GetProcessingDurationMs())
            .Where(d => d.HasValue)
            .Select(d => d!.Value)
            .ToList();

        var avgMs = durations.Count == 0 ? 0.0 : Math.Round(durations.Average(), 1);

        var breakdown = Enum.GetValues<EventStatus>()
            .Select(status => new EventStatusBreakdownDto(
                status.ToString(),
                recentEvents.Count(e => e.Status == status)))
            .Where(x => x.Count > 0)
            .ToList();

        // Group last 12 5-minute buckets for live dashboard throughput chart
        var timeline = new List<TimeSeriesPointDto>(12);
        for (var i = 11; i >= 0; i--)
        {
            var bucketStart = now.AddMinutes(-(i + 1) * 5);
            var bucketEnd = now.AddMinutes(-i * 5);
            var inBucket = recentEvents.Where(e => e.OccurredAtUtc >= bucketStart && e.OccurredAtUtc < bucketEnd).ToList();

            timeline.Add(new TimeSeriesPointDto(
                bucketEnd.ToString("HH:mm"),
                inBucket.Count,
                inBucket.Count(e => e.Status == EventStatus.Processed),
                inBucket.Count(e => e.Status is EventStatus.DeadLettered or EventStatus.Retrying)));
        }

        return new DashboardMetricsDto(
            total,
            processed,
            failed,
            retrying,
            pendingOutbox,
            activeDlq,
            failureRate,
            avgMs,
            breakdown,
            timeline);
    }

    private static AuditLogDto MapAudit(AuditLog l) => new(
        l.Id,
        l.EventId,
        l.CorrelationId,
        l.Action,
        l.Actor,
        l.Details,
        l.Severity.ToString(),
        l.CreatedAtUtc);
}
