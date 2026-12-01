using System.Text.Json;
using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Requests;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;
using EventFlow.Domain.Exceptions;
using Microsoft.Extensions.Logging;

namespace EventFlow.Application.Services;

public sealed class DeadLetterService
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);

    private readonly IDeadLetterRepository _deadLetterRepository;
    private readonly IEventRepository _eventRepository;
    private readonly IOutboxRepository _outboxRepository;
    private readonly IAuditLogRepository _auditRepository;
    private readonly IIdempotencyStore _idempotencyStore;
    private readonly IUnitOfWork _unitOfWork;
    private readonly IRealtimeNotifier _notifier;
    private readonly IClock _clock;
    private readonly ILogger<DeadLetterService> _logger;

    public DeadLetterService(
        IDeadLetterRepository deadLetterRepository,
        IEventRepository eventRepository,
        IOutboxRepository outboxRepository,
        IAuditLogRepository auditRepository,
        IIdempotencyStore idempotencyStore,
        IUnitOfWork unitOfWork,
        IRealtimeNotifier notifier,
        IClock clock,
        ILogger<DeadLetterService> logger)
    {
        _deadLetterRepository = deadLetterRepository;
        _eventRepository = eventRepository;
        _outboxRepository = outboxRepository;
        _auditRepository = auditRepository;
        _idempotencyStore = idempotencyStore;
        _unitOfWork = unitOfWork;
        _notifier = notifier;
        _clock = clock;
        _logger = logger;
    }

    public async Task<IReadOnlyList<DeadLetterDto>> ListAsync(
        DeadLetterStatus? status = null,
        int take = 50,
        CancellationToken cancellationToken = default)
    {
        var items = await _deadLetterRepository.ListAsync(status, take, cancellationToken);
        return items.Select(Map).ToList();
    }

    public async Task<DeadLetterDto> ReplayAsync(
        Guid deadLetterId,
        ReplayDeadLetterRequest request,
        CancellationToken cancellationToken = default)
    {
        var now = _clock.UtcNow;
        var dlq = await _deadLetterRepository.GetByIdAsync(deadLetterId, cancellationToken)
            ?? throw new EntityNotFoundException(nameof(DeadLetterMessage), deadLetterId);

        var originalEvent = await _eventRepository.GetByIdAsync(dlq.OriginalEventId, cancellationToken)
            ?? throw new EntityNotFoundException(nameof(EventMessage), dlq.OriginalEventId);

        var actor = string.IsNullOrWhiteSpace(request.ReplayedBy) ? "operator" : request.ReplayedBy.Trim();

        dlq.MarkReplayed(actor, request.Reason, now);
        originalEvent.ResetForReplay(request.ResetRetryCount);

        // Release consumer idempotency lock so the worker will process the replayed message
        await _idempotencyStore.ReleaseAsync(originalEvent.IdempotencyKey, dlq.ConsumerName, cancellationToken);

        var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(originalEvent.HeadersJson, SerializerOptions)
                      ?? new Dictionary<string, string>();
        headers["x-replayed-from-dlq"] = dlq.Id.ToString();
        headers["x-replayed-by"] = actor;

        var envelope = new EventEnvelope
        {
            EventId = originalEvent.Id,
            EventType = originalEvent.EventType,
            Source = originalEvent.Source,
            CorrelationId = originalEvent.CorrelationId,
            CausationId = originalEvent.CausationId,
            IdempotencyKey = originalEvent.IdempotencyKey,
            RoutingKey = originalEvent.RoutingKey,
            SchemaVersion = originalEvent.SchemaVersion,
            OccurredAtUtc = originalEvent.OccurredAtUtc,
            PayloadJson = originalEvent.PayloadJson,
            Headers = headers,
            RetryCount = originalEvent.RetryCount,
            MaxRetries = originalEvent.MaxRetries
        };

        var outbox = OutboxMessage.Create(
            originalEvent.Id,
            originalEvent.EventType,
            EventRouting.ExchangeName,
            originalEvent.RoutingKey,
            JsonSerializer.Serialize(envelope, SerializerOptions),
            now);

        await _outboxRepository.AddAsync(outbox, cancellationToken);
        await _auditRepository.AddAsync(AuditLog.Create(
            originalEvent.Id,
            originalEvent.CorrelationId,
            "DLQ_REPLAYED",
            actor,
            $"Dead-lettered message {dlq.Id} replayed to '{originalEvent.RoutingKey}'. Reason: {request.Reason ?? "Manual replay"}.",
            AuditSeverity.Warning,
            now), cancellationToken);

        await _unitOfWork.SaveChangesAsync(cancellationToken);

        await _notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
            originalEvent.Id,
            originalEvent.EventType,
            originalEvent.Source,
            originalEvent.CorrelationId,
            originalEvent.Status.ToString(),
            "DLQ Replay",
            $"Replayed from DLQ by {actor}",
            originalEvent.RetryCount,
            now), cancellationToken);

        _logger.LogInformation("Replayed DeadLetterId={DeadLetterId} OriginalEventId={EventId} By={Actor}",
            dlq.Id, originalEvent.Id, actor);

        return Map(dlq);
    }

    public async Task<DeadLetterDto> DiscardAsync(
        Guid deadLetterId,
        string actor = "operator",
        string? reason = null,
        CancellationToken cancellationToken = default)
    {
        var dlq = await _deadLetterRepository.GetByIdAsync(deadLetterId, cancellationToken)
            ?? throw new EntityNotFoundException(nameof(DeadLetterMessage), deadLetterId);

        dlq.Discard(actor, reason);

        await _auditRepository.AddAsync(AuditLog.Create(
            dlq.OriginalEventId,
            dlq.OriginalEventId.ToString("N"),
            "DLQ_DISCARDED",
            actor,
            $"Dead-lettered message {dlq.Id} discarded. Reason: {reason ?? "Operator decision"}.",
            AuditSeverity.Warning,
            _clock.UtcNow), cancellationToken);

        await _unitOfWork.SaveChangesAsync(cancellationToken);
        return Map(dlq);
    }

    private static DeadLetterDto Map(DeadLetterMessage d) => new(
        d.Id,
        d.OriginalEventId,
        d.EventType,
        d.Source,
        d.RoutingKey,
        d.ConsumerName,
        d.PayloadJson,
        d.ErrorMessage,
        d.StackTrace,
        d.FailureCount,
        d.Status.ToString(),
        d.FailedAtUtc,
        d.ReplayedAtUtc,
        d.ReplayedBy);
}
