using System.Text.Json;
using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Requests;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;
using FluentValidation;
using Microsoft.Extensions.Logging;

namespace EventFlow.Application.Services;

public sealed class EventIngestionService
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);
    private static readonly TimeSpan DefaultIdempotencyTtl = TimeSpan.FromHours(24);

    private readonly IEventRepository _eventRepository;
    private readonly IOutboxRepository _outboxRepository;
    private readonly IAuditLogRepository _auditRepository;
    private readonly IIdempotencyStore _idempotencyStore;
    private readonly EventRoutingService _routingService;
    private readonly IUnitOfWork _unitOfWork;
    private readonly IRealtimeNotifier _notifier;
    private readonly IClock _clock;
    private readonly IValidator<PublishEventRequest> _validator;
    private readonly ILogger<EventIngestionService> _logger;

    public EventIngestionService(
        IEventRepository eventRepository,
        IOutboxRepository outboxRepository,
        IAuditLogRepository auditRepository,
        IIdempotencyStore idempotencyStore,
        EventRoutingService routingService,
        IUnitOfWork unitOfWork,
        IRealtimeNotifier notifier,
        IClock clock,
        IValidator<PublishEventRequest> validator,
        ILogger<EventIngestionService> logger)
    {
        _eventRepository = eventRepository;
        _outboxRepository = outboxRepository;
        _auditRepository = auditRepository;
        _idempotencyStore = idempotencyStore;
        _routingService = routingService;
        _unitOfWork = unitOfWork;
        _notifier = notifier;
        _clock = clock;
        _validator = validator;
        _logger = logger;
    }

    public async Task<PublishEventResponse> IngestAsync(
        PublishEventRequest request,
        string actor = "api-client",
        CancellationToken cancellationToken = default)
    {
        await _validator.ValidateAndThrowAsync(request, cancellationToken);

        var now = _clock.UtcNow;
        var eventId = Guid.NewGuid();
        var correlationId = string.IsNullOrWhiteSpace(request.CorrelationId)
            ? Guid.NewGuid().ToString("N")
            : request.CorrelationId.Trim();
        var idempotencyKey = string.IsNullOrWhiteSpace(request.IdempotencyKey)
            ? $"{request.EventType}:{eventId:N}"
            : request.IdempotencyKey.Trim();

        // Idempotency gate: prevent duplicate ingestion of the same business event
        var acquired = await _idempotencyStore.TryAcquireAsync(
            idempotencyKey,
            eventId,
            consumerName: "ingestion",
            DefaultIdempotencyTtl,
            cancellationToken);

        if (!acquired)
        {
            var existing = await _eventRepository.GetByIdempotencyKeyAsync(idempotencyKey, cancellationToken);
            var existingId = existing?.Id ?? eventId;

            await _auditRepository.AddAsync(AuditLog.Create(
                existingId,
                existing?.CorrelationId ?? correlationId,
                "EVENT_DUPLICATE_SUPPRESSED",
                actor,
                $"Duplicate event suppressed for idempotency key '{idempotencyKey}'.",
                AuditSeverity.Warning,
                now), cancellationToken);
            await _unitOfWork.SaveChangesAsync(cancellationToken);

            _logger.LogWarning("Suppressed duplicate event for IdempotencyKey={IdempotencyKey}", idempotencyKey);

            return new PublishEventResponse(
                existingId,
                existing?.EventType ?? request.EventType,
                existing?.Status.ToString() ?? EventStatus.Pending.ToString(),
                existing?.CorrelationId ?? correlationId,
                idempotencyKey,
                existing?.RoutingKey ?? request.RoutingKey ?? request.EventType,
                IsDuplicate: true,
                existing?.OccurredAtUtc ?? now);
        }

        var route = await _routingService.ResolveAsync(request.EventType, request.RoutingKey, cancellationToken);
        var payloadJson = request.Payload is JsonElement jsonElement
            ? jsonElement.GetRawText()
            : request.Payload is string rawJson
                ? rawJson
                : JsonSerializer.Serialize(request.Payload, SerializerOptions);

        var headers = request.Headers ?? new Dictionary<string, string>();
        var headersJson = JsonSerializer.Serialize(headers, SerializerOptions);

        var entity = EventMessage.Create(
            eventType: request.EventType,
            source: request.Source,
            correlationId: correlationId,
            idempotencyKey: idempotencyKey,
            routingKey: route.RoutingKey,
            payloadJson: payloadJson,
            headersJson: headersJson,
            causationId: request.CausationId,
            schemaVersion: request.SchemaVersion,
            maxRetries: request.MaxRetries,
            id: eventId,
            occurredAtUtc: now);

        var envelope = new EventEnvelope
        {
            EventId = entity.Id,
            EventType = entity.EventType,
            Source = entity.Source,
            CorrelationId = entity.CorrelationId,
            CausationId = entity.CausationId,
            IdempotencyKey = entity.IdempotencyKey,
            RoutingKey = entity.RoutingKey,
            SchemaVersion = entity.SchemaVersion,
            OccurredAtUtc = entity.OccurredAtUtc,
            PayloadJson = entity.PayloadJson,
            Headers = headers,
            RetryCount = 0,
            MaxRetries = entity.MaxRetries
        };

        var outbox = OutboxMessage.Create(
            eventId: entity.Id,
            eventType: entity.EventType,
            exchange: route.Exchange,
            routingKey: route.RoutingKey,
            payloadJson: JsonSerializer.Serialize(envelope, SerializerOptions),
            createdAtUtc: now);

        var audit = AuditLog.Create(
            entity.Id,
            entity.CorrelationId,
            "EVENT_INGESTED",
            actor,
            $"Event '{entity.EventType}' from '{entity.Source}' persisted to outbox for routing key '{route.RoutingKey}' ({route.Consumer}).",
            AuditSeverity.Info,
            now);

        // Transactional Outbox: Event + Outbox + Audit saved atomically
        await _eventRepository.AddAsync(entity, cancellationToken);
        await _outboxRepository.AddAsync(outbox, cancellationToken);
        await _auditRepository.AddAsync(audit, cancellationToken);
        await _unitOfWork.SaveChangesAsync(cancellationToken);

        await _notifier.NotifyEventUpdateAsync(new RealtimeEventNotification(
            entity.Id,
            entity.EventType,
            entity.Source,
            entity.CorrelationId,
            entity.Status.ToString(),
            "Ingestion",
            $"Accepted and staged in Outbox -> {route.RoutingKey}",
            entity.RetryCount,
            now), cancellationToken);

        _logger.LogInformation(
            "Ingested EventId={EventId} Type={EventType} RoutingKey={RoutingKey} CorrelationId={CorrelationId}",
            entity.Id, entity.EventType, route.RoutingKey, entity.CorrelationId);

        return new PublishEventResponse(
            entity.Id,
            entity.EventType,
            entity.Status.ToString(),
            entity.CorrelationId,
            entity.IdempotencyKey,
            entity.RoutingKey,
            IsDuplicate: false,
            now);
    }
}
