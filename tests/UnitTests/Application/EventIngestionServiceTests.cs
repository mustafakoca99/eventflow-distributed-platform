using EventFlow.Application.Abstractions;
using EventFlow.Application.Services;
using EventFlow.Application.Validators;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Requests;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;
using FluentValidation;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace UnitTests.Application;

public sealed class EventIngestionServiceTests
{
    private readonly IEventRepository _eventRepo = Substitute.For<IEventRepository>();
    private readonly IOutboxRepository _outboxRepo = Substitute.For<IOutboxRepository>();
    private readonly IAuditLogRepository _auditRepo = Substitute.For<IAuditLogRepository>();
    private readonly IRoutingRuleRepository _ruleRepo = Substitute.For<IRoutingRuleRepository>();
    private readonly IIdempotencyStore _idempotencyStore = Substitute.For<IIdempotencyStore>();
    private readonly IUnitOfWork _unitOfWork = Substitute.For<IUnitOfWork>();
    private readonly IRealtimeNotifier _notifier = Substitute.For<IRealtimeNotifier>();
    private readonly IClock _clock = Substitute.For<IClock>();

    private EventIngestionService CreateSut()
    {
        _clock.UtcNow.Returns(new DateTimeOffset(2026, 12, 1, 10, 0, 0, TimeSpan.Zero));
        _ruleRepo.GetActiveRulesOrderedAsync(Arg.Any<CancellationToken>()).Returns(Array.Empty<RoutingRule>());

        var routingService = new EventRoutingService(_ruleRepo, _unitOfWork, new CreateRoutingRuleRequestValidator());
        return new EventIngestionService(
            _eventRepo,
            _outboxRepo,
            _auditRepo,
            _idempotencyStore,
            routingService,
            _unitOfWork,
            _notifier,
            _clock,
            new PublishEventRequestValidator(),
            NullLogger<EventIngestionService>.Instance);
    }

    [Fact]
    public async Task IngestAsync_NewEvent_PersistsEventOutboxAuditAndNotifies()
    {
        _idempotencyStore.TryAcquireAsync(Arg.Any<string>(), Arg.Any<Guid>(), "ingestion", Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(true);

        var sut = CreateSut();
        var result = await sut.IngestAsync(new PublishEventRequest
        {
            EventType = EventTypes.OrderCreated,
            Source = "order-service",
            IdempotencyKey = "order-999",
            Payload = new { OrderId = "ORD-999", Amount = 120.50m }
        });

        Assert.False(result.IsDuplicate);
        Assert.Equal("Pending", result.Status);
        Assert.Equal("order.created", result.RoutingKey);

        await _eventRepo.Received(1).AddAsync(Arg.Any<EventMessage>(), Arg.Any<CancellationToken>());
        await _outboxRepo.Received(1).AddAsync(Arg.Any<OutboxMessage>(), Arg.Any<CancellationToken>());
        await _auditRepo.Received(1).AddAsync(Arg.Is<AuditLog>(a => a.Action == "EVENT_INGESTED"), Arg.Any<CancellationToken>());
        await _unitOfWork.Received(1).SaveChangesAsync(Arg.Any<CancellationToken>());
        await _notifier.Received(1).NotifyEventUpdateAsync(Arg.Any<RealtimeEventNotification>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task IngestAsync_DuplicateIdempotencyKey_SuppressesDuplicateAndSkipsOutbox()
    {
        var existing = EventMessage.Create("order.created", "order-service", "corr-exist", "dup-key", "order.created", "{}");
        _idempotencyStore.TryAcquireAsync("dup-key", Arg.Any<Guid>(), "ingestion", Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(false);
        _eventRepo.GetByIdempotencyKeyAsync("dup-key", Arg.Any<CancellationToken>()).Returns(existing);

        var sut = CreateSut();
        var result = await sut.IngestAsync(new PublishEventRequest
        {
            EventType = "order.created",
            Source = "order-service",
            IdempotencyKey = "dup-key",
            Payload = new { OrderId = "ORD-1" }
        });

        Assert.True(result.IsDuplicate);
        Assert.Equal(existing.Id, result.EventId);
        await _outboxRepo.DidNotReceive().AddAsync(Arg.Any<OutboxMessage>(), Arg.Any<CancellationToken>());
        await _auditRepo.Received(1).AddAsync(Arg.Is<AuditLog>(a => a.Action == "EVENT_DUPLICATE_SUPPRESSED"), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task IngestAsync_InvalidEventType_ThrowsValidationException()
    {
        var sut = CreateSut();
        await Assert.ThrowsAsync<ValidationException>(() => sut.IngestAsync(new PublishEventRequest
        {
            EventType = "invalid event type!",
            Source = "order-service",
            Payload = new { }
        }));
    }
}

public sealed class OutboxAndDeadLetterTests
{
    [Fact]
    public async Task OutboxDispatcher_PublishesPendingMessageAndMarksEventQueued()
    {
        var outboxRepo = Substitute.For<IOutboxRepository>();
        var eventRepo = Substitute.For<IEventRepository>();
        var auditRepo = Substitute.For<IAuditLogRepository>();
        var broker = Substitute.For<IMessageBroker>();
        var uow = Substitute.For<IUnitOfWork>();
        var notifier = Substitute.For<IRealtimeNotifier>();
        var clock = Substitute.For<IClock>();
        clock.UtcNow.Returns(DateTimeOffset.UtcNow);

        var ev = EventMessage.Create("order.created", "order-svc", "c1", "k1", "order.created", "{}");
        var envelopeJson = System.Text.Json.JsonSerializer.Serialize(new EventEnvelope
        {
            EventId = ev.Id,
            EventType = ev.EventType,
            Source = ev.Source,
            CorrelationId = ev.CorrelationId,
            IdempotencyKey = ev.IdempotencyKey,
            RoutingKey = ev.RoutingKey,
            PayloadJson = ev.PayloadJson
        });
        var outbox = OutboxMessage.Create(ev.Id, ev.EventType, EventRouting.ExchangeName, ev.RoutingKey, envelopeJson);

        outboxRepo.GetPendingBatchAsync(25, Arg.Any<DateTimeOffset>(), Arg.Any<CancellationToken>())
            .Returns(new[] { outbox });
        eventRepo.GetByIdAsync(ev.Id, Arg.Any<CancellationToken>()).Returns(ev);

        var sut = new OutboxDispatcherService(
            outboxRepo, eventRepo, auditRepo, broker, new ExponentialBackoffRetryPolicy(), uow, notifier, clock,
            NullLogger<OutboxDispatcherService>.Instance);

        var count = await sut.DispatchPendingBatchAsync(25);

        Assert.Equal(1, count);
        Assert.Equal(OutboxStatus.Published, outbox.Status);
        Assert.Equal(EventStatus.Queued, ev.Status);
        await broker.Received(1).PublishAsync(EventRouting.ExchangeName, "order.created", Arg.Any<EventEnvelope>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task DeadLetterReplay_ResetsEventReleasesIdempotencyAndStagesOutbox()
    {
        var dlqRepo = Substitute.For<IDeadLetterRepository>();
        var eventRepo = Substitute.For<IEventRepository>();
        var outboxRepo = Substitute.For<IOutboxRepository>();
        var auditRepo = Substitute.For<IAuditLogRepository>();
        var idemStore = Substitute.For<IIdempotencyStore>();
        var uow = Substitute.For<IUnitOfWork>();
        var notifier = Substitute.For<IRealtimeNotifier>();
        var clock = Substitute.For<IClock>();
        clock.UtcNow.Returns(DateTimeOffset.UtcNow);

        var ev = EventMessage.Create("payment.requested", "OrderWorker", "c-pay", "k-pay", "payment.requested", "{}");
        ev.MoveToDeadLetter("Gateway 503");

        var dlq = DeadLetterMessage.Create(ev.Id, ev.EventType, ev.Source, ev.RoutingKey, "PaymentWorker", "{}", "Gateway 503", null, 4);

        dlqRepo.GetByIdAsync(dlq.Id, Arg.Any<CancellationToken>()).Returns(dlq);
        eventRepo.GetByIdAsync(ev.Id, Arg.Any<CancellationToken>()).Returns(ev);

        var sut = new DeadLetterService(
            dlqRepo, eventRepo, outboxRepo, auditRepo, idemStore, uow, notifier, clock,
            NullLogger<DeadLetterService>.Instance);

        var replayed = await sut.ReplayAsync(dlq.Id, new ReplayDeadLetterRequest { ReplayedBy = "ops-engineer", Reason = "Gateway recovered" });

        Assert.Equal("Replayed", replayed.Status);
        Assert.Equal(EventStatus.Pending, ev.Status);
        Assert.Equal(0, ev.RetryCount);
        await idemStore.Received(1).ReleaseAsync("k-pay", "PaymentWorker", Arg.Any<CancellationToken>());
        await outboxRepo.Received(1).AddAsync(Arg.Any<OutboxMessage>(), Arg.Any<CancellationToken>());
    }
}
