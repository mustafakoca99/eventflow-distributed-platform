using EventFlow.Domain.Entities;
using EventFlow.Domain.Enums;
using EventFlow.Domain.Exceptions;

namespace UnitTests.Domain;

public sealed class EventMessageTests
{
    [Fact]
    public void Create_WithValidInput_InitializesInPendingState()
    {
        var ev = EventMessage.Create(
            eventType: "order.created",
            source: "order-service",
            correlationId: "corr-123",
            idempotencyKey: "idem-123",
            routingKey: "order.created",
            payloadJson: "{\"orderId\":\"ORD-1\"}");

        Assert.Equal(EventStatus.Pending, ev.Status);
        Assert.Equal(0, ev.RetryCount);
        Assert.Equal(3, ev.MaxRetries);
        Assert.Equal("order.created", ev.EventType);
    }

    [Fact]
    public void Lifecycle_PendingToQueuedToProcessingToProcessed_Succeeds()
    {
        var start = DateTimeOffset.UtcNow.AddSeconds(-2);
        var ev = EventMessage.Create("order.created", "order-service", "corr-1", "key-1", "order.created", "{}", occurredAtUtc: start);

        ev.MarkQueued(start.AddMilliseconds(50));
        Assert.Equal(EventStatus.Queued, ev.Status);

        ev.MarkProcessing();
        Assert.Equal(EventStatus.Processing, ev.Status);

        ev.MarkProcessed(start.AddMilliseconds(250));
        Assert.Equal(EventStatus.Processed, ev.Status);
        Assert.NotNull(ev.ProcessedAtUtc);
        Assert.Equal(250, ev.GetProcessingDurationMs());
    }

    [Fact]
    public void ScheduleRetry_WhenWithinMaxRetries_IncrementsRetryCountAndSetsNextAttempt()
    {
        var now = DateTimeOffset.UtcNow;
        var ev = EventMessage.Create("payment.requested", "order-worker", "corr-2", "key-2", "payment.requested", "{}", maxRetries: 2);

        ev.ScheduleRetry("Gateway 503", TimeSpan.FromSeconds(4), now);

        Assert.Equal(EventStatus.Retrying, ev.Status);
        Assert.Equal(1, ev.RetryCount);
        Assert.Equal("Gateway 503", ev.LastError);
        Assert.Equal(now.AddSeconds(4), ev.NextRetryAtUtc);
        Assert.True(ev.CanRetry());
    }

    [Fact]
    public void MoveToDeadLetter_And_ResetForReplay_RestoresPendingState()
    {
        var ev = EventMessage.Create("payment.requested", "order-worker", "corr-3", "key-3", "payment.requested", "{}", maxRetries: 1);
        ev.ScheduleRetry("Timeout", TimeSpan.FromSeconds(2));
        ev.MoveToDeadLetter("Exhausted retries");

        Assert.Equal(EventStatus.DeadLettered, ev.Status);
        Assert.False(ev.CanRetry());

        ev.ResetForReplay(resetRetryCount: true);

        Assert.Equal(EventStatus.Pending, ev.Status);
        Assert.Equal(0, ev.RetryCount);
        Assert.Null(ev.LastError);
        Assert.True(ev.CanRetry());
    }

    [Fact]
    public void MarkQueued_WhenAlreadyProcessed_ThrowsInvalidStateTransition()
    {
        var ev = EventMessage.Create("notification.send", "payment-worker", "corr-4", "key-4", "notification.send", "{}");
        ev.MarkProcessed();

        Assert.Throws<InvalidStateTransitionException>(() => ev.MarkQueued());
    }

    [Theory]
    [InlineData("order.*", "order.created", true)]
    [InlineData("order.*", "order.cancelled", true)]
    [InlineData("order.*", "payment.requested", false)]
    [InlineData("payment.requested", "payment.requested", true)]
    [InlineData("notification.#", "notification.email.sent", true)]
    public void RoutingRule_Matches_WildcardPatternsAccurately(string pattern, string eventType, bool expected)
    {
        var rule = RoutingRule.Create("Test Rule", pattern, "eventflow.events", "order.created", "OrderWorker");
        Assert.Equal(expected, rule.Matches(eventType));
    }
}
