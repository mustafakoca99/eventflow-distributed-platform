using System.Net;
using System.Net.Http.Json;
using EventFlow.Contracts.Requests;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using EventFlow.Infrastructure.Persistence;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace IntegrationTests;

public sealed class EventFlowApiFactory : WebApplicationFactory<Program>
{
    private readonly string _dbName = $"EventFlowIntegration_{Guid.NewGuid():N}";

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseEnvironment("Testing");
        builder.ConfigureAppConfiguration((_, config) =>
        {
            config.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Database:UseInMemory"] = "true",
                ["Database:InMemoryName"] = _dbName,
                ["RabbitMq:Enabled"] = "false",
                ["Redis:Enabled"] = "false",
                ["Outbox:Enabled"] = "false"
            });
        });
    }
}

public sealed class EventFlowApiIntegrationTests
{
    [Fact]
    public async Task HealthCheck_Returns200Healthy()
    {
        await using var factory = new EventFlowApiFactory();
        using var client = factory.CreateClient();

        var response = await client.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task PublishEvent_And_IdempotencyDeduplication_WorksEndToEnd()
    {
        await using var factory = new EventFlowApiFactory();
        using var client = factory.CreateClient();

        var request = new PublishEventRequest
        {
            EventType = "order.created",
            Source = "checkout-api",
            IdempotencyKey = "idem-integration-001",
            Payload = new { OrderId = "ORD-777", TotalAmount = 499.95m }
        };

        var firstResponse = await client.PostAsJsonAsync("/api/events", request);
        Assert.Equal(HttpStatusCode.Accepted, firstResponse.StatusCode);
        var firstBody = await firstResponse.Content.ReadFromJsonAsync<PublishEventResponse>();
        Assert.NotNull(firstBody);
        Assert.False(firstBody!.IsDuplicate);

        // Second submission with same idempotency key should be safely deduplicated
        var secondResponse = await client.PostAsJsonAsync("/api/events", request);
        Assert.Equal(HttpStatusCode.OK, secondResponse.StatusCode);
        var secondBody = await secondResponse.Content.ReadFromJsonAsync<PublishEventResponse>();
        Assert.NotNull(secondBody);
        Assert.True(secondBody!.IsDuplicate);
        Assert.Equal(firstBody.EventId, secondBody.EventId);

        // Detail endpoint should expose full audit trail
        var detail = await client.GetFromJsonAsync<EventDetailDto>($"/api/events/{firstBody.EventId}");
        Assert.NotNull(detail);
        Assert.Contains(detail!.AuditTrail, a => a.Action == "EVENT_INGESTED");
        Assert.Contains(detail.AuditTrail, a => a.Action == "EVENT_DUPLICATE_SUPPRESSED");
    }

    [Fact]
    public async Task SimulateEcommerceOrder_And_DashboardMetrics_ReturnsExpectedData()
    {
        await using var factory = new EventFlowApiFactory();
        using var client = factory.CreateClient();

        var simResponse = await client.PostAsJsonAsync("/api/events/simulate/ecommerce-order", new SimulateEcommerceOrderRequest
        {
            CustomerEmail = "qa@eventflow.io",
            TotalAmount = 189.50m,
            SimulateFailure = false
        });
        Assert.Equal(HttpStatusCode.Accepted, simResponse.StatusCode);

        var metrics = await client.GetFromJsonAsync<DashboardMetricsDto>("/api/metrics/dashboard");
        Assert.NotNull(metrics);
        Assert.True(metrics!.TotalEvents >= 1);
        Assert.True(metrics.PendingOutboxCount >= 1);
        Assert.Equal(12, metrics.ThroughputTimeline.Count);
    }

    [Fact]
    public async Task DeadLetterReplay_RequeuesFailedMessageEndToEnd()
    {
        await using var factory = new EventFlowApiFactory();
        Guid dlqId;

        using (var scope = factory.Services.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<EventFlowDbContext>();
            var ev = EventMessage.Create("payment.requested", "OrderWorker", "corr-dlq", "key-dlq", "payment.requested", "{\"orderId\":\"ORD-DLQ\"}");
            ev.MoveToDeadLetter("Payment gateway unavailable");
            var dlq = DeadLetterMessage.Create(ev.Id, ev.EventType, ev.Source, ev.RoutingKey, "PaymentWorker", ev.PayloadJson, "Payment gateway unavailable", null, 4);
            dlqId = dlq.Id;

            db.Events.Add(ev);
            db.DeadLetterMessages.Add(dlq);
            await db.SaveChangesAsync();
        }

        using var client = factory.CreateClient();
        var replayResponse = await client.PostAsJsonAsync($"/api/dead-letters/{dlqId}/replay", new ReplayDeadLetterRequest
        {
            ReplayedBy = "integration-test",
            Reason = "Downstream recovered"
        });

        Assert.Equal(HttpStatusCode.OK, replayResponse.StatusCode);
        var replayed = await replayResponse.Content.ReadFromJsonAsync<DeadLetterDto>();
        Assert.NotNull(replayed);
        Assert.Equal("Replayed", replayed!.Status);
        Assert.Equal("integration-test", replayed.ReplayedBy);
    }

    [Fact]
    public async Task RoutingRules_SeededByDefault_And_SupportsCreatingCustomRule()
    {
        await using var factory = new EventFlowApiFactory();
        using var client = factory.CreateClient();

        var initialRules = await client.GetFromJsonAsync<List<RoutingRuleDto>>("/api/routing-rules");
        Assert.NotNull(initialRules);
        Assert.True(initialRules!.Count >= 4);

        var createResponse = await client.PostAsJsonAsync("/api/routing-rules", new CreateRoutingRuleRequest
        {
            Name = "Analytics Events",
            EventTypePattern = "analytics.*",
            TargetExchange = "eventflow.events",
            TargetRoutingKey = "analytics.tracked",
            TargetConsumer = "AnalyticsWorker",
            Priority = 50
        });
        Assert.Equal(HttpStatusCode.Created, createResponse.StatusCode);
    }

    [Fact]
    public async Task PublishEvent_WithInvalidPayload_ReturnsBadRequest()
    {
        await using var factory = new EventFlowApiFactory();
        using var client = factory.CreateClient();

        var response = await client.PostAsJsonAsync("/api/events", new PublishEventRequest
        {
            EventType = "bad event name!",
            Source = "",
            Payload = new { }
        });

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }
}
