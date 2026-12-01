using EventFlow.Application.Abstractions;
using EventFlow.Application.Services;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Requests;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Enums;
using EventFlow.Infrastructure.Observability;
using Microsoft.AspNetCore.Mvc;

namespace EventFlow.Api.Controllers;

[ApiController]
[Route("api/events")]
public sealed class EventsController : ControllerBase
{
    private readonly EventIngestionService _ingestionService;
    private readonly EventQueryService _queryService;
    private readonly IRealtimeNotifier _realtimeNotifier;

    public EventsController(
        EventIngestionService ingestionService,
        EventQueryService queryService,
        IRealtimeNotifier realtimeNotifier)
    {
        _ingestionService = ingestionService;
        _queryService = queryService;
        _realtimeNotifier = realtimeNotifier;
    }

    [HttpPost]
    [ProducesResponseType(typeof(PublishEventResponse), StatusCodes.Status202Accepted)]
    [ProducesResponseType(typeof(PublishEventResponse), StatusCodes.Status200OK)]
    public async Task<ActionResult<PublishEventResponse>> Publish(
        [FromBody] PublishEventRequest request,
        CancellationToken cancellationToken)
    {
        var headerIdempotencyKey = Request.Headers["Idempotency-Key"].FirstOrDefault();
        var headerCorrelationId = Request.Headers["X-Correlation-Id"].FirstOrDefault();

        var effectiveRequest = request with
        {
            IdempotencyKey = string.IsNullOrWhiteSpace(request.IdempotencyKey) ? headerIdempotencyKey : request.IdempotencyKey,
            CorrelationId = string.IsNullOrWhiteSpace(request.CorrelationId) ? headerCorrelationId : request.CorrelationId
        };

        var actor = User.Identity?.Name ?? "api-client";
        var result = await _ingestionService.IngestAsync(effectiveRequest, actor, cancellationToken);

        EventFlowTelemetry.EventsIngested.Add(1,
            new KeyValuePair<string, object?>("event.type", result.EventType),
            new KeyValuePair<string, object?>("event.duplicate", result.IsDuplicate));

        return result.IsDuplicate
            ? Ok(result)
            : AcceptedAtAction(nameof(GetById), new { id = result.EventId }, result);
    }

    [HttpPost("simulate/ecommerce-order")]
    [ProducesResponseType(typeof(PublishEventResponse), StatusCodes.Status202Accepted)]
    public async Task<ActionResult<PublishEventResponse>> SimulateEcommerceOrder(
        [FromBody] SimulateEcommerceOrderRequest? request,
        CancellationToken cancellationToken)
    {
        var req = request ?? new SimulateEcommerceOrderRequest();
        var orderId = $"ORD-{DateTimeOffset.UtcNow:yyyyMMdd}-{Random.Shared.Next(1000, 9999)}";
        var correlationId = $"order-saga-{Guid.NewGuid():N}";

        var payload = new OrderCreatedPayload(
            OrderId: orderId,
            CustomerId: string.IsNullOrWhiteSpace(req.CustomerId) ? $"CUST-{Random.Shared.Next(100, 999)}" : req.CustomerId,
            CustomerEmail: string.IsNullOrWhiteSpace(req.CustomerEmail) ? "customer@eventflow.io" : req.CustomerEmail,
            TotalAmount: req.TotalAmount <= 0 ? 199.99m : req.TotalAmount,
            Currency: string.IsNullOrWhiteSpace(req.Currency) ? "USD" : req.Currency,
            Items:
            [
                new OrderLineItem("SKU-MECH-KB", "Mechanical Keyboard Pro", 1, Math.Round((req.TotalAmount <= 0 ? 199.99m : req.TotalAmount) * 0.65m, 2)),
                new OrderLineItem("SKU-USB-HUB", "Thunderbolt 4 Dock", 1, Math.Round((req.TotalAmount <= 0 ? 199.99m : req.TotalAmount) * 0.35m, 2))
            ],
            SimulateFailure: req.SimulateFailure,
            FailureStage: req.FailureStage);

        var publishRequest = new PublishEventRequest
        {
            EventType = EventTypes.OrderCreated,
            Source = "ecommerce-order-service",
            CorrelationId = correlationId,
            IdempotencyKey = $"order-created:{orderId}",
            RoutingKey = EventTypes.OrderCreated,
            Payload = payload,
            Headers = new Dictionary<string, string>
            {
                ["x-order-id"] = orderId,
                ["x-simulated"] = "true"
            },
            MaxRetries = 3
        };

        var result = await _ingestionService.IngestAsync(publishRequest, "ecommerce-simulator", cancellationToken);
        EventFlowTelemetry.EventsIngested.Add(1, new KeyValuePair<string, object?>("event.type", result.EventType));

        return AcceptedAtAction(nameof(GetById), new { id = result.EventId }, result);
    }

    [HttpGet]
    public async Task<ActionResult<IReadOnlyList<EventSummaryDto>>> List(
        [FromQuery] EventStatus? status = null,
        [FromQuery] string? eventType = null,
        [FromQuery] string? correlationId = null,
        [FromQuery] int take = 50,
        CancellationToken cancellationToken = default)
    {
        var items = await _queryService.ListEventsAsync(status, eventType, correlationId, take, cancellationToken);
        return Ok(items);
    }

    [HttpGet("{id:guid}")]
    public async Task<ActionResult<EventDetailDto>> GetById(Guid id, CancellationToken cancellationToken)
    {
        var detail = await _queryService.GetEventDetailAsync(id, cancellationToken);
        return detail is null ? NotFound() : Ok(detail);
    }

    [HttpPost("/api/internal/notifications")]
    public async Task<IActionResult> BroadcastInternalNotification(
        [FromBody] RealtimeEventNotification notification,
        CancellationToken cancellationToken)
    {
        await _realtimeNotifier.NotifyEventUpdateAsync(notification, cancellationToken);
        return Accepted();
    }
}
