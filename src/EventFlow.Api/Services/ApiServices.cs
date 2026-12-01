using EventFlow.Api.Hubs;
using EventFlow.Application.Abstractions;
using EventFlow.Application.Services;
using EventFlow.Contracts.Responses;
using Microsoft.AspNetCore.SignalR;

namespace EventFlow.Api.Services;

public sealed class SignalRRealtimeNotifier : IRealtimeNotifier
{
    private readonly IHubContext<EventStreamHub> _hubContext;

    public SignalRRealtimeNotifier(IHubContext<EventStreamHub> hubContext)
    {
        _hubContext = hubContext;
    }

    public async Task NotifyEventUpdateAsync(
        RealtimeEventNotification notification,
        CancellationToken cancellationToken = default)
    {
        await _hubContext.Clients.All.SendAsync("EventUpdated", notification, cancellationToken);

        if (!string.IsNullOrWhiteSpace(notification.CorrelationId))
        {
            await _hubContext.Clients
                .Group($"corr:{notification.CorrelationId}")
                .SendAsync("CorrelationUpdated", notification, cancellationToken);
        }
    }
}

public sealed class OutboxBackgroundProcessor : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<OutboxBackgroundProcessor> _logger;
    private readonly TimeSpan _pollInterval;

    public OutboxBackgroundProcessor(
        IServiceScopeFactory scopeFactory,
        IConfiguration configuration,
        ILogger<OutboxBackgroundProcessor> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
        var intervalMs = configuration.GetValue<int?>("Outbox:PollIntervalMs") ?? 1000;
        _pollInterval = TimeSpan.FromMilliseconds(Math.Max(200, intervalMs));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("OutboxBackgroundProcessor started with {IntervalMs}ms poll interval.", _pollInterval.TotalMilliseconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = _scopeFactory.CreateScope();
                var dispatcher = scope.ServiceProvider.GetRequiredService<OutboxDispatcherService>();
                var count = await dispatcher.DispatchPendingBatchAsync(25, stoppingToken);

                if (count > 0)
                    _logger.LogInformation("Dispatched {Count} outbox message(s).", count);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in OutboxBackgroundProcessor loop.");
            }

            await Task.Delay(_pollInterval, stoppingToken);
        }
    }
}
