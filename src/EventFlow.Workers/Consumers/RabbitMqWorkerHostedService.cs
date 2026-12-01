using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Responses;
using EventFlow.Infrastructure.Messaging;
using EventFlow.Workers.Processing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace EventFlow.Workers.Consumers;

public sealed class HttpRealtimeNotifier : IRealtimeNotifier
{
    private readonly HttpClient _httpClient;
    private readonly ILogger<HttpRealtimeNotifier> _logger;

    public HttpRealtimeNotifier(HttpClient httpClient, ILogger<HttpRealtimeNotifier> logger)
    {
        _httpClient = httpClient;
        _logger = logger;
    }

    public async Task NotifyEventUpdateAsync(
        RealtimeEventNotification notification,
        CancellationToken cancellationToken = default)
    {
        try
        {
            await _httpClient.PostAsJsonAsync("/api/internal/notifications", notification, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Unable to relay real-time notification to EventFlow.Api.");
        }
    }
}

public sealed class RabbitMqWorkerHostedService<THandler> : BackgroundService
    where THandler : class, IEventWorkerHandler
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqWorkerHostedService<THandler>> _logger;

    public RabbitMqWorkerHostedService(
        IServiceScopeFactory scopeFactory,
        RabbitMqConnectionProvider connectionProvider,
        IOptions<RabbitMqOptions> options,
        ILogger<RabbitMqWorkerHostedService<THandler>> logger)
    {
        _scopeFactory = scopeFactory;
        _connectionProvider = connectionProvider;
        _options = options.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        string queueName;
        string consumerName;
        using (var initScope = _scopeFactory.CreateScope())
        {
            var handler = initScope.ServiceProvider.GetRequiredService<THandler>();
            queueName = handler.QueueName;
            consumerName = handler.ConsumerName;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var connection = await _connectionProvider.GetConnectionAsync(stoppingToken);
                await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

                await RabbitMqTopology.DeclareAsync(channel, stoppingToken);
                await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: _options.PrefetchCount, global: false, cancellationToken: stoppingToken);

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += async (_, ea) =>
                {
                    try
                    {
                        var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                        var envelope = JsonSerializer.Deserialize<EventEnvelope>(json, SerializerOptions);
                        if (envelope is null)
                        {
                            await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
                            return;
                        }

                        using var scope = _scopeFactory.CreateScope();
                        var pipeline = scope.ServiceProvider.GetRequiredService<EventProcessingPipeline>();
                        var handler = scope.ServiceProvider.GetRequiredService<THandler>();

                        await pipeline.ExecuteAsync(envelope, handler, stoppingToken);
                        await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Unhandled consumer error in {Consumer}", consumerName);
                        await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
                    }
                };

                await channel.BasicConsumeAsync(queue: queueName, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
                _logger.LogInformation("{Consumer} listening on RabbitMQ queue '{Queue}'", consumerName, queueName);

                await Task.Delay(Timeout.Infinite, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "{Consumer} lost RabbitMQ connection; retrying in 5s...", consumerName);
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }
}
