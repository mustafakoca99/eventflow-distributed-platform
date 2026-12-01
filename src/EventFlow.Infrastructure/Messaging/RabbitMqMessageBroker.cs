using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Events;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace EventFlow.Infrastructure.Messaging;

public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMq";

    public bool Enabled { get; set; } = true;
    public string HostName { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";
    public string VirtualHost { get; set; } = "/";
    public ushort PrefetchCount { get; set; } = 10;
}

public static class RabbitMqTopology
{
    public const string RetryQueue = "eventflow.retry.queue";

    public static async Task DeclareAsync(IChannel channel, CancellationToken cancellationToken = default)
    {
        await channel.ExchangeDeclareAsync(
            exchange: EventRouting.ExchangeName,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken);

        await channel.ExchangeDeclareAsync(
            exchange: EventRouting.RetryExchangeName,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken);

        await channel.ExchangeDeclareAsync(
            exchange: EventRouting.DeadLetterExchangeName,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken);

        // Dead Letter Queue
        await channel.QueueDeclareAsync(
            queue: EventRouting.DeadLetterQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queue: EventRouting.DeadLetterQueue,
            exchange: EventRouting.DeadLetterExchangeName,
            routingKey: "#",
            cancellationToken: cancellationToken);

        // Retry Queue with DLX back to main topic exchange after per-message TTL expires
        await channel.QueueDeclareAsync(
            queue: RetryQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-dead-letter-exchange"] = EventRouting.ExchangeName
            },
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queue: RetryQueue,
            exchange: EventRouting.RetryExchangeName,
            routingKey: "retry",
            cancellationToken: cancellationToken);

        var dlxArgs = new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = EventRouting.DeadLetterExchangeName
        };

        // Order Worker Queue
        await channel.QueueDeclareAsync(EventRouting.OrderQueue, durable: true, exclusive: false, autoDelete: false, arguments: dlxArgs, cancellationToken: cancellationToken);
        await channel.QueueBindAsync(EventRouting.OrderQueue, EventRouting.ExchangeName, "order.#", cancellationToken: cancellationToken);
        await channel.QueueBindAsync(EventRouting.OrderQueue, EventRouting.ExchangeName, "inventory.#", cancellationToken: cancellationToken);

        // Payment Worker Queue
        await channel.QueueDeclareAsync(EventRouting.PaymentQueue, durable: true, exclusive: false, autoDelete: false, arguments: dlxArgs, cancellationToken: cancellationToken);
        await channel.QueueBindAsync(EventRouting.PaymentQueue, EventRouting.ExchangeName, "payment.#", cancellationToken: cancellationToken);

        // Notification Worker Queue
        await channel.QueueDeclareAsync(EventRouting.NotificationQueue, durable: true, exclusive: false, autoDelete: false, arguments: dlxArgs, cancellationToken: cancellationToken);
        await channel.QueueBindAsync(EventRouting.NotificationQueue, EventRouting.ExchangeName, "notification.#", cancellationToken: cancellationToken);
    }
}

public sealed class RabbitMqConnectionProvider : IAsyncDisposable
{
    private readonly RabbitMqOptions _options;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private IConnection? _connection;

    public RabbitMqConnectionProvider(IOptions<RabbitMqOptions> options)
    {
        _options = options.Value;
    }

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (_connection is { IsOpen: true })
            return _connection;

        await _lock.WaitAsync(cancellationToken);
        try
        {
            if (_connection is { IsOpen: true })
                return _connection;

            var factory = new ConnectionFactory
            {
                HostName = _options.HostName,
                Port = _options.Port,
                UserName = _options.UserName,
                Password = _options.Password,
                VirtualHost = _options.VirtualHost,
                AutomaticRecoveryEnabled = true,
                TopologyRecoveryEnabled = true
            };

            _connection = await factory.CreateConnectionAsync(cancellationToken);
            return _connection;
        }
        finally
        {
            _lock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
        {
            await _connection.CloseAsync();
            _connection.Dispose();
        }
        _lock.Dispose();
    }
}

public sealed class RabbitMqMessageBroker : IMessageBroker
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);

    private readonly RabbitMqConnectionProvider _connectionProvider;
    private readonly ILogger<RabbitMqMessageBroker> _logger;
    private bool _topologyDeclared;

    public RabbitMqMessageBroker(
        RabbitMqConnectionProvider connectionProvider,
        ILogger<RabbitMqMessageBroker> logger)
    {
        _connectionProvider = connectionProvider;
        _logger = logger;
    }

    public async Task PublishAsync(
        string exchange,
        string routingKey,
        EventEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        var connection = await _connectionProvider.GetConnectionAsync(cancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

        if (!_topologyDeclared)
        {
            await RabbitMqTopology.DeclareAsync(channel, cancellationToken);
            _topologyDeclared = true;
        }

        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(envelope, SerializerOptions));
        var props = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json",
            MessageId = envelope.EventId.ToString(),
            CorrelationId = envelope.CorrelationId,
            Type = envelope.EventType,
            Timestamp = new AmqpTimestamp(envelope.OccurredAtUtc.ToUnixTimeSeconds()),
            Headers = new Dictionary<string, object?>
            {
                ["x-idempotency-key"] = envelope.IdempotencyKey,
                ["x-retry-count"] = envelope.RetryCount,
                ["x-source"] = envelope.Source
            }
        };

        await channel.BasicPublishAsync(
            exchange: exchange,
            routingKey: routingKey,
            mandatory: false,
            basicProperties: props,
            body: body,
            cancellationToken: cancellationToken);

        _logger.LogDebug("RabbitMQ published EventId={EventId} Exchange={Exchange} RoutingKey={RoutingKey}",
            envelope.EventId, exchange, routingKey);
    }

    public async Task PublishRetryAsync(
        EventEnvelope envelope,
        TimeSpan delay,
        CancellationToken cancellationToken = default)
    {
        var connection = await _connectionProvider.GetConnectionAsync(cancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

        if (!_topologyDeclared)
        {
            await RabbitMqTopology.DeclareAsync(channel, cancellationToken);
            _topologyDeclared = true;
        }

        // Create a dedicated TTL-backed delay queue or publish with expiration to retry exchange
        // Per-message Expiration + x-dead-letter-routing-key preserves the original routing key!
        var retryQueueName = $"eventflow.retry.{envelope.RoutingKey.Replace('.', '_')}.{(int)delay.TotalMilliseconds}ms";
        await channel.QueueDeclareAsync(
            queue: retryQueueName,
            durable: true,
            exclusive: false,
            autoDelete: true,
            arguments: new Dictionary<string, object?>
            {
                ["x-message-ttl"] = Math.Max(1000, (int)delay.TotalMilliseconds),
                ["x-dead-letter-exchange"] = EventRouting.ExchangeName,
                ["x-dead-letter-routing-key"] = envelope.RoutingKey,
                ["x-expires"] = Math.Max(60_000, (int)delay.TotalMilliseconds * 4)
            },
            cancellationToken: cancellationToken);

        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(envelope, SerializerOptions));
        var props = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json",
            MessageId = envelope.EventId.ToString(),
            CorrelationId = envelope.CorrelationId,
            Headers = new Dictionary<string, object?>
            {
                ["x-retry-count"] = envelope.RetryCount,
                ["x-original-routing-key"] = envelope.RoutingKey
            }
        };

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: retryQueueName,
            mandatory: false,
            basicProperties: props,
            body: body,
            cancellationToken: cancellationToken);

        _logger.LogInformation("Scheduled RabbitMQ retry for EventId={EventId} Attempt={Attempt} DelayMs={DelayMs}",
            envelope.EventId, envelope.RetryCount, (int)delay.TotalMilliseconds);
    }

    public async Task PublishDeadLetterAsync(
        EventEnvelope envelope,
        string consumerName,
        string errorMessage,
        CancellationToken cancellationToken = default)
    {
        var connection = await _connectionProvider.GetConnectionAsync(cancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

        if (!_topologyDeclared)
        {
            await RabbitMqTopology.DeclareAsync(channel, cancellationToken);
            _topologyDeclared = true;
        }

        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(envelope, SerializerOptions));
        var props = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json",
            MessageId = envelope.EventId.ToString(),
            CorrelationId = envelope.CorrelationId,
            Headers = new Dictionary<string, object?>
            {
                ["x-consumer-name"] = consumerName,
                ["x-error-message"] = errorMessage,
                ["x-retry-count"] = envelope.RetryCount
            }
        };

        await channel.BasicPublishAsync(
            exchange: EventRouting.DeadLetterExchangeName,
            routingKey: envelope.RoutingKey,
            mandatory: false,
            basicProperties: props,
            body: body,
            cancellationToken: cancellationToken);

        _logger.LogWarning("Published EventId={EventId} to RabbitMQ DLX from Consumer={Consumer}",
            envelope.EventId, consumerName);
    }
}

/// <summary>
/// Thread-safe in-memory message broker used in tests and standalone local mode when RabbitMQ is disabled.
/// </summary>
public sealed class InMemoryMessageBroker : IMessageBroker
{
    private readonly ConcurrentQueue<(string Exchange, string RoutingKey, EventEnvelope Envelope)> _published = new();
    private readonly Channel<(string RoutingKey, EventEnvelope Envelope)> _channel = Channel.CreateUnbounded<(string, EventEnvelope)>();

    public IReadOnlyCollection<(string Exchange, string RoutingKey, EventEnvelope Envelope)> PublishedMessages => _published.ToArray();
    public ChannelReader<(string RoutingKey, EventEnvelope Envelope)> Reader => _channel.Reader;

    public async Task PublishAsync(string exchange, string routingKey, EventEnvelope envelope, CancellationToken cancellationToken = default)
    {
        _published.Enqueue((exchange, routingKey, envelope));
        await _channel.Writer.WriteAsync((routingKey, envelope), cancellationToken);
    }

    public Task PublishRetryAsync(EventEnvelope envelope, TimeSpan delay, CancellationToken cancellationToken = default)
    {
        _published.Enqueue((EventRouting.RetryExchangeName, envelope.RoutingKey, envelope));
        _ = Task.Run(async () =>
        {
            try
            {
                await Task.Delay(delay, cancellationToken);
                await _channel.Writer.WriteAsync((envelope.RoutingKey, envelope), cancellationToken);
            }
            catch (OperationCanceledException)
            {
            }
        }, CancellationToken.None);
        return Task.CompletedTask;
    }

    public Task PublishDeadLetterAsync(EventEnvelope envelope, string consumerName, string errorMessage, CancellationToken cancellationToken = default)
    {
        _published.Enqueue((EventRouting.DeadLetterExchangeName, envelope.RoutingKey, envelope));
        return Task.CompletedTask;
    }
}
