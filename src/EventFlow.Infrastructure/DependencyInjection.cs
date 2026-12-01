using EventFlow.Application.Abstractions;
using EventFlow.Infrastructure.Caching;
using EventFlow.Infrastructure.Messaging;
using EventFlow.Infrastructure.Observability;
using EventFlow.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using StackExchange.Redis;

namespace EventFlow.Infrastructure;

public static class DependencyInjection
{
    public static IServiceCollection AddEventFlowInfrastructure(
        this IServiceCollection services,
        IConfiguration configuration,
        string serviceName)
    {
        var useInMemoryDb = configuration.GetValue<bool>("Database:UseInMemory");
        var pgConnection = configuration.GetConnectionString("PostgreSQL");

        services.AddDbContext<EventFlowDbContext>(options =>
        {
            if (useInMemoryDb || string.IsNullOrWhiteSpace(pgConnection))
            {
                var dbName = configuration["Database:InMemoryName"] ?? "EventFlowLocalDb";
                options.UseInMemoryDatabase(dbName);
            }
            else
            {
                options.UseNpgsql(pgConnection, npgsql =>
                {
                    npgsql.EnableRetryOnFailure(maxRetryCount: 5, maxRetryDelay: TimeSpan.FromSeconds(10), errorCodesToAdd: null);
                });
            }
        });

        services.AddScoped<IUnitOfWork>(sp => sp.GetRequiredService<EventFlowDbContext>());
        services.AddScoped<IEventRepository, EventRepository>();
        services.AddScoped<IOutboxRepository, OutboxRepository>();
        services.AddScoped<IDeadLetterRepository, DeadLetterRepository>();
        services.AddScoped<IRoutingRuleRepository, RoutingRuleRepository>();
        services.AddScoped<IAuditLogRepository, AuditLogRepository>();

        // Messaging: RabbitMQ or In-Memory fallback
        services.Configure<RabbitMqOptions>(configuration.GetSection(RabbitMqOptions.SectionName));
        var rabbitEnabled = configuration.GetValue<bool>("RabbitMq:Enabled");

        if (rabbitEnabled)
        {
            services.AddSingleton<RabbitMqConnectionProvider>();
            services.AddSingleton<IMessageBroker, RabbitMqMessageBroker>();
        }
        else
        {
            services.AddSingleton<InMemoryMessageBroker>();
            services.AddSingleton<IMessageBroker>(sp => sp.GetRequiredService<InMemoryMessageBroker>());
        }

        // Idempotency: Redis or In-Memory fallback
        var redisConnection = configuration.GetConnectionString("Redis");
        var redisEnabled = configuration.GetValue<bool>("Redis:Enabled");

        if (redisEnabled && !string.IsNullOrWhiteSpace(redisConnection))
        {
            services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redisConnection));
            services.AddSingleton<IIdempotencyStore, RedisIdempotencyStore>();
        }
        else
        {
            services.AddSingleton<IIdempotencyStore, InMemoryIdempotencyStore>();
        }

        services.TryAddSingleton<IRealtimeNotifier, NullRealtimeNotifier>();

        services.AddEventFlowObservability(configuration, serviceName);

        return services;
    }
}
