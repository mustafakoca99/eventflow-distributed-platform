using System.Collections.Concurrent;
using EventFlow.Application.Abstractions;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace EventFlow.Infrastructure.Caching;

public sealed class RedisIdempotencyStore : IIdempotencyStore
{
    private readonly IConnectionMultiplexer _redis;
    private readonly ILogger<RedisIdempotencyStore> _logger;

    public RedisIdempotencyStore(IConnectionMultiplexer redis, ILogger<RedisIdempotencyStore> logger)
    {
        _redis = redis;
        _logger = logger;
    }

    public async Task<bool> TryAcquireAsync(
        string key,
        Guid eventId,
        string consumerName,
        TimeSpan ttl,
        CancellationToken cancellationToken = default)
    {
        var db = _redis.GetDatabase();
        var redisKey = BuildKey(key, consumerName);
        var acquired = await db.StringSetAsync(redisKey, eventId.ToString(), ttl, When.NotExists);

        if (!acquired)
            _logger.LogDebug("Redis idempotency lock hit for Key={Key} Consumer={Consumer}", key, consumerName);

        return acquired;
    }

    public async Task<bool> ExistsAsync(string key, string consumerName, CancellationToken cancellationToken = default)
    {
        var db = _redis.GetDatabase();
        return await db.KeyExistsAsync(BuildKey(key, consumerName));
    }

    public async Task ReleaseAsync(string key, string consumerName, CancellationToken cancellationToken = default)
    {
        var db = _redis.GetDatabase();
        await db.KeyDeleteAsync(BuildKey(key, consumerName));
    }

    private static string BuildKey(string key, string consumerName)
        => $"eventflow:idempotency:{consumerName.Trim().ToLowerInvariant()}:{key.Trim()}";
}

/// <summary>
/// Thread-safe in-memory idempotency store with TTL eviction for local dev and automated tests.
/// </summary>
public sealed class InMemoryIdempotencyStore : IIdempotencyStore
{
    private readonly ConcurrentDictionary<string, (Guid EventId, DateTimeOffset ExpiresAtUtc)> _store = new(StringComparer.OrdinalIgnoreCase);

    public Task<bool> TryAcquireAsync(
        string key,
        Guid eventId,
        string consumerName,
        TimeSpan ttl,
        CancellationToken cancellationToken = default)
    {
        var now = DateTimeOffset.UtcNow;
        var composite = BuildKey(key, consumerName);

        if (_store.TryGetValue(composite, out var existing))
        {
            if (existing.ExpiresAtUtc > now)
                return Task.FromResult(false);

            _store.TryRemove(composite, out _);
        }

        var added = _store.TryAdd(composite, (eventId, now.Add(ttl)));
        return Task.FromResult(added);
    }

    public Task<bool> ExistsAsync(string key, string consumerName, CancellationToken cancellationToken = default)
    {
        var composite = BuildKey(key, consumerName);
        if (_store.TryGetValue(composite, out var existing) && existing.ExpiresAtUtc > DateTimeOffset.UtcNow)
            return Task.FromResult(true);

        return Task.FromResult(false);
    }

    public Task ReleaseAsync(string key, string consumerName, CancellationToken cancellationToken = default)
    {
        _store.TryRemove(BuildKey(key, consumerName), out _);
        return Task.CompletedTask;
    }

    private static string BuildKey(string key, string consumerName)
        => $"{consumerName.Trim().ToLowerInvariant()}::{key.Trim()}";
}
