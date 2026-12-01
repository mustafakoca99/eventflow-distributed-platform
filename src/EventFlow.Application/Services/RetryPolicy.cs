using EventFlow.Application.Abstractions;

namespace EventFlow.Application.Services;

public sealed class SystemClock : IClock
{
    public DateTimeOffset UtcNow => DateTimeOffset.UtcNow;
}

public sealed class ExponentialBackoffRetryOptions
{
    public TimeSpan BaseDelay { get; init; } = TimeSpan.FromSeconds(2);
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromMinutes(5);
    public double BackoffFactor { get; init; } = 2.0;
    public bool EnableJitter { get; init; } = true;
}

public sealed class ExponentialBackoffRetryPolicy : IRetryPolicy
{
    private readonly ExponentialBackoffRetryOptions _options;

    public ExponentialBackoffRetryPolicy(ExponentialBackoffRetryOptions? options = null)
    {
        _options = options ?? new ExponentialBackoffRetryOptions();
    }

    public bool ShouldRetry(int currentRetryCount, int maxRetries)
        => currentRetryCount < maxRetries;

    public TimeSpan CalculateDelay(int retryAttempt)
    {
        var attempt = Math.Max(1, retryAttempt);
        var rawMs = _options.BaseDelay.TotalMilliseconds * Math.Pow(_options.BackoffFactor, attempt - 1);
        var clampedMs = Math.Min(rawMs, _options.MaxDelay.TotalMilliseconds);

        if (_options.EnableJitter)
        {
            var jitterFactor = 0.8 + (Random.Shared.NextDouble() * 0.4); // +/- 20% jitter
            clampedMs = Math.Min(clampedMs * jitterFactor, _options.MaxDelay.TotalMilliseconds);
        }

        return TimeSpan.FromMilliseconds(Math.Max(100, clampedMs));
    }
}
