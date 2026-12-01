using EventFlow.Application.Services;

namespace UnitTests.Application;

public sealed class RetryPolicyTests
{
    [Fact]
    public void CalculateDelay_WithoutJitter_FollowsExponentialBackoffAndRespectsMaxCap()
    {
        var policy = new ExponentialBackoffRetryPolicy(new ExponentialBackoffRetryOptions
        {
            BaseDelay = TimeSpan.FromSeconds(2),
            MaxDelay = TimeSpan.FromSeconds(10),
            BackoffFactor = 2.0,
            EnableJitter = false
        });

        Assert.Equal(TimeSpan.FromSeconds(2), policy.CalculateDelay(1));
        Assert.Equal(TimeSpan.FromSeconds(4), policy.CalculateDelay(2));
        Assert.Equal(TimeSpan.FromSeconds(8), policy.CalculateDelay(3));
        Assert.Equal(TimeSpan.FromSeconds(10), policy.CalculateDelay(4)); // capped at MaxDelay
    }

    [Fact]
    public void CalculateDelay_WithJitter_StaysWithinExpectedBounds()
    {
        var policy = new ExponentialBackoffRetryPolicy(new ExponentialBackoffRetryOptions
        {
            BaseDelay = TimeSpan.FromSeconds(5),
            MaxDelay = TimeSpan.FromMinutes(1),
            BackoffFactor = 2.0,
            EnableJitter = true
        });

        var delay = policy.CalculateDelay(2); // raw = 10s, jitter range = [8s, 12s]
        Assert.InRange(delay.TotalSeconds, 8.0, 12.0);
    }

    [Theory]
    [InlineData(0, 3, true)]
    [InlineData(2, 3, true)]
    [InlineData(3, 3, false)]
    [InlineData(0, 0, false)]
    public void ShouldRetry_EvaluatesRetryBudget(int current, int max, bool expected)
    {
        var policy = new ExponentialBackoffRetryPolicy();
        Assert.Equal(expected, policy.ShouldRetry(current, max));
    }
}
