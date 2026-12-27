using System.Net.Http;
using Bytex.Live.Network;

namespace Bytex.Live.Tests.Network;

/// <summary>
/// A venue whose time endpoint is down must not turn every signed request into another call to that endpoint:
/// a failure falls back to the previous offset (or this machine's clock), the endpoint is probed at most once
/// per failure-retry interval, and connecting always measures again whatever the last read said.
/// </summary>
public sealed class VenueClockFailureBackoffTests
{
    [Fact]
    public async Task A_failed_time_read_is_not_repeated_on_every_signed_request()
    {
        VenueClock clock = new("BINANCE");
        int calls = 0;

        Task<long> FailingEndpoint(CancellationToken _)
        {
            calls++;
            throw new HttpRequestException("venue time endpoint unreachable");
        }

        await clock.MeasureAsync(FailingEndpoint, CancellationToken.None);
        Assert.Equal(1, calls);
        Assert.False(clock.IsMeasured);

        await clock.EnsureFreshAsync(FailingEndpoint, CancellationToken.None);
        await clock.EnsureFreshAsync(FailingEndpoint, CancellationToken.None);
        await clock.EnsureFreshAsync(FailingEndpoint, CancellationToken.None);

        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task Connecting_measures_again_whatever_the_last_failure_said()
    {
        VenueClock clock = new("TEST");
        int calls = 0;

        Task<long> FailingEndpoint(CancellationToken _)
        {
            calls++;
            throw new HttpRequestException("the venue's time endpoint is down");
        }

        Task<long> GoodEndpoint(CancellationToken _)
        {
            calls++;
            return Task.FromResult(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        }

        await clock.MeasureAsync(FailingEndpoint, CancellationToken.None);
        await clock.EnsureFreshAsync(FailingEndpoint, CancellationToken.None);

        // A refused timestamp stays bounded while the endpoint is failing: probing it again cannot correct the
        // offset, so the signed requests keep going out on the clock the engine has.
        clock.MarkStale();
        await clock.EnsureFreshAsync(FailingEndpoint, CancellationToken.None);
        Assert.Equal(1, calls);
        Assert.False(clock.IsMeasured);

        // Connecting is what takes the measurement, so it attempts again and the offset goes in.
        await clock.MeasureAsync(GoodEndpoint, CancellationToken.None);
        Assert.Equal(2, calls);
        Assert.True(clock.IsMeasured);
    }

    [Fact]
    public async Task Caller_cancellation_does_not_arm_the_failure_backoff()
    {
        VenueClock clock = new("TEST");
        int calls = 0;
        using CancellationTokenSource stop = new();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => clock.MeasureAsync(_ =>
        {
            calls++;
            stop.Cancel();
            return Task.FromCanceled<long>(stop.Token);
        }, stop.Token));
        Assert.Equal(1, calls);

        // The cancellation was the caller's, not the endpoint's: the next signed request still measures.
        await clock.EnsureFreshAsync(_ =>
        {
            calls++;
            return Task.FromResult(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        }, CancellationToken.None);
        Assert.True(clock.IsMeasured);
        Assert.Equal(2, calls);
    }
}