using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.ReaderService.RabbitMq.ArticleWork;

namespace VectorNNTPD.ReaderService.Tests.RabbitMq.ArticleWork;

/// <summary>
/// The fixed BackFiller retrieval budget: absolute from start, monotonic, linked to the caller, and able to tell
/// its own expiry from caller cancellation.
/// </summary>
public sealed class ArticleWorkRetrievalDeadlineTests
{
    [Fact]
    public void HardLimit_IsThirtySeconds()
    {
        Assert.Equal(TimeSpan.FromSeconds(30), ArticleWorkRetrievalDeadline.HardLimit);
    }

    [Fact]
    public void Expires_ExactlyAtHardLimit_NotBefore()
    {
        var time = new FakeTimeProvider();
        using var deadline = ArticleWorkRetrievalDeadline.Start(time, CancellationToken.None);

        time.Advance(ArticleWorkRetrievalDeadline.HardLimit - TimeSpan.FromTicks(1));
        Assert.False(deadline.Token.IsCancellationRequested);
        Assert.False(deadline.IsExpired);
        Assert.False(deadline.WasDeadlineTriggered);
        Assert.Equal(TimeSpan.FromTicks(1), deadline.Remaining);

        time.Advance(TimeSpan.FromTicks(1));
        Assert.True(deadline.Token.IsCancellationRequested);
        Assert.True(deadline.IsExpired);
        Assert.True(deadline.WasDeadlineTriggered);
        Assert.False(deadline.IsCallerCanceled);
        Assert.Equal(TimeSpan.Zero, deadline.Remaining);
    }

    [Fact]
    public void Remaining_IsAbsoluteFromStart_AndNeverResets()
    {
        var time = new FakeTimeProvider();
        using var deadline = ArticleWorkRetrievalDeadline.Start(time, CancellationToken.None);

        time.Advance(TimeSpan.FromSeconds(25));
        Assert.Equal(TimeSpan.FromSeconds(25), deadline.Elapsed);
        Assert.Equal(TimeSpan.FromSeconds(5), deadline.Remaining);

        // A nested stage timeout linked to the budget cannot outlive it.
        using var stage = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token);
        stage.CancelAfter(TimeSpan.FromSeconds(15));
        time.Advance(TimeSpan.FromSeconds(5));
        Assert.True(stage.IsCancellationRequested);
        Assert.True(deadline.WasDeadlineTriggered);
    }

    [Fact]
    public async Task CallerCancellation_IsNotDeadlineExpiry()
    {
        var time = new FakeTimeProvider();
        using var caller = new CancellationTokenSource();
        using var deadline = ArticleWorkRetrievalDeadline.Start(time, caller.Token);

        await caller.CancelAsync();

        Assert.True(deadline.Token.IsCancellationRequested);
        Assert.True(deadline.IsCallerCanceled);
        Assert.False(deadline.IsExpired);
        Assert.False(deadline.WasDeadlineTriggered);
    }

    [Fact]
    public async Task CallerCancellationAfterExpiry_WinsOverDeadline()
    {
        var time = new FakeTimeProvider();
        using var caller = new CancellationTokenSource();
        using var deadline = ArticleWorkRetrievalDeadline.Start(time, caller.Token);

        time.Advance(ArticleWorkRetrievalDeadline.HardLimit);
        Assert.True(deadline.WasDeadlineTriggered);
        await caller.CancelAsync();

        Assert.True(deadline.IsExpired);
        Assert.False(deadline.WasDeadlineTriggered);
    }

    [Fact]
    public void AlreadyCancelledCaller_YieldsCancelledToken()
    {
        var time = new FakeTimeProvider();
        using var deadline = ArticleWorkRetrievalDeadline.Start(time, new CancellationToken(canceled: true));

        Assert.True(deadline.Token.IsCancellationRequested);
        Assert.False(deadline.WasDeadlineTriggered);
    }
}
