using VectorNNTPD.BackFillerService.Nntp;

namespace VectorNNTPD.BackFillerService.Tests.Nntp
{
    /// <summary>Phase 13: deadline arm/disarm must not cancel the token when disarming a timer.</summary>
    public sealed class NntpIoDeadlineTests
    {
        [Fact]
        public void DisarmTimer_does_not_cancel_token()
        {
            using var caller = new CancellationTokenSource();
            using var deadline = new NntpIoDeadline(caller.Token);
            deadline.Arm(TimeSpan.FromMinutes(1));
            Assert.False(deadline.Token.IsCancellationRequested);

            deadline.DisarmTimer();
            Assert.False(deadline.Token.IsCancellationRequested);
        }

        [Fact]
        public async Task BeginPhase_rearms_without_cancelling_prior_success()
        {
            using var caller = new CancellationTokenSource();
            using var deadline = new NntpIoDeadline(caller.Token);
            deadline.BeginPhase(TimeSpan.FromMilliseconds(50));
            await Task.Delay(5);
            Assert.False(deadline.Token.IsCancellationRequested);

            deadline.BeginPhase(TimeSpan.FromMinutes(1));
            Assert.False(deadline.Token.IsCancellationRequested);
        }

        [Fact]
        public async Task Armed_timeout_cancels_token()
        {
            using var caller = new CancellationTokenSource();
            using var deadline = new NntpIoDeadline(caller.Token);
            deadline.Arm(TimeSpan.FromMilliseconds(30));
            var sawCancel = false;
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(5), deadline.Token);
            }
            catch (OperationCanceledException) when (!caller.IsCancellationRequested)
            {
                sawCancel = true;
            }

            Assert.True(sawCancel);
            Assert.True(deadline.Token.IsCancellationRequested);
        }
    }
}
