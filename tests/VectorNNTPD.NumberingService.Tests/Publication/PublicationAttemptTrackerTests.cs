using VectorNNTPD.NumberingService.Publication;

namespace VectorNNTPD.NumberingService.Tests.Publication
{
    /// <summary>Publisher-confirm correlation, timeout, return, retirement, and tombstone bounds.</summary>
    public sealed class PublicationAttemptTrackerTests
    {
        /// <summary>A positive confirm without a mandatory return completes the attempt as succeeded.</summary>
        [Fact]
        public async Task PositiveConfirmWithoutReturn_SucceedsWhileActive()
        {
            var tracker = CreateTracker();
            var handle = tracker.Register(1, "logical");
            var outcomes = tracker.ProcessConfirm(1, multiple: false);
            Assert.Single(outcomes);
            Assert.Equal(PublicationAttemptStatus.Succeeded, outcomes[0].Status);
            Assert.Equal(PublicationAttemptStatus.Succeeded, (await handle.Completion).Status);
        }

        /// <summary>A mandatory return followed by a confirm completes the attempt as failed, not succeeded.</summary>
        /// <summary>A mandatory return followed by a confirm fails the attempt and does not succeed.</summary>
        [Fact]
        public async Task ReturnThenConfirm_FailsAndDoesNotSucceed()
        {
            var tracker = CreateTracker();
            var handle = tracker.Register(1, "logical");
            Assert.Empty(tracker.ProcessReturn(1)!);
            var outcomes = tracker.ProcessConfirm(1, multiple: false);
            Assert.Single(outcomes);
            Assert.Equal(PublicationAttemptStatus.Failed, outcomes[0].Status);
            Assert.Equal(PublicationAttemptStatus.Failed, (await handle.Completion).Status);
        }

        /// <summary>A negative confirm completes the attempt as failed.</summary>
        /// <summary>A negative confirm fails the attempt.</summary>
        [Fact]
        public async Task NegativeConfirm_Fails()
        {
            var tracker = CreateTracker();
            var handle = tracker.Register(1, "logical");
            var outcomes = tracker.ProcessNack(1, multiple: false);
            Assert.Equal(PublicationAttemptStatus.Failed, outcomes[0].Status);
            Assert.Equal(PublicationAttemptStatus.Failed, (await handle.Completion).Status);
        }

        /// <summary>
        /// A timeout marks the attempt uncertain. A later confirm does not resurrect success and the attempt remains a tombstone.
        /// </summary>
        [Fact]
        public async Task TimeoutThenLateConfirm_DoesNotResurrectSuccess()
        {
            var clock = new ManualTimeProvider();
            var tracker = new PublicationAttemptTracker(1, TimeSpan.FromSeconds(1), 8, clock);
            var handle = tracker.Register(1, "logical");
            clock.Advance(TimeSpan.FromSeconds(2));
            var timedOut = tracker.ProcessTimeouts();
            Assert.Single(timedOut);
            Assert.Equal(PublicationAttemptStatus.Uncertain, timedOut[0].Status);
            Assert.Empty(tracker.ProcessConfirm(1, multiple: false));
            Assert.Equal(PublicationAttemptStatus.Uncertain, (await handle.Completion).Status);
            Assert.Equal(1, tracker.TombstoneCount);
        }

        /// <summary>A return that cannot be correlated returns null, requiring publisher-channel retirement.</summary>
        [Fact]
        public void UnmatchedReturn_RequiresChannelRetirement()
        {
            var tracker = CreateTracker();
            tracker.Register(1, "logical");
            Assert.Null(tracker.ProcessReturn(99));
        }

        /// <summary>
        /// Cleanup after quiescence fails while a callback is still in flight, then succeeds after retire, detach, dispose, and callback exit.
        /// </summary>
        [Fact]
        public void QuiescenceCleanup_RequiresRetireDetachDisposeAndIdleCallbacks()
        {
            var tracker = CreateTracker();
            tracker.Register(1, "logical");
            tracker.EnterCallback();
            tracker.Retire();
            tracker.MarkHandlersDetached();
            tracker.MarkChannelDisposed();
            Assert.False(tracker.TryCleanupAfterQuiescence());
            tracker.ExitCallback();
            Assert.True(tracker.TryCleanupAfterQuiescence());
            Assert.True(tracker.IsCleaned);
        }

        /// <summary>Channel retirement marks an active attempt uncertain; a later confirm does not resurrect success.</summary>
        [Fact]
        public async Task ChannelRetirement_MarksActiveAttemptUncertain()
        {
            var tracker = CreateTracker();
            var handle = tracker.Register(1, "logical");
            var outcomes = tracker.Retire();
            Assert.Single(outcomes);
            Assert.Equal(PublicationAttemptStatus.Uncertain, outcomes[0].Status);
            Assert.Equal(PublicationAttemptStatus.Uncertain, (await handle.Completion).Status);
            Assert.Empty(tracker.ProcessConfirm(1, multiple: false));
        }

        /// <summary>
        /// When the tombstone bound is reached, live tombstones are retained rather than dropped.
        /// </summary>
        [Fact]
        public void TombstoneBound_IsReachedWithoutDroppingLiveTombstones()
        {
            var clock = new ManualTimeProvider();
            var tracker = new PublicationAttemptTracker(1, TimeSpan.FromMilliseconds(1), 2, clock);
            tracker.Register(1, "a");
            tracker.Register(2, "b");
            clock.Advance(TimeSpan.FromSeconds(1));
            tracker.ProcessTimeouts();
            Assert.True(tracker.TombstoneBoundReached);
            Assert.Equal(2, tracker.TombstoneCount);
        }

        /// <summary>Creates a tracker with a 10-second confirm timeout and tombstone limit 8.</summary>
        /// <returns>A tracker using the system clock.</returns>
        private static PublicationAttemptTracker CreateTracker() =>
            new(1, TimeSpan.FromSeconds(10), 8, TimeProvider.System);
    }

    /// <summary>Controllable UTC clock used by timeout and identity-expiry tests.</summary>
    internal sealed class ManualTimeProvider : TimeProvider
    {
        /// <summary>Current UTC instant. Starts at Unix epoch.</summary>
        private DateTimeOffset _utcNow = DateTimeOffset.UnixEpoch;

        /// <inheritdoc />
        public override DateTimeOffset GetUtcNow() => _utcNow;

        /// <summary>Advances the clock by <paramref name="delta"/>.</summary>
        /// <param name="delta">Duration to add to the current UTC instant.</param>
        internal void Advance(TimeSpan delta) => _utcNow += delta;
    }
}
