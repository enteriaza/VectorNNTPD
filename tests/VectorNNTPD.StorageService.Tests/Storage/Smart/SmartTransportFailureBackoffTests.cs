using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses transport-failure backoff without treating collection failure as healthy.
    /// </summary>
    public sealed class SmartTransportFailureBackoffTests
    {
        /// <summary>
        /// Verifies first failure schedules initial delay then increases.
        /// </summary>
        [Fact]
        public void FirstFailure_SchedulesInitialDelay_ThenIncreases()
        {
            var time = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-11T10:00:00Z"));
            var backoff = new SmartTransportFailureBackoff(
                TimeSpan.FromSeconds(30),
                TimeSpan.FromMinutes(15),
                time);

            Assert.False(backoff.ShouldSkip("serial:a", out _));
            backoff.RecordFailure("serial:a");
            Assert.Equal(1, backoff.GetConsecutiveFailures("serial:a"));
            Assert.Equal(TimeSpan.FromSeconds(30), backoff.DelayAfterFailures(1));
            Assert.True(backoff.ShouldSkip("serial:a", out var remaining));
            Assert.Equal(TimeSpan.FromSeconds(30), remaining);

            time.Advance(TimeSpan.FromSeconds(30));
            Assert.False(backoff.ShouldSkip("serial:a", out _));
            backoff.RecordFailure("serial:a");
            Assert.Equal(2, backoff.GetConsecutiveFailures("serial:a"));
            Assert.Equal(TimeSpan.FromSeconds(60), backoff.DelayAfterFailures(2));
            Assert.True(backoff.ShouldSkip("serial:a", out remaining));
            Assert.Equal(TimeSpan.FromSeconds(60), remaining);
        }
        /// <summary>
        /// Verifies delay caps at maximum.
        /// </summary>
        [Fact]
        public void Delay_CapsAtMaximum()
        {
            var time = new FakeTimeProvider();
            var backoff = new SmartTransportFailureBackoff(
                TimeSpan.FromSeconds(30),
                TimeSpan.FromMinutes(2),
                time);

            Assert.Equal(TimeSpan.FromMinutes(2), backoff.DelayAfterFailures(10));
            for (var i = 0; i < 8; i++)
            {
                backoff.RecordFailure("serial:cap");
                time.Advance(backoff.DelayAfterFailures(i + 1));
            }

            Assert.True(backoff.GetConsecutiveFailures("serial:cap") >= 8);
            Assert.Equal(TimeSpan.FromMinutes(2), backoff.DelayAfterFailures(backoff.GetConsecutiveFailures("serial:cap")));
        }
        /// <summary>
        /// Verifies success resets backoff.
        /// </summary>
        [Fact]
        public void Success_ResetsBackoff()
        {
            var time = new FakeTimeProvider();
            var backoff = new SmartTransportFailureBackoff(
                TimeSpan.FromSeconds(30),
                TimeSpan.FromMinutes(15),
                time);
            backoff.RecordFailure("serial:a");
            backoff.RecordFailure("serial:a");
            Assert.Equal(2, backoff.GetConsecutiveFailures("serial:a"));
            backoff.RecordSuccess("serial:a");
            Assert.Equal(0, backoff.GetConsecutiveFailures("serial:a"));
            Assert.False(backoff.ShouldSkip("serial:a", out _));
        }
        /// <summary>
        /// Verifies one device backoff does not affect another.
        /// </summary>
        [Fact]
        public void OneDeviceBackoff_DoesNotAffectAnother()
        {
            var time = new FakeTimeProvider();
            var backoff = new SmartTransportFailureBackoff(
                TimeSpan.FromSeconds(30),
                TimeSpan.FromMinutes(15),
                time);
            backoff.RecordFailure("serial:a");
            Assert.True(backoff.ShouldSkip("serial:a", out _));
            Assert.False(backoff.ShouldSkip("serial:b", out _));
        }
        /// <summary>
        /// Verifies replacement identity starts fresh.
        /// </summary>
        [Fact]
        public void ReplacementIdentity_StartsFresh()
        {
            var time = new FakeTimeProvider();
            var backoff = new SmartTransportFailureBackoff(
                TimeSpan.FromSeconds(30),
                TimeSpan.FromMinutes(15),
                time);
            backoff.RecordFailure("serial:old");
            backoff.RetainOnly(["serial:new"]);
            Assert.Equal(0, backoff.GetConsecutiveFailures("serial:old"));
            Assert.False(backoff.ShouldSkip("serial:new", out _));
        }
    }
}
