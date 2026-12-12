using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Tests.Storage
{
    /// <summary>
    /// Regresses peer advertisement and lifecycle tracking in StorageFleetRegistry.
    /// </summary>
    public sealed class StorageFleetRegistryTests
    {
        /// <summary>
        /// Verifies apply advertisement updates peer and ignores self.
        /// </summary>
        [Fact]
        public void ApplyAdvertisement_UpdatesPeer_AndIgnoresSelf()
        {
            var registry = new StorageFleetRegistry();
            var now = DateTimeOffset.Parse("2026-03-20T12:00:00Z");
            var peer = new StorageServerAdvertisement(1, 2, "cache02.usenet.ninja", 100, 40, 60, now, 1191);
            Assert.True(registry.ApplyAdvertisement(peer, now, "cache01.usenet.ninja"));
            Assert.True(registry.TryGet("cache02.usenet.ninja", out var entry));
            Assert.Equal(100, entry.TotalBytes);
            Assert.Equal(60, entry.AvailableBytes);

            var self = new StorageServerAdvertisement(1, 1, "cache01.usenet.ninja", 999, 1, 998, now, 1191);
            Assert.False(registry.ApplyAdvertisement(self, now, "cache01.usenet.ninja"));
            Assert.False(registry.TryGet("cache01.usenet.ninja", out _));
        }
        /// <summary>
        /// Verifies duplicate heartbeat does not report material change.
        /// </summary>
        [Fact]
        public void DuplicateHeartbeat_DoesNotReportMaterialChange()
        {
            var registry = new StorageFleetRegistry();
            var t0 = DateTimeOffset.Parse("2026-03-20T12:00:00Z");
            var first = new StorageServerAdvertisement(1, 2, "cache02.usenet.ninja", 100, 40, 60, t0, 1191);
            Assert.True(registry.ApplyAdvertisement(first, t0, "cache01.usenet.ninja"));

            var refresh = new StorageServerAdvertisement(1, 2, "cache02.usenet.ninja", 100, 40, 60, t0.AddSeconds(1), 1191);
            Assert.False(registry.ApplyAdvertisement(refresh, t0.AddSeconds(1), "cache01.usenet.ninja"));
            Assert.True(registry.TryGet("cache02.usenet.ninja", out var entry));
            Assert.Equal(t0.AddSeconds(1), entry.LastSeen);
        }
        /// <summary>
        /// Verifies stale timestamp is ignored.
        /// </summary>
        [Fact]
        public void StaleTimestamp_IsIgnored()
        {
            var registry = new StorageFleetRegistry();
            var newer = DateTimeOffset.Parse("2026-03-20T12:00:02Z");
            var older = DateTimeOffset.Parse("2026-03-20T12:00:01Z");
            Assert.True(registry.ApplyAdvertisement(
                new StorageServerAdvertisement(1, 2, "cache02.usenet.ninja", 100, 40, 60, newer, 1191),
                newer,
                "cache01.usenet.ninja"));
            Assert.False(registry.ApplyAdvertisement(
                new StorageServerAdvertisement(1, 2, "cache02.usenet.ninja", 1, 0, 1, older, 1191),
                older,
                "cache01.usenet.ninja"));
            Assert.True(registry.TryGet("cache02.usenet.ninja", out var entry));
            Assert.Equal(100, entry.TotalBytes);
        }
        /// <summary>
        /// Verifies get active honors three second liveness window.
        /// </summary>
        [Fact]
        public void GetActive_HonorsThreeSecondLivenessWindow()
        {
            var registry = new StorageFleetRegistry();
            var seen = DateTimeOffset.Parse("2026-03-20T12:00:00Z");
            Assert.True(registry.ApplyAdvertisement(
                new StorageServerAdvertisement(1, 2, "cache02.usenet.ninja", 100, 40, 60, seen, 1191),
                seen,
                "cache01.usenet.ninja"));

            Assert.Single(registry.GetActive(seen.AddSeconds(3)));
            Assert.Empty(registry.GetActive(seen.AddSeconds(3).AddTicks(1)));
        }
        /// <summary>
        /// Verifies draining removes from active until newer advertisement.
        /// </summary>
        [Fact]
        public void Draining_RemovesFromActive_UntilNewerAdvertisement()
        {
            var registry = new StorageFleetRegistry();
            var t0 = DateTimeOffset.Parse("2026-03-20T12:00:00Z");
            Assert.True(registry.ApplyAdvertisement(
                new StorageServerAdvertisement(1, 2, "cache02.usenet.ninja", 100, 40, 60, t0, 1191),
                t0,
                "cache01.usenet.ninja"));
            Assert.True(registry.ApplyLifecycle(
                new StorageServerLifecycleAnnouncement(1, 2, "cache02.usenet.ninja", StorageServerLifecycleState.Draining, t0.AddSeconds(1), 1191),
                t0.AddSeconds(1),
                "cache01.usenet.ninja"));
            Assert.Empty(registry.GetActive(t0.AddSeconds(1)));

            Assert.True(registry.ApplyAdvertisement(
                new StorageServerAdvertisement(1, 2, "cache02.usenet.ninja", 90, 30, 60, t0.AddSeconds(2), 1191),
                t0.AddSeconds(2),
                "cache01.usenet.ninja"));
            Assert.Single(registry.GetActive(t0.AddSeconds(2)));
        }
    }
}
