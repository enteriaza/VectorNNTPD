namespace VectorNNTPD.StorageService.Tests.Fixtures
{
    /// <summary>
    /// Process-wide gate so only one real TLS <see cref="Listener.StorageNntpListenerService"/>
    /// harness runs at a time. Parallel xunit workers otherwise race ephemeral ports and SSL
    /// thread-pool scheduling, which can close peer connections before shutdown <c>400</c> notify.
    /// </summary>
    internal static class StorageTlsListenerGate
    {
        /// <summary>Exclusive permit for an active TLS listener test harness.</summary>
        public static SemaphoreSlim Mutex { get; } = new(1, 1);
    }
}
