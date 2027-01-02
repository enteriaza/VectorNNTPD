using VectorNNTPD.OverviewDbService.Catalogue;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Publishes the single application-owned <see cref="OverviewStore"/> after recovery completes.
    /// </summary>
    /// <remarks>
    /// The store is unavailable until <see cref="OverviewStoreApplicationService"/> finishes open and recovery.
    /// Shutdown clears the published instance before disposal so later callers cannot use a disposed store.
    /// </remarks>
    internal sealed class OverviewStoreHolder
    {
        private OverviewStore? _store;

        /// <summary>Gets a value indicating whether recovery published a live store.</summary>
        public bool IsAvailable => Volatile.Read(ref _store) is not null;

        /// <summary>
        /// Gets the recovered store.
        /// </summary>
        /// <exception cref="InvalidOperationException">Thrown when recovery has not published the store.</exception>
        public OverviewStore Store =>
            Volatile.Read(ref _store)
            ?? throw new InvalidOperationException("OverviewDB store is not available until recovery completes.");

        /// <summary>Publishes the recovered store. A second publish of a different instance is rejected.</summary>
        /// <param name="store">Opened and recovered store.</param>
        public void Publish(OverviewStore store)
        {
            ArgumentNullException.ThrowIfNull(store);
            var existing = Interlocked.CompareExchange(ref _store, store, null);
            if (existing is not null && !ReferenceEquals(existing, store))
            {
                throw new InvalidOperationException("OverviewDB already published a store instance.");
            }
        }

        /// <summary>Clears the published store without disposing it.</summary>
        public void Clear() => Interlocked.Exchange(ref _store, null);
    }
}
