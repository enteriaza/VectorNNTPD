namespace VectorNNTPD.Common.Core
{
    /// <summary>
    /// Releases a disposable whose lifetime is conditional or owned by a longer-lived object.
    /// </summary>
    public static class DisposalHelpers
    {
        /// <summary>
        /// Disposes <paramref name="disposable"/> when it is not <see langword="null"/>.
        /// </summary>
        /// <param name="disposable">Resource to release. <see langword="null"/> is ignored.</param>
        /// <remarks>
        /// Use this from a <c>finally</c> block when a <c>using</c> declaration would dispose a resource
        /// whose ownership has transferred, or when the resource is owned by the enclosing object.
        /// </remarks>
        public static void Release(IDisposable? disposable) => disposable?.Dispose();

        /// <summary>
        /// Disposes <paramref name="disposable"/> asynchronously when it is not <see langword="null"/>.
        /// </summary>
        /// <param name="disposable">Resource to release. <see langword="null"/> is ignored.</param>
        /// <returns>A task that completes when disposal finishes.</returns>
        public static ValueTask ReleaseAsync(IAsyncDisposable? disposable) =>
            disposable is null ? ValueTask.CompletedTask : disposable.DisposeAsync();

        /// <summary>
        /// Returns <paramref name="disposable"/> to the caller, transferring ownership of its disposal.
        /// </summary>
        /// <typeparam name="T">Disposable type.</typeparam>
        /// <param name="disposable">Resource whose ownership is transferred.</param>
        /// <returns><paramref name="disposable"/>.</returns>
        public static T Transfer<T>(T disposable)
            where T : IDisposable
        {
            var owner = new OwnershipTransfer<T> { Resource = disposable };
            return owner.Resource;
        }

        /// <summary>Holds a disposable only long enough to record that ownership leaves the creating scope.</summary>
        /// <typeparam name="T">Disposable type.</typeparam>
        private sealed class OwnershipTransfer<T>
            where T : IDisposable
        {
            /// <summary>Resource transferred to the caller.</summary>
            public T Resource = default!;
        }
    }
}
