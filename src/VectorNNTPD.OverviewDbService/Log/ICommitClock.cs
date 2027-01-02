namespace VectorNNTPD.OverviewDbService.Log
{
    /// <summary>
    /// Time source for group-commit interval waits.
    /// </summary>
    public interface ICommitClock
    {
        /// <summary>Waits for <paramref name="delay"/> or until <paramref name="cancellationToken"/> is cancelled.</summary>
        /// <param name="delay">Interval to wait.</param>
        /// <param name="cancellationToken">Cancels the wait. The writer uses this only for shutdown of the interval wait.</param>
        /// <returns>A task that completes when the interval elapses or the wait is cancelled.</returns>
        Task DelayAsync(TimeSpan delay, CancellationToken cancellationToken);
    }

    /// <summary>Wall-clock commit interval.</summary>
    public sealed class SystemCommitClock : ICommitClock
    {
        /// <summary>Shared system clock.</summary>
        public static SystemCommitClock Instance { get; } = new();

        /// <inheritdoc />
        public Task DelayAsync(TimeSpan delay, CancellationToken cancellationToken) =>
            delay <= TimeSpan.Zero ? Task.CompletedTask : Task.Delay(delay, cancellationToken);
    }
}
