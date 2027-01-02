namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>Skip gate for live numbering RabbitMQ and MySQL tests. Shares <see cref="NumberingLiveEnvironment"/> probing.</summary>
    internal static class NumberingLiveRabbitMq
    {
        /// <summary>Skip reason when live MySQL or RabbitMQ endpoints cannot be resolved.</summary>
        internal const string SkipReason = NumberingLiveEnvironment.SkipReason;

        /// <summary>Returns true when live numbering endpoints were resolved.</summary>
        /// <returns><see langword="true"/> when <see cref="NumberingLiveEnvironment.TryGetEndpoints"/> succeeds.</returns>
        internal static bool IsEnabled() => NumberingLiveEnvironment.IsEnabled();
    }
}
