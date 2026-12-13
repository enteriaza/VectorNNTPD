using VectorNNTPD.StorageService.Diagnostics.Prometheus;

namespace VectorNNTPD.StorageService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// xUnit collection that serializes tests which install or observe the process-wide ambient
    /// <see cref="StoragePrometheusMetrics.Current"/> relative to each other.
    /// </summary>
    /// <remarks>
    /// <see cref="CollectionDefinitionAttribute.DisableParallelization"/> only serializes tests
    /// <em>within</em> this collection; other collections still run concurrently. Exporter tests therefore
    /// pass <c>installAmbientMetrics: false</c> so they do not Install process-wide ambient metrics
    /// while listener/SQLite tests are running.
    /// </remarks>
    [CollectionDefinition(Name, DisableParallelization = true)]
    public sealed class StoragePrometheusAmbientCollection
    {
        /// <summary>Collection name used by <see cref="CollectionAttribute"/>.</summary>
        public const string Name = "StoragePrometheusAmbient";
    }
}
