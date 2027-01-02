namespace VectorNNTPD.TransitService.Tests.Fixtures;

/// <summary>
/// Serializes live OverviewDB production-host tests that share MySQL locator-shard ownership.
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class OverviewDbLiveHostCollection
{
    /// <summary>Collection name.</summary>
    public const string Name = "OverviewDbLiveHost";
}
