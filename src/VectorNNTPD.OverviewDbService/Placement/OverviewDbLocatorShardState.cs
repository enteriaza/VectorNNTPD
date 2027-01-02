namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Accepted locator-shard lifecycle states.</summary>
    public enum OverviewDbLocatorShardState
    {
        /// <summary>Recorded owner serves lookup and writes.</summary>
        Open = 1,

        /// <summary>Movement copy in progress. Source remains the recorded owner and stays writable.</summary>
        Copying = 2,

        /// <summary>Source has stopped admitting writes. Lookup may still be served by the source.</summary>
        Quiescing = 3,

        /// <summary>Shard is unavailable. Lookup and writes fail closed.</summary>
        Unavailable = 4,

        /// <summary>Rebuild in progress. Lookup and writes fail closed.</summary>
        Rebuilding = 5,
    }

    /// <summary>Maps catalogue state text to <see cref="OverviewDbLocatorShardState"/>.</summary>
    public static class OverviewDbLocatorShardStateNames
    {
        /// <summary>Canonical catalogue text for <paramref name="state"/>.</summary>
        /// <param name="state">Shard state.</param>
        /// <returns>Catalogue spelling.</returns>
        public static string ToCatalogueName(OverviewDbLocatorShardState state) =>
            state switch
            {
                OverviewDbLocatorShardState.Open => "Open",
                OverviewDbLocatorShardState.Copying => "Copying",
                OverviewDbLocatorShardState.Quiescing => "Quiescing",
                OverviewDbLocatorShardState.Unavailable => "Unavailable",
                OverviewDbLocatorShardState.Rebuilding => "Rebuilding",
                _ => throw new OverviewDbPlacementException("Locator shard state is not recognised."),
            };

        /// <summary>Parses catalogue state text.</summary>
        /// <param name="value">Catalogue spelling.</param>
        /// <returns>The parsed state.</returns>
        /// <exception cref="OverviewDbPlacementException">The text is missing or unknown.</exception>
        public static OverviewDbLocatorShardState Parse(string? value) =>
            value switch
            {
                "Open" => OverviewDbLocatorShardState.Open,
                "Copying" => OverviewDbLocatorShardState.Copying,
                "Quiescing" => OverviewDbLocatorShardState.Quiescing,
                "Unavailable" => OverviewDbLocatorShardState.Unavailable,
                "Rebuilding" => OverviewDbLocatorShardState.Rebuilding,
                _ => throw new OverviewDbPlacementException("Catalogue locator shard state is missing or unknown."),
            };

        /// <summary>Returns whether the recorded owner may write in <paramref name="state"/>.</summary>
        /// <param name="state">Live shard state.</param>
        /// <returns><see langword="true"/> for <see cref="OverviewDbLocatorShardState.Open"/> or <see cref="OverviewDbLocatorShardState.Copying"/>.</returns>
        public static bool IsWritable(OverviewDbLocatorShardState state) =>
            state is OverviewDbLocatorShardState.Open or OverviewDbLocatorShardState.Copying;

        /// <summary>Returns whether the recorded owner may serve local lookup in <paramref name="state"/>.</summary>
        /// <param name="state">Live shard state.</param>
        /// <returns><see langword="true"/> for Open, Copying, or Quiescing.</returns>
        public static bool IsLookupServing(OverviewDbLocatorShardState state) =>
            state is OverviewDbLocatorShardState.Open
                or OverviewDbLocatorShardState.Copying
                or OverviewDbLocatorShardState.Quiescing;
    }
}
