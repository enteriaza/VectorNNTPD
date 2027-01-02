namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Accepted partition lifecycle states.</summary>
    public enum OverviewDbPartitionState
    {
        /// <summary>Partition row exists but is not yet writable.</summary>
        Creating = 0,

        /// <summary>Writable tail. Only this state accepts new memberships.</summary>
        Open = 1,

        /// <summary>Sealed interval. Serves reads and drains already assigned producer sequences.</summary>
        Sealed = 2,

        /// <summary>Copy in progress. Source still serves reads.</summary>
        Copying = 3,

        /// <summary>Ownership switch in progress.</summary>
        Switching = 4,

        /// <summary>Retired after a successful move or split.</summary>
        Retired = 5,
    }

    /// <summary>Maps catalogue state text to <see cref="OverviewDbPartitionState"/>.</summary>
    public static class OverviewDbPartitionStateNames
    {
        /// <summary>Canonical catalogue text for <paramref name="state"/>.</summary>
        /// <param name="state">Partition state.</param>
        /// <returns>Catalogue spelling.</returns>
        public static string ToCatalogueName(OverviewDbPartitionState state) =>
            state switch
            {
                OverviewDbPartitionState.Creating => "Creating",
                OverviewDbPartitionState.Open => "Open",
                OverviewDbPartitionState.Sealed => "Sealed",
                OverviewDbPartitionState.Copying => "Copying",
                OverviewDbPartitionState.Switching => "Switching",
                OverviewDbPartitionState.Retired => "Retired",
                _ => throw new OverviewDbPlacementException("Partition state is not recognised."),
            };

        /// <summary>Parses catalogue state text.</summary>
        /// <param name="value">Catalogue spelling.</param>
        /// <returns>The parsed state.</returns>
        /// <exception cref="OverviewDbPlacementException">The text is missing or unknown.</exception>
        public static OverviewDbPartitionState Parse(string? value) =>
            value switch
            {
                "Creating" => OverviewDbPartitionState.Creating,
                "Open" => OverviewDbPartitionState.Open,
                "Sealed" => OverviewDbPartitionState.Sealed,
                "Copying" => OverviewDbPartitionState.Copying,
                "Switching" => OverviewDbPartitionState.Switching,
                "Retired" => OverviewDbPartitionState.Retired,
                _ => throw new OverviewDbPlacementException("Catalogue partition state is missing or unknown."),
            };
    }
}
