namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Durable sealed-tail drain state recorded with the partition catalogue row.</summary>
    public enum OverviewDbDrainState
    {
        /// <summary>Partition is not sealed, or drain has not started.</summary>
        None = 0,

        /// <summary>Partition is sealed. Eligible pre-seal sequences may still drain.</summary>
        Draining = 1,

        /// <summary>Drain is durably complete. Further ingest is rejected. Reads continue.</summary>
        Complete = 2,
    }

    /// <summary>Maps catalogue drain-state text to <see cref="OverviewDbDrainState"/>.</summary>
    public static class OverviewDbDrainStateNames
    {
        /// <summary>Canonical catalogue text for <paramref name="state"/>.</summary>
        /// <param name="state">Drain state.</param>
        /// <returns>Catalogue spelling.</returns>
        public static string ToCatalogueName(OverviewDbDrainState state) =>
            state switch
            {
                OverviewDbDrainState.None => "None",
                OverviewDbDrainState.Draining => "Draining",
                OverviewDbDrainState.Complete => "Complete",
                _ => throw new OverviewDbPlacementException("Drain state is not recognised."),
            };

        /// <summary>Parses catalogue drain-state text.</summary>
        /// <param name="value">Catalogue spelling.</param>
        /// <returns>The parsed drain state.</returns>
        /// <exception cref="OverviewDbPlacementException">The text is missing or unknown.</exception>
        public static OverviewDbDrainState Parse(string? value) =>
            value switch
            {
                "None" => OverviewDbDrainState.None,
                "Draining" => OverviewDbDrainState.Draining,
                "Complete" => OverviewDbDrainState.Complete,
                _ => throw new OverviewDbPlacementException("Catalogue drain state is missing or unknown."),
            };
    }
}
