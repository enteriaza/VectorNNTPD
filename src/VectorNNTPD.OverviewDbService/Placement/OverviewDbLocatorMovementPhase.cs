namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Durable locator-shard movement phases stored on the MySQL primary.</summary>
    public enum OverviewDbLocatorMovementPhase
    {
        /// <summary>Movement identity recorded. Destination staging is not yet prepared.</summary>
        Preparing = 1,

        /// <summary>Initial copy is in progress or complete. Source remains writable.</summary>
        Copying = 2,

        /// <summary>Source has stopped admitting writes and is draining in-flight operations.</summary>
        Quiescing = 3,

        /// <summary>Source writes are drained. Final catch-up has not completed.</summary>
        Drained = 4,

        /// <summary>Destination staging matches the quiesced source. Ownership has not switched.</summary>
        CaughtUp = 5,

        /// <summary>Catalogue ownership has switched. Destination is not yet activated.</summary>
        Switched = 6,

        /// <summary>Destination store is open. Movement completion has not been recorded.</summary>
        Activated = 7,

        /// <summary>Destination is the authoritative Open owner.</summary>
        Completed = 8,

        /// <summary>Movement failed and requires operator recovery.</summary>
        Failed = 9,

        /// <summary>Movement was cancelled before the ownership switch.</summary>
        Cancelled = 10,
    }

    /// <summary>Maps catalogue movement-phase text to <see cref="OverviewDbLocatorMovementPhase"/>.</summary>
    public static class OverviewDbLocatorMovementPhaseNames
    {
        /// <summary>Canonical catalogue text for <paramref name="phase"/>.</summary>
        /// <param name="phase">Movement phase.</param>
        /// <returns>Catalogue spelling.</returns>
        public static string ToCatalogueName(OverviewDbLocatorMovementPhase phase) =>
            phase switch
            {
                OverviewDbLocatorMovementPhase.Preparing => "Preparing",
                OverviewDbLocatorMovementPhase.Copying => "Copying",
                OverviewDbLocatorMovementPhase.Quiescing => "Quiescing",
                OverviewDbLocatorMovementPhase.Drained => "Drained",
                OverviewDbLocatorMovementPhase.CaughtUp => "CaughtUp",
                OverviewDbLocatorMovementPhase.Switched => "Switched",
                OverviewDbLocatorMovementPhase.Activated => "Activated",
                OverviewDbLocatorMovementPhase.Completed => "Completed",
                OverviewDbLocatorMovementPhase.Failed => "Failed",
                OverviewDbLocatorMovementPhase.Cancelled => "Cancelled",
                _ => throw new OverviewDbPlacementException("Locator movement phase is not recognised."),
            };

        /// <summary>Parses catalogue movement-phase text.</summary>
        /// <param name="value">Catalogue spelling.</param>
        /// <returns>The parsed phase.</returns>
        public static OverviewDbLocatorMovementPhase Parse(string? value) =>
            value switch
            {
                "Preparing" => OverviewDbLocatorMovementPhase.Preparing,
                "Copying" => OverviewDbLocatorMovementPhase.Copying,
                "Quiescing" => OverviewDbLocatorMovementPhase.Quiescing,
                "Drained" => OverviewDbLocatorMovementPhase.Drained,
                "CaughtUp" => OverviewDbLocatorMovementPhase.CaughtUp,
                "Switched" => OverviewDbLocatorMovementPhase.Switched,
                "Activated" => OverviewDbLocatorMovementPhase.Activated,
                "Completed" => OverviewDbLocatorMovementPhase.Completed,
                "Failed" => OverviewDbLocatorMovementPhase.Failed,
                "Cancelled" => OverviewDbLocatorMovementPhase.Cancelled,
                _ => throw new OverviewDbPlacementException("Catalogue locator movement phase is missing or unknown."),
            };

        /// <summary>Returns whether <paramref name="phase"/> is an unresolved movement.</summary>
        /// <param name="phase">Durable movement phase.</param>
        /// <returns><see langword="true"/> when a retry or recovery may still be required.</returns>
        public static bool IsUnresolved(OverviewDbLocatorMovementPhase phase) =>
            phase is not OverviewDbLocatorMovementPhase.Completed
                and not OverviewDbLocatorMovementPhase.Cancelled;
    }
}
