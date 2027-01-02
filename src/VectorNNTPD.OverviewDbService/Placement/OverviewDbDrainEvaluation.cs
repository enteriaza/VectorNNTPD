namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Observed sealed-tail drain evaluation. Blocked states are not durable catalogue values.</summary>
    public enum OverviewDbDrainEvaluation
    {
        /// <summary>Partition is not catalogue-backed.</summary>
        NotApplicable = 0,

        /// <summary>Partition is still Open.</summary>
        Open = 1,

        /// <summary>Eligible pre-seal sequences remain uncommitted.</summary>
        BlockedSequence = 2,

        /// <summary>Eligible work remains and the remaining grant cannot number it.</summary>
        BlockedGrant = 3,

        /// <summary>Prepare sidecar or missing membership assignment remains unresolved.</summary>
        BlockedAmbiguous = 4,

        /// <summary>Drain is durably complete.</summary>
        Complete = 5,
    }
}
