namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>
    /// Cause category for SMART conditions. Distinct from <see cref="SmartHealthState"/> severity
    /// and from volume operational state.
    /// </summary>
    public enum SmartConditionCategory
    {
        /// <summary>No actionable SMART condition (healthy or inconclusive).</summary>
        None = 0,

        /// <summary>
        /// Environmental or operational condition (temperature, spare/wear thresholds).
        /// Recoverable; must not permanently fail a volume by default.
        /// </summary>
        Environmental = 1,

        /// <summary>
        /// Confirmed media/reliability failure indicator (ATA overall-health fail, serious pending
        /// sectors, NVMe reliability/read-only/backup bits, increasing media integrity errors).
        /// </summary>
        MediaReliability = 2,

        /// <summary>
        /// Collection/transport/controller failure. Never treated as device-health evidence.
        /// </summary>
        CollectionTransport = 3,
    }

    /// <summary>Confidence that a durable physical-disk identity is known.</summary>
    public enum SmartIdentityConfidence
    {
        /// <summary>WWN and/or unique serial present and not colliding with another discovered device.</summary>
        Strong = 0,

        /// <summary>Serial present but weak (short/ambiguous) or model-assisted only; history isolated carefully.</summary>
        Partial = 1,

        /// <summary>Duplicate durable keys across simultaneous devices, or conflicting identifiers.</summary>
        Ambiguous = 2,

        /// <summary>No WWN/serial; device path is a locator only — history must not claim permanence.</summary>
        Unavailable = 3,
    }
}
