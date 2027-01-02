namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Group-less Message-ID resolution outcome.
    /// </summary>
    /// <remarks>
    /// <see cref="NotFound"/> is valid only after every required locator shard was queried successfully
    /// and no exact Message-ID membership exists. Unavailable or indeterminate outcomes are never absence.
    /// A failed membership verification never produces a complete <see cref="Found"/> result.
    /// </remarks>
    public enum OverviewMessageIdLookupStatus
    {
        /// <summary>Every discovered locator membership was verified against the live partition owner.</summary>
        Found = 1,

        /// <summary>The live authoritative Open shard has no membership for the exact Message-ID.</summary>
        NotFound = 2,

        /// <summary>The locator shard or its advertised endpoint could not be queried.</summary>
        LocatorUnavailable = 3,

        /// <summary>The MySQL placement catalogue could not be read.</summary>
        CatalogueUnavailable = 4,

        /// <summary>The live locator or partition owner does not match the queried process.</summary>
        OwnershipMismatch = 5,

        /// <summary>The live locator or partition generation does not match the opened or queried generation.</summary>
        GenerationMismatch = 6,

        /// <summary>The lookup outcome is unknown. Absence is not confirmed.</summary>
        Indeterminate = 7,

        /// <summary>The Message-ID octets fail the established identity rules.</summary>
        InvalidMessageId = 8,

        /// <summary>A locator reference named a partition that is not currently readable.</summary>
        PartitionUnavailable = 9,

        /// <summary>Two references for the same membership identity disagree, or a partition record disagrees with the locator.</summary>
        Conflict = 10,

        /// <summary>The live bucket map does not match the queried shard.</summary>
        BucketMismatch = 11,
    }
}
