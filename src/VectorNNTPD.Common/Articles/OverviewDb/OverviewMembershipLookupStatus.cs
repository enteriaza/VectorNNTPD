namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Authoritative lookup outcome for one frozen membership identity.
    /// </summary>
    /// <remarks>
    /// Only <see cref="ConfirmedAbsent"/> permits a new ingest attempt.
    /// A missing result, transport failure, or catalogue outage is never treated as absence.
    /// </remarks>
    internal enum OverviewMembershipLookupStatus : byte
    {
        /// <summary>The membership is durable and the original assignment is returned.</summary>
        Present = 1,

        /// <summary>The owning partition confirmed that the identity is absent.</summary>
        ConfirmedAbsent = 2,

        /// <summary>The MySQL placement catalogue could not be read.</summary>
        CatalogueUnavailable = 3,

        /// <summary>The owning partition or server could not be reached.</summary>
        PartitionUnavailable = 4,

        /// <summary>The live owner does not match the frozen server assignment.</summary>
        OwnershipMismatch = 5,

        /// <summary>The live generation does not match the frozen generation.</summary>
        GenerationMismatch = 6,

        /// <summary>The lookup outcome is unknown. Ingest must not proceed.</summary>
        Indeterminate = 7,

        /// <summary>Identity matches a durable membership whose original producer assignment conflicts.</summary>
        AssignmentConflict = 8,
    }
}
