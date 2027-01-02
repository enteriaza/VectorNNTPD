namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Outcome of one frozen membership publication attempt.
    /// </summary>
    /// <remarks>
    /// Transport acceptance is not durable success. Only <see cref="Durable"/> and
    /// <see cref="AlreadyPresent"/> allow the publisher journal to record completion.
    /// </remarks>
    internal enum OverviewMembershipPublishStatus : byte
    {
        /// <summary>The membership was durably committed in this attempt.</summary>
        Durable = 1,

        /// <summary>The membership was already present and kept its original assignment.</summary>
        AlreadyPresent = 2,

        /// <summary>The MySQL placement catalogue could not be read.</summary>
        CatalogueUnavailable = 3,

        /// <summary>The owning partition or server could not be reached.</summary>
        PartitionUnavailable = 4,

        /// <summary>The live owner does not match the frozen server assignment.</summary>
        OwnershipMismatch = 5,

        /// <summary>The frozen generation no longer matches the live owner.</summary>
        GenerationMismatch = 6,

        /// <summary>The partition is sealed or otherwise unavailable for new memberships.</summary>
        PartitionSealed = 7,

        /// <summary>The current grant cannot allocate another article number.</summary>
        GrantExhausted = 8,

        /// <summary>The remote outcome is unknown. The publisher must reconcile by identity.</summary>
        Indeterminate = 9,

        /// <summary>The request or assignment is invalid and must fail closed.</summary>
        InvalidAssignment = 10,

        /// <summary>Identity matches a durable membership whose original producer assignment conflicts.</summary>
        AssignmentConflict = 11,

        /// <summary>The sealed partition has durably completed drain and rejects further ingest.</summary>
        DrainComplete = 12,
    }
}
