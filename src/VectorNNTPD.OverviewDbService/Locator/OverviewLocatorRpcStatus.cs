namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Classified <c>OVDL</c> UpsertConfirm outcome. Transport completion is never durable success.
    /// </summary>
    internal enum OverviewLocatorRpcStatus : byte
    {
        /// <summary>A new locator reference was appended and the shard fence was confirmed.</summary>
        Durable = 1,

        /// <summary>The identical locator reference was already durable and the shard fence was confirmed.</summary>
        AlreadyPresent = 2,

        /// <summary>The MySQL placement catalogue could not be read.</summary>
        CatalogueUnavailable = 3,

        /// <summary>The target shard is unavailable, not open locally, or otherwise unable to write.</summary>
        ShardUnavailable = 4,

        /// <summary>The live shard owner is not this process.</summary>
        OwnershipMismatch = 5,

        /// <summary>The live shard generation does not match the opened facade.</summary>
        GenerationMismatch = 6,

        /// <summary>The request is malformed, oversized, or otherwise invalid.</summary>
        InvalidRequest = 7,

        /// <summary>The membership identity already has a different PartitionId or article number.</summary>
        Conflict = 8,

        /// <summary>The outcome is unknown. The caller must retry the same frozen assignment.</summary>
        Indeterminate = 9,

        /// <summary>The recomputed bucket does not map to the requested shard.</summary>
        BucketMismatch = 10,

        /// <summary>The shard is not in a writable state.</summary>
        ShardNotWritable = 11,

        /// <summary>Lookup found one or more exact Message-ID membership references.</summary>
        Found = 12,

        /// <summary>The authoritative recovered shard has no membership for the exact Message-ID.</summary>
        NotFound = 13,

        /// <summary>The shard is not in a lookup-serving state.</summary>
        ShardNotReadable = 14,

        /// <summary>The partition export finished and no continuation remains.</summary>
        ExportComplete = 15,

        /// <summary>The partition export returned a bounded page and more memberships remain.</summary>
        ExportContinue = 16,

        /// <summary>The named partition cannot be recovered or exported.</summary>
        PartitionUnavailable = 17,

        /// <summary>The movement step completed on this process.</summary>
        MoveCompleted = 18,
    }
}
