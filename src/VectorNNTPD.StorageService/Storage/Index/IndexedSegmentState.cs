namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>Lifecycle state for a durable segment row in the SQLite index.</summary>
    public enum IndexedSegmentState
    {
        /// <summary>Published and readable at the recorded location.</summary>
        Published = 1,

        /// <summary>Selected for deletion; new readers must not resolve to it.</summary>
        PendingDelete = 2,

        /// <summary>Index row exists but the segment file is missing or unreadable.</summary>
        Missing = 3,
    }
}
