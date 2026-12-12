namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>Storage tier for a published segment.</summary>
    public enum IndexedStorageTier
    {
        /// <summary>Hot NVMe datastore.</summary>
        Hot = 1,

        /// <summary>Cold JBOD datastore.</summary>
        Cold = 2,
    }
}
