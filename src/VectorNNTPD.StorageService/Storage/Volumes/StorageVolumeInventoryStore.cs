namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Crash-safe authoritative volume inventory persisted off the managed disks.
    /// </summary>
    /// <remarks>
    /// The inventory must not live solely on a JBOD volume it describes. SQLite under
    /// <c>StorageServer:DbDir</c> (<c>StorageMetadataDB.sqlite</c>) is the sole authoritative
    /// store; legacy JSON files are ignored.
    /// </remarks>
    public interface IStorageVolumeInventoryStore
    {
        /// <summary>Loads the inventory, creating an empty document when absent.</summary>
        StorageVolumeInventoryDocument Load();

        /// <summary>Atomically replaces the inventory document.</summary>
        void Save(StorageVolumeInventoryDocument document);

        /// <summary>Resolved StorageMetadataDB path.</summary>
        string InventoryFilePath { get; }
    }
}
