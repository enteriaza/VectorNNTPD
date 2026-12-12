namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>Stable constants for the authoritative SQLite storage index.</summary>
    public static class StorageIndexConstants
    {
        /// <summary>Logical volume id for the hot NVMe root (not a JBOD <c>jbod-NNNN</c>).</summary>
        public const string HotVolumeId = "hot";

        /// <summary>Current schema version stored in <c>meta</c>.</summary>
        public const int SchemaVersion = 1;
    }
}
