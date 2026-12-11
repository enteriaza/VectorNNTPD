namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Hot segment durability options nested under <see cref="StorageHotSpoolOptions"/>.
    /// </summary>
    public sealed class HotArticleStoreOptions
    {
        /// <summary>
        /// When true, the dump worker force-flushes the temporary segment file to the disk device
        /// before atomic publish (<c>Flush(true)</c>). Default is <see langword="false"/>:
        /// publish uses atomic rename without a forced device flush
        /// (<see cref="Storage.Hot.Segments.MemoryDumpPersistenceMode.NoForcedFlush"/>).
        /// </summary>
        public bool FlushToDiskOnPublish { get; set; }
    }
}
