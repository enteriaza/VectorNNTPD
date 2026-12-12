namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Durable migration location record persisted beside the hot root.</summary>
    public sealed class HotSegmentMigrationRecord
    {
        /// <summary>Authoritative segment sequence id.</summary>
        public uint SegmentId { get; set; }

        /// <summary>Current tier.</summary>
        public HotSegmentTier Tier { get; set; }

        /// <summary>Hot <c>.hsg</c> path when present.</summary>
        public string? HotPath { get; set; }

        /// <summary>Cold <c>.hsg</c> path when present.</summary>
        public string? ColdPath { get; set; }

        /// <summary>Configured JBOD volume id assigned for the cold copy.</summary>
        public string? JbodVolumeId { get; set; }

        /// <summary>Segment file length in bytes.</summary>
        public long Length { get; set; }
    }
}
