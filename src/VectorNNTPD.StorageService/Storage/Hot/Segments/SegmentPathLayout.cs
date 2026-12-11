namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Filesystem layout helpers for published hot <c>.hsg</c> segment files.</summary>
    internal static class SegmentPathLayout
    {
        /// <summary>Relative directory under the store root that holds partition folders.</summary>
        public const string SegmentsDirectoryName = "segments";

        /// <summary>Returns <c>{root}/segments</c>.</summary>
        public static string GetSegmentsRoot(string storeRoot) =>
            Path.Combine(storeRoot, SegmentsDirectoryName);

        /// <summary>Returns <c>{root}/segments/part{partition:00}</c>.</summary>
        public static string GetPartitionDirectory(string storeRoot, uint partition) =>
            Path.Combine(GetSegmentsRoot(storeRoot), "part" + partition.ToString("00"));

        /// <summary>Returns the absolute path of a segment file.</summary>
        public static string GetSegmentPath(string storeRoot, uint partition, uint segmentId) =>
            Path.Combine(
                GetPartitionDirectory(storeRoot, partition),
                "seg-" + segmentId.ToString("00000000") + ".hsg");

        /// <summary>Temporary dump path for an in-flight segment publication (<c>.hsg.tmp</c>).</summary>
        public static string GetSegmentTempPath(string storeRoot, uint partition, uint segmentId) =>
            GetSegmentPath(storeRoot, partition, segmentId) + ".tmp";

        /// <summary>Returns true when <paramref name="fileName"/> is a recognisable incomplete dump.</summary>
        public static bool IsTempSegmentFileName(string fileName) =>
            fileName.EndsWith(".hsg.tmp", StringComparison.OrdinalIgnoreCase);

        /// <summary>
        /// Formats a stable locator string for publish/open results (not a filesystem path to a single article).
        /// </summary>
        public static string FormatLocator(uint segmentId, long recordOffset, int payloadLength) =>
            "seg:" + segmentId.ToString() + "@" + recordOffset.ToString() + "+" + payloadLength.ToString();
    }
}
