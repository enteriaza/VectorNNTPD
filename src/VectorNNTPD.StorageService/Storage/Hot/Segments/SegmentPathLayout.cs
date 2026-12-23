namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Filesystem layout helpers for published hot and cold <c>.hsg</c> segment files.</summary>
    internal static class SegmentPathLayout
    {
        /// <summary>Number of cold shard directories beneath each JBOD path (<c>00</c>…<c>ff</c>).</summary>
        public const int ColdShardCount = 256;

        /// <summary>
        /// Ensures the hot store root exists. Hot segments are written directly under this directory
        /// (<c>{hotRoot}/seg-*.hsg</c>) with no intermediate subdirectories.
        /// </summary>
        public static void EnsureHotDirectory(string storeRoot)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(storeRoot);
            Directory.CreateDirectory(Path.GetFullPath(storeRoot.Trim()));
        }

        /// <summary>Canonical published hot path: <c>{storeRoot}/seg-NNNNNNNN.hsg</c>.</summary>
        public static string GetHotSegmentPath(string storeRoot, uint segmentId)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(storeRoot);
            return StorageRelativePath.CombineUnder(
                Path.GetFullPath(storeRoot.Trim()),
                "seg-" + segmentId.ToString("00000000") + ".hsg");
        }

        /// <summary>
        /// Same-directory hot dump temp beside the final file (<c>.hsg.tmp</c>).
        /// </summary>
        public static string GetHotSegmentTempPath(string storeRoot, uint segmentId) =>
            GetHotSegmentPath(storeRoot, segmentId) + ".tmp";

        /// <summary>
        /// Enumerates published hot <c>seg-*.hsg</c> files directly under <paramref name="storeRoot"/>
        /// (top-level only; excludes <c>.hsg.tmp</c>).
        /// </summary>
        public static IEnumerable<string> EnumerateHotSegmentFiles(string storeRoot)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(storeRoot);
            var root = Path.GetFullPath(storeRoot.Trim());
            if (!Directory.Exists(root))
            {
                yield break;
            }

            foreach (var file in Directory.EnumerateFiles(root, "seg-*.hsg", SearchOption.TopDirectoryOnly))
            {
                if (IsTempSegmentFileName(Path.GetFileName(file))
                    || IsMigrationTempFileName(Path.GetFileName(file)))
                {
                    continue;
                }

                yield return file;
            }
        }

        /// <summary>Enumerates incomplete hot dump temps directly under <paramref name="storeRoot"/>.</summary>
        public static IEnumerable<string> EnumerateHotSegmentTempFiles(string storeRoot)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(storeRoot);
            var root = Path.GetFullPath(storeRoot.Trim());
            if (!Directory.Exists(root))
            {
                yield break;
            }

            foreach (var file in Directory.EnumerateFiles(root, "seg-*.hsg.tmp", SearchOption.TopDirectoryOnly))
            {
                yield return file;
            }
        }

        /// <summary>
        /// Maps a stable segment id to a cold shard index in <c>[0, 255]</c>.
        /// Uses the low 8 bits of the segment id (deterministic; not <see cref="object.GetHashCode"/>).
        /// </summary>
        public static byte GetColdShard(uint segmentId) => (byte)(segmentId & 0xFF);

        /// <summary>Formats a shard index as two lowercase hex digits (<c>00</c>…<c>ff</c>).</summary>
        public static string FormatColdShardName(byte shard) => shard.ToString("x2");

        /// <summary>True when <paramref name="directoryName"/> is a valid cold shard name.</summary>
        public static bool IsColdShardDirectoryName(string directoryName)
        {
            if (directoryName.Length != 2)
            {
                return false;
            }

            for (var i = 0; i < 2; i++)
            {
                var c = directoryName[i];
                var ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
                if (!ok)
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>
        /// Returns <c>{jbodPath}/{shard}</c> for the shard selected by <paramref name="segmentId"/>.
        /// </summary>
        public static string GetColdShardDirectory(string jbodPath, uint segmentId)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            var root = Path.GetFullPath(jbodPath.Trim());
            return StorageRelativePath.CombineUnder(root, FormatColdShardName(GetColdShard(segmentId)));
        }

        /// <summary>
        /// Canonical published cold path: <c>{jbodPath}/{shard}/seg-NNNNNNNN.hsg</c>.
        /// </summary>
        public static string GetColdSegmentPath(string jbodPath, uint segmentId)
        {
            return StorageRelativePath.CombineUnder(
                GetColdShardDirectory(jbodPath, segmentId),
                "seg-" + segmentId.ToString("00000000") + ".hsg");
        }

        /// <summary>
        /// Same-directory migration temp beside the final cold file (<c>.hsg.mig.tmp</c>).
        /// </summary>
        public static string GetColdSegmentMigrationTempPath(string jbodPath, uint segmentId) =>
            GetColdSegmentPath(jbodPath, segmentId) + ".mig.tmp";

        /// <summary>
        /// Ensures all 256 cold shard directories exist under <paramref name="jbodPath"/>.
        /// </summary>
        public static void EnsureColdShardDirectories(string jbodPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            var root = Path.GetFullPath(jbodPath.Trim());
            Directory.CreateDirectory(root);
            for (var i = 0; i < ColdShardCount; i++)
            {
                Directory.CreateDirectory(StorageRelativePath.CombineUnder(root, FormatColdShardName((byte)i)));
            }
        }

        /// <summary>
        /// Enumerates published cold <c>seg-*.hsg</c> files under <c>{jbodPath}/{00…ff}/</c> only.
        /// </summary>
        public static IEnumerable<string> EnumerateColdSegmentFiles(string jbodPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            var root = Path.GetFullPath(jbodPath.Trim());
            if (!Directory.Exists(root))
            {
                yield break;
            }

            for (var i = 0; i < ColdShardCount; i++)
            {
                var shardDir = StorageRelativePath.CombineUnder(root, FormatColdShardName((byte)i));
                if (!Directory.Exists(shardDir))
                {
                    continue;
                }

                foreach (var file in Directory.EnumerateFiles(shardDir, "seg-*.hsg", SearchOption.TopDirectoryOnly))
                {
                    if (IsMigrationTempFileName(Path.GetFileName(file)))
                    {
                        continue;
                    }

                    yield return file;
                }
            }
        }

        /// <summary>
        /// Enumerates incomplete cold migration temps under <c>{jbodPath}/{00…ff}/</c> only.
        /// </summary>
        public static IEnumerable<string> EnumerateColdMigrationTempFiles(string jbodPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            var root = Path.GetFullPath(jbodPath.Trim());
            if (!Directory.Exists(root))
            {
                yield break;
            }

            for (var i = 0; i < ColdShardCount; i++)
            {
                var shardDir = StorageRelativePath.CombineUnder(root, FormatColdShardName((byte)i));
                if (!Directory.Exists(shardDir))
                {
                    continue;
                }

                foreach (var file in Directory.EnumerateFiles(shardDir, "seg-*.mig.tmp", SearchOption.TopDirectoryOnly))
                {
                    yield return file;
                }
            }
        }

        /// <summary>Returns true when <paramref name="fileName"/> is a recognisable incomplete hot dump.</summary>
        public static bool IsTempSegmentFileName(string fileName) =>
            fileName.EndsWith(".hsg.tmp", StringComparison.OrdinalIgnoreCase);

        /// <summary>Returns true when <paramref name="fileName"/> is an incomplete cold migration temp.</summary>
        public static bool IsMigrationTempFileName(string fileName) =>
            fileName.EndsWith(".mig.tmp", StringComparison.OrdinalIgnoreCase);

        /// <summary>
        /// Formats a stable locator string for publish/open results (not a filesystem path to a single article).
        /// </summary>
        public static string FormatLocator(uint segmentId, long recordOffset, int payloadLength) =>
            "seg:" + segmentId.ToString() + "@" + recordOffset.ToString() + "+" + payloadLength.ToString();
    }
}
