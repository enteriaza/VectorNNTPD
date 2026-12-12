using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>
    /// Maintenance helper that imports published <c>.hsg</c> files into SQLite.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Not used on the normal StorageService critical startup path. Prefer
    /// <see cref="StorageIndexRebuilder"/> for operator-driven full rebuilds with progress.
    /// </para>
    /// <para>
    /// Ordering: load SQLite into RAM first, then ensure every on-disk published segment is
    /// represented; mark DB rows Missing when files are absent. Does not silently drop article
    /// rows for Missing segments (lookup already requires Published).
    /// </para>
    /// </remarks>
    internal static class StorageIndexReconciler
    {
        /// <summary>Result of one reconciliation pass.</summary>
        /// <param name="SegmentsImported">Segment files inserted into SQLite.</param>
        /// <param name="ArticlesImported">Article rows inserted from scans.</param>
        /// <param name="SegmentsMarkedMissing">DB rows marked Missing.</param>
        /// <param name="Notes">Human-readable notes.</param>
        public readonly record struct Report(
            int SegmentsImported,
            int ArticlesImported,
            int SegmentsMarkedMissing,
            IReadOnlyList<string> Notes);

        /// <summary>
        /// Reconciles <paramref name="index"/> with hot and cold published files, then loads
        /// Published articles into <paramref name="memoryIndex"/>. Maintenance only.
        /// </summary>
        public static Report ReconcileAndLoad(
            IStorageSqliteIndex index,
            SegmentArticleIndex memoryIndex,
            string hotRoot,
            IReadOnlyList<(string VolumeId, string JbodPath)> jbodDestinations,
            DateTimeOffset utcNow)
        {
            ArgumentNullException.ThrowIfNull(index);
            ArgumentNullException.ThrowIfNull(memoryIndex);
            ArgumentException.ThrowIfNullOrWhiteSpace(hotRoot);
            ArgumentNullException.ThrowIfNull(jbodDestinations);

            var notes = new List<string>();
            var importedSeg = 0;
            var importedArt = 0;
            var missing = 0;

            memoryIndex.Clear();
            foreach (var (key, entry) in index.ListPublishedArticleEntries())
            {
                memoryIndex.TryAdd(key, entry);
            }

            foreach (var path in SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot))
            {
                importedArt += EnsureFileIndexed(
                    index,
                    memoryIndex,
                    path,
                    StorageIndexConstants.HotVolumeId,
                    IndexedStorageTier.Hot,
                    hotRoot,
                    utcNow,
                    ref importedSeg,
                    notes);
            }

            foreach (var (volumeId, jbodPath) in jbodDestinations)
            {
                foreach (var path in SegmentPathLayout.EnumerateColdSegmentFiles(jbodPath))
                {
                    importedArt += EnsureFileIndexed(
                        index,
                        memoryIndex,
                        path,
                        volumeId,
                        IndexedStorageTier.Cold,
                        jbodPath,
                        utcNow,
                        ref importedSeg,
                        notes);
                }
            }

            foreach (var row in index.ListAllSegments())
            {
                if (row.State is IndexedSegmentState.Missing or IndexedSegmentState.PendingDelete)
                {
                    continue;
                }

                var root = row.Tier == IndexedStorageTier.Hot
                    ? hotRoot
                    : jbodDestinations.FirstOrDefault(j =>
                        string.Equals(j.VolumeId, row.StorageVolumeId, StringComparison.OrdinalIgnoreCase)).JbodPath;
                if (string.IsNullOrWhiteSpace(root))
                {
                    index.MarkSegmentMissing(row.SegmentId, utcNow);
                    memoryIndex.RemoveAllForSegment(row.SegmentId, out _);
                    missing++;
                    notes.Add("Segment " + row.SegmentId.ToString() + " volume root unresolved; marked Missing.");
                    continue;
                }

                var full = Path.GetFullPath(Path.Combine(root, row.RelativePath.Replace('/', Path.DirectorySeparatorChar)));
                if (!File.Exists(full))
                {
                    index.MarkSegmentMissing(row.SegmentId, utcNow);
                    memoryIndex.RemoveAllForSegment(row.SegmentId, out _);
                    missing++;
                    notes.Add("Segment file missing for id " + row.SegmentId.ToString() + "; marked Missing.");
                }
            }

            return new Report(importedSeg, importedArt, missing, notes);
        }

        private static int EnsureFileIndexed(
            IStorageSqliteIndex index,
            SegmentArticleIndex memoryIndex,
            string path,
            string volumeId,
            IndexedStorageTier tier,
            string volumeRoot,
            DateTimeOffset utcNow,
            ref int importedSeg,
            List<string> notes)
        {
            var articles = SegmentFileArticleScanner.Scan(path, out var segmentId, out var fileLength, out var corrupt, out var note);
            if (corrupt)
            {
                notes.Add("Corrupt segment skipped: " + path + " (" + (note ?? string.Empty) + ")");
                return 0;
            }

            if (index.TryGetSegment(segmentId, out var existing)
                && existing.State == IndexedSegmentState.Published
                && index.ListArticlesForSegment(segmentId).Count > 0)
            {
                foreach (var (key, entry) in articles)
                {
                    memoryIndex.TryAdd(key, entry);
                }

                return 0;
            }

            var rootFull = Path.GetFullPath(volumeRoot.Trim());
            var rel = Path.GetRelativePath(rootFull, Path.GetFullPath(path)).Replace('\\', '/');
            var row = new IndexedSegmentRow(
                segmentId,
                volumeId,
                tier,
                rel,
                Path.GetFileName(path),
                fileLength,
                IndexedSegmentState.Published,
                utcNow,
                utcNow,
                utcNow);
            index.CommitRecoveredPublishedSegment(row, articles);
            importedSeg++;
            var added = 0;
            foreach (var (key, entry) in articles)
            {
                if (memoryIndex.TryAdd(key, entry))
                {
                    added++;
                }
            }

            notes.Add("Imported segment " + segmentId.ToString() + " articles=" + articles.Count.ToString());
            return added;
        }
    }
}
