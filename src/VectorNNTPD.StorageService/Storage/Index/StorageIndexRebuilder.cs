using System.Diagnostics;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>
    /// Explicit operator maintenance rebuild of the SQLite index from published <c>.hsg</c> files.
    /// </summary>
    /// <remarks>
    /// This is <b>not</b> part of normal service startup. It enumerates and parses segment files,
    /// validates CRC, and upserts rows with first-wins article semantics. It does not delete
    /// segment files. Existing SQLite rows are preserved except that discovered segments are
    /// upserted and missing article keys are inserted with <c>INSERT OR IGNORE</c>.
    /// </remarks>
    public static class StorageIndexRebuilder
    {
        /// <summary>Progress snapshot during an explicit rebuild.</summary>
        /// <param name="FilesProcessed">Segment files scanned so far.</param>
        /// <param name="ArticlesImported">Article rows newly inserted this rebuild.</param>
        /// <param name="CurrentPath">Path currently being scanned, or null when idle.</param>
        public readonly record struct Progress(int FilesProcessed, int ArticlesImported, string? CurrentPath);

        /// <summary>Outcome of an explicit rebuild.</summary>
        /// <param name="FilesScanned">Segment files opened and parsed.</param>
        /// <param name="SegmentsImported">Segment rows upserted.</param>
        /// <param name="ArticlesImported">Article rows inserted (first-wins ignores excluded).</param>
        /// <param name="CorruptSkipped">Corrupt segments skipped.</param>
        /// <param name="Elapsed">Wall-clock duration.</param>
        /// <param name="Notes">Diagnostic notes.</param>
        public readonly record struct Report(
            int FilesScanned,
            int SegmentsImported,
            int ArticlesImported,
            int CorruptSkipped,
            TimeSpan Elapsed,
            IReadOnlyList<string> Notes);

        /// <summary>
        /// Scans hot and cold published segment files and merges them into <paramref name="index"/>.
        /// </summary>
        public static Report Rebuild(
            IStorageSqliteIndex index,
            string hotRoot,
            IReadOnlyList<(string VolumeId, string JbodPath)> jbodDestinations,
            Action<Progress>? progress = null,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(index);
            ArgumentException.ThrowIfNullOrWhiteSpace(hotRoot);
            ArgumentNullException.ThrowIfNull(jbodDestinations);
            if (!index.IsOpen)
            {
                throw new InvalidOperationException("SQLite index must be open before an explicit rebuild.");
            }

            var sw = Stopwatch.StartNew();
            var notes = new List<string>
            {
                "Explicit StorageIndex rebuild: scanning and parsing published .hsg contents.",
            };
            var files = 0;
            var segments = 0;
            var articles = 0;
            var corrupt = 0;
            var utcNow = DateTimeOffset.UtcNow;

            void ProcessFile(string path, string volumeId, IndexedStorageTier tier, string volumeRoot)
            {
                cancellationToken.ThrowIfCancellationRequested();
                progress?.Invoke(new Progress(files, articles, path));
                var scanned = SegmentFileArticleScanner.Scan(
                    path,
                    out var segmentId,
                    out var fileLength,
                    out var isCorrupt,
                    out var note);
                files++;
                if (isCorrupt)
                {
                    corrupt++;
                    notes.Add("Corrupt skipped: " + path + " (" + (note ?? string.Empty) + ")");
                    return;
                }

                if (scanned.Count == 0 && fileLength < SegmentRecordFormat.SegmentHeaderSize)
                {
                    notes.Add("Short/empty skipped: " + path);
                    return;
                }

                var rootFull = Path.GetFullPath(volumeRoot.Trim());
                var rel = Path.GetRelativePath(rootFull, Path.GetFullPath(path)).Replace('\\', '/');
                var before = index.ListArticlesForSegment(segmentId).Count;
                index.CommitRecoveredPublishedSegment(
                    new IndexedSegmentRow(
                        segmentId,
                        volumeId,
                        tier,
                        rel,
                        Path.GetFileName(path),
                        fileLength,
                        IndexedSegmentState.Published,
                        utcNow,
                        utcNow,
                        utcNow),
                    scanned);
                segments++;
                var after = index.ListArticlesForSegment(segmentId).Count;
                articles += Math.Max(0, after - before);
            }

            foreach (var path in SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot))
            {
                ProcessFile(path, StorageIndexConstants.HotVolumeId, IndexedStorageTier.Hot, hotRoot);
            }

            foreach (var (volumeId, jbodPath) in jbodDestinations)
            {
                foreach (var path in SegmentPathLayout.EnumerateColdSegmentFiles(jbodPath))
                {
                    ProcessFile(path, volumeId, IndexedStorageTier.Cold, jbodPath);
                }
            }

            progress?.Invoke(new Progress(files, articles, null));
            sw.Stop();
            notes.Add(
                "Rebuild complete: files="
                + files.ToString()
                + " segments="
                + segments.ToString()
                + " articlesInserted≈"
                + articles.ToString()
                + " corrupt="
                + corrupt.ToString());
            return new Report(files, segments, articles, corrupt, sw.Elapsed, notes);
        }
    }
}
