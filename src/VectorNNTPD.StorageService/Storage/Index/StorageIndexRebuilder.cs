using System.Diagnostics;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>
    /// Explicit operator maintenance rebuild of the SQLite index from published <c>.hsg</c> files.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is <b>not</b> part of normal service startup. Normal open loads the published index from
    /// SQLite only and does not scan <c>.hsg</c> contents. Use this API for offline orphan recovery
    /// when published files exist without corresponding SQLite rows (for example after a crash
    /// between rename and index commit).
    /// </para>
    /// <para>
    /// It enumerates and parses segment files, validates CRC, and upserts rows with first-wins
    /// article semantics. It does not delete segment files (including corrupt or incomplete ones).
    /// Existing SQLite rows are preserved except that discovered segments are upserted and missing
    /// article keys are inserted with <c>INSERT OR IGNORE</c>.
    /// </para>
    /// <para>
    /// Run only while StorageService is stopped so dump, migration, and eviction cannot mutate the
    /// same files or index concurrently. After rebuild, reopen the datastore so the in-memory
    /// published index is rebuilt from SQLite. Distinct from background read-only discrepancy
    /// detection, which never imports or repairs.
    /// </para>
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
        /// <param name="OrphanSegmentsImported">
        /// Segments that had no Published SQLite row with articles before this rebuild (true orphans).
        /// </param>
        /// <param name="ArticlesImported">Article rows inserted (first-wins ignores excluded).</param>
        /// <param name="CorruptSkipped">Corrupt segments skipped (files left on disk).</param>
        /// <param name="IncompleteSkipped">Short/empty or unreadable segments skipped (files left on disk).</param>
        /// <param name="Elapsed">Wall-clock duration.</param>
        /// <param name="Notes">Diagnostic notes.</param>
        public readonly record struct Report(
            int FilesScanned,
            int SegmentsImported,
            int OrphanSegmentsImported,
            int ArticlesImported,
            int CorruptSkipped,
            int IncompleteSkipped,
            TimeSpan Elapsed,
            IReadOnlyList<string> Notes);

        /// <summary>
        /// Scans hot and cold published segment files and merges them into <paramref name="index"/>.
        /// </summary>
        /// <param name="index">Open authoritative SQLite index.</param>
        /// <param name="hotRoot">Hot NVMe root directory.</param>
        /// <param name="jbodDestinations">Cold volume id + JBOD root pairs.</param>
        /// <param name="progress">Optional progress callback.</param>
        /// <param name="cancellationToken">Cancels the rebuild.</param>
        /// <returns>Aggregate rebuild report (files left on disk even when skipped).</returns>
        /// <remarks>
        /// Does not enumerate <c>.hsg.tmp</c> or migration temps. Corrupt and incomplete files are
        /// reported in <see cref="Report.Notes"/> and left on disk for operator inspection.
        /// </remarks>
        /// <exception cref="ArgumentNullException">Thrown when a required argument is null.</exception>
        /// <exception cref="ArgumentException">Thrown when <paramref name="hotRoot"/> is blank.</exception>
        /// <exception cref="InvalidOperationException">Thrown when <paramref name="index"/> is not open.</exception>
        /// <exception cref="OperationCanceledException">Thrown when cancelled.</exception>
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
                "Prerequisite: StorageService must be stopped; this API is not safe concurrent with dump/migration/eviction.",
                "Corrupt/incomplete files are preserved on disk and are not deleted.",
            };
            var files = 0;
            var segments = 0;
            var orphans = 0;
            var articles = 0;
            var corrupt = 0;
            var incomplete = 0;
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
                    notes.Add(
                        "Corrupt skipped (file preserved): "
                        + path
                        + " ("
                        + (note ?? string.Empty)
                        + ")");
                    return;
                }

                if (scanned.Count == 0 && fileLength < SegmentRecordFormat.SegmentHeaderSize)
                {
                    incomplete++;
                    notes.Add("Short/empty skipped (file preserved): " + path);
                    return;
                }

                if (scanned.Count == 0)
                {
                    incomplete++;
                    notes.Add(
                        "No complete records skipped (file preserved): "
                        + path
                        + " ("
                        + (note ?? "empty-or-truncated")
                        + ")");
                    return;
                }

                var wasOrphan = !index.TryGetSegment(segmentId, out var existing)
                    || existing.State != IndexedSegmentState.Published
                    || index.ListArticlesForSegment(segmentId).Count == 0;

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
                if (wasOrphan)
                {
                    orphans++;
                    notes.Add(
                        "Orphan imported: segment="
                        + segmentId.ToString()
                        + " path="
                        + path
                        + " articles="
                        + scanned.Count.ToString());
                }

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
                + " orphans="
                + orphans.ToString()
                + " articlesInserted≈"
                + articles.ToString()
                + " corrupt="
                + corrupt.ToString()
                + " incomplete="
                + incomplete.ToString());
            return new Report(
                files,
                segments,
                orphans,
                articles,
                corrupt,
                incomplete,
                sw.Elapsed,
                notes);
        }
    }
}
