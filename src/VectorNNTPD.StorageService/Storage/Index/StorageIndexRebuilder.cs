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
    /// Prefer <see cref="Detect"/> for a dry-run inventory before <see cref="Rebuild"/>. Detect never
    /// mutates SQLite or deletes files. Rebuild imports valid orphans only; corrupt and conflicting
    /// candidates are reported and left on disk.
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
        /// <summary>Progress snapshot during an explicit rebuild or detect pass.</summary>
        /// <param name="FilesProcessed">Segment files scanned so far.</param>
        /// <param name="ArticlesImported">Article rows newly inserted this rebuild (zero during detect).</param>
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

        /// <summary>Classification of one inventoried physical file during dry-run detect.</summary>
        public enum InventoryCandidateKind : byte
        {
            /// <summary>Final <c>.hsg</c> with no Published SQLite segment/articles (eligible for rebuild).</summary>
            FinalOrphanEligible = 1,

            /// <summary>Already Published in SQLite with articles (not an orphan; dual-copy peers included).</summary>
            AlreadyPublished = 2,

            /// <summary>Temporary dump or migration file (<c>.hsg.tmp</c> / <c>.mig.tmp</c>).</summary>
            TemporaryNotOrphan = 3,

            /// <summary>Corrupt, short, or record-incomplete final <c>.hsg</c> (retained; not imported).</summary>
            CorruptOrIncomplete = 4,

            /// <summary>Path could not be opened or stated (distinct from confirmed orphan).</summary>
            Inaccessible = 5,

            /// <summary>SQLite lifecycle state excludes import (PendingDelete / Missing).</summary>
            SkippedLifecycle = 6,
        }

        /// <summary>One dry-run inventory row for operator review.</summary>
        /// <param name="AbsolutePath">Absolute filesystem path.</param>
        /// <param name="VolumeId">Logical volume id (<c>hot</c> or JBOD id).</param>
        /// <param name="Tier">Hot or Cold pool.</param>
        /// <param name="SegmentId">Parsed segment id when known.</param>
        /// <param name="PhysicalBytes">File length when known; zero when inaccessible.</param>
        /// <param name="Kind">Classification.</param>
        /// <param name="Detail">Non-secret diagnostic detail.</param>
        public readonly record struct InventoryCandidate(
            string AbsolutePath,
            string VolumeId,
            IndexedStorageTier Tier,
            uint? SegmentId,
            long PhysicalBytes,
            InventoryCandidateKind Kind,
            string Detail);

        /// <summary>Dry-run orphan inventory (no SQLite mutation, no file deletion).</summary>
        /// <param name="FinalOrphans">Count of <see cref="InventoryCandidateKind.FinalOrphanEligible"/>.</param>
        /// <param name="FinalOrphanBytes">Sum of physical bytes for final orphans.</param>
        /// <param name="HotOrphans">Hot-pool final orphan count.</param>
        /// <param name="HotOrphanBytes">Hot-pool final orphan bytes.</param>
        /// <param name="ColdOrphans">Cold/JBOD final orphan count.</param>
        /// <param name="ColdOrphanBytes">Cold/JBOD final orphan bytes.</param>
        /// <param name="TemporaryFiles">Temporary files observed (not orphans).</param>
        /// <param name="TemporaryBytes">Temporary file bytes.</param>
        /// <param name="CorruptOrIncomplete">Corrupt/incomplete finals retained on disk.</param>
        /// <param name="Inaccessible">Paths that could not be read.</param>
        /// <param name="AlreadyPublished">Finals that match Published SQLite (includes dual-copy peers).</param>
        /// <param name="InventoryComplete">
        /// <see langword="true"/> when every configured root was fully enumerated without an
        /// inaccessible root failure; otherwise partial.
        /// </param>
        /// <param name="DetectedUtc">UTC time the detect pass finished.</param>
        /// <param name="Candidates">Per-file classifications (bounded for operator tooling).</param>
        /// <param name="Notes">Aggregate diagnostic notes.</param>
        /// <param name="Elapsed">Wall-clock duration.</param>
        public readonly record struct InventoryReport(
            int FinalOrphans,
            long FinalOrphanBytes,
            int HotOrphans,
            long HotOrphanBytes,
            int ColdOrphans,
            long ColdOrphanBytes,
            int TemporaryFiles,
            long TemporaryBytes,
            int CorruptOrIncomplete,
            int Inaccessible,
            int AlreadyPublished,
            bool InventoryComplete,
            DateTimeOffset DetectedUtc,
            IReadOnlyList<InventoryCandidate> Candidates,
            IReadOnlyList<string> Notes,
            TimeSpan Elapsed);

        /// <summary>
        /// Dry-run inventory of hot and cold published segment files against <paramref name="index"/>.
        /// </summary>
        /// <param name="index">Open authoritative SQLite index (read-only usage).</param>
        /// <param name="hotRoot">Hot NVMe root directory.</param>
        /// <param name="jbodDestinations">Cold volume id + JBOD root pairs.</param>
        /// <param name="progress">Optional progress callback.</param>
        /// <param name="cancellationToken">Cancels the detect pass.</param>
        /// <returns>Inventory report; never mutates SQLite or deletes files.</returns>
        /// <remarks>
        /// Enumerates final <c>seg-*.hsg</c> under hot and cold layouts and separately classifies
        /// hot <c>.hsg.tmp</c> / cold <c>.mig.tmp</c> as temporary. Dual-copy peers of a Published
        /// segment are <see cref="InventoryCandidateKind.AlreadyPublished"/>, not orphans.
        /// Physical orphan bytes are filesystem consumption only — not logical hot retention inventory.
        /// </remarks>
        /// <exception cref="ArgumentNullException">Thrown when a required argument is null.</exception>
        /// <exception cref="ArgumentException">Thrown when <paramref name="hotRoot"/> is blank.</exception>
        /// <exception cref="InvalidOperationException">Thrown when <paramref name="index"/> is not open.</exception>
        /// <exception cref="OperationCanceledException">Thrown when cancelled.</exception>
        public static InventoryReport Detect(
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
                throw new InvalidOperationException("SQLite index must be open before an explicit detect inventory.");
            }

            var sw = Stopwatch.StartNew();
            var notes = new List<string>
            {
                "Explicit StorageIndex detect (dry-run): no SQLite mutation; no file deletion.",
                "Prerequisite: prefer stopped writers; concurrent dump/migration may race classifications.",
                "Physical orphan bytes are filesystem usage, not logical retention inventory.",
            };
            var candidates = new List<InventoryCandidate>();
            var files = 0;
            var finalOrphans = 0;
            long finalOrphanBytes = 0;
            var hotOrphans = 0;
            long hotOrphanBytes = 0;
            var coldOrphans = 0;
            long coldOrphanBytes = 0;
            var temporaryFiles = 0;
            long temporaryBytes = 0;
            var corrupt = 0;
            var inaccessible = 0;
            var alreadyPublished = 0;
            var inventoryComplete = true;

            void AddCandidate(InventoryCandidate candidate)
            {
                candidates.Add(candidate);
                switch (candidate.Kind)
                {
                    case InventoryCandidateKind.FinalOrphanEligible:
                        finalOrphans++;
                        finalOrphanBytes += candidate.PhysicalBytes;
                        if (candidate.Tier == IndexedStorageTier.Hot)
                        {
                            hotOrphans++;
                            hotOrphanBytes += candidate.PhysicalBytes;
                        }
                        else
                        {
                            coldOrphans++;
                            coldOrphanBytes += candidate.PhysicalBytes;
                        }

                        break;
                    case InventoryCandidateKind.AlreadyPublished:
                        alreadyPublished++;
                        break;
                    case InventoryCandidateKind.TemporaryNotOrphan:
                        temporaryFiles++;
                        temporaryBytes += candidate.PhysicalBytes;
                        break;
                    case InventoryCandidateKind.CorruptOrIncomplete:
                        corrupt++;
                        break;
                    case InventoryCandidateKind.Inaccessible:
                        inaccessible++;
                        inventoryComplete = false;
                        break;
                    case InventoryCandidateKind.SkippedLifecycle:
                        break;
                }
            }

            void ClassifyFinal(
                string path,
                string volumeId,
                IndexedStorageTier tier,
                string volumeRoot)
            {
                cancellationToken.ThrowIfCancellationRequested();
                progress?.Invoke(new Progress(files, 0, path));
                files++;

                long length;
                try
                {
                    if (!File.Exists(path))
                    {
                        inventoryComplete = false;
                        AddCandidate(
                            new InventoryCandidate(
                                path,
                                volumeId,
                                tier,
                                null,
                                0,
                                InventoryCandidateKind.Inaccessible,
                                "file-absent-at-classify"));
                        return;
                    }

                    length = new FileInfo(path).Length;
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    AddCandidate(
                        new InventoryCandidate(
                            path,
                            volumeId,
                            tier,
                            null,
                            0,
                            InventoryCandidateKind.Inaccessible,
                            "stat-failed:" + ex.GetType().Name));
                    return;
                }

                IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> scanned;
                uint segmentId;
                long fileLength;
                bool isCorrupt;
                string? note;
                try
                {
                    scanned = SegmentFileArticleScanner.Scan(
                        path,
                        out segmentId,
                        out fileLength,
                        out isCorrupt,
                        out note);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    AddCandidate(
                        new InventoryCandidate(
                            path,
                            volumeId,
                            tier,
                            null,
                            length,
                            InventoryCandidateKind.Inaccessible,
                            "scan-io:" + ex.GetType().Name));
                    return;
                }

                if (isCorrupt || (scanned.Count == 0 && fileLength < SegmentRecordFormat.SegmentHeaderSize))
                {
                    AddCandidate(
                        new InventoryCandidate(
                            path,
                            volumeId,
                            tier,
                            segmentId == 0 ? null : segmentId,
                            Math.Max(0, fileLength),
                            InventoryCandidateKind.CorruptOrIncomplete,
                            note ?? "corrupt-or-incomplete"));
                    return;
                }

                if (scanned.Count == 0)
                {
                    AddCandidate(
                        new InventoryCandidate(
                            path,
                            volumeId,
                            tier,
                            segmentId == 0 ? null : segmentId,
                            Math.Max(0, fileLength),
                            InventoryCandidateKind.CorruptOrIncomplete,
                            note ?? "no-complete-records"));
                    return;
                }

                var hasSegment = index.TryGetSegment(segmentId, out var existing);
                if (hasSegment
                    && existing.State is IndexedSegmentState.PendingDelete or IndexedSegmentState.Missing)
                {
                    AddCandidate(
                        new InventoryCandidate(
                            path,
                            volumeId,
                            tier,
                            segmentId,
                            Math.Max(0, fileLength),
                            InventoryCandidateKind.SkippedLifecycle,
                            "sqlite-state-" + existing.State.ToString()));
                    return;
                }

                if (!hasSegment
                    || existing.State != IndexedSegmentState.Published
                    || index.ListArticlesForSegment(segmentId).Count == 0)
                {
                    AddCandidate(
                        new InventoryCandidate(
                            path,
                            volumeId,
                            tier,
                            segmentId,
                            Math.Max(0, fileLength),
                            InventoryCandidateKind.FinalOrphanEligible,
                            "physical-segment-not-in-sqlite articles=" + scanned.Count.ToString()));
                    notes.Add(
                        "Eligible orphan: segment="
                        + segmentId.ToString()
                        + " tier="
                        + tier.ToString()
                        + " path="
                        + path
                        + " bytes="
                        + fileLength.ToString());
                    return;
                }

                // Published with articles: includes legitimate migration dual-copy peers.
                AddCandidate(
                    new InventoryCandidate(
                        path,
                        volumeId,
                        tier,
                        segmentId,
                        Math.Max(0, fileLength),
                        InventoryCandidateKind.AlreadyPublished,
                        "published-sqlite-present volumeRoot=" + Path.GetFileName(volumeRoot.Trim())));
            }

            void ClassifyTemporary(string path, string volumeId, IndexedStorageTier tier)
            {
                cancellationToken.ThrowIfCancellationRequested();
                long length = 0;
                try
                {
                    if (File.Exists(path))
                    {
                        length = new FileInfo(path).Length;
                    }
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    AddCandidate(
                        new InventoryCandidate(
                            path,
                            volumeId,
                            tier,
                            null,
                            0,
                            InventoryCandidateKind.Inaccessible,
                            "temp-stat-failed:" + ex.GetType().Name));
                    return;
                }

                AddCandidate(
                    new InventoryCandidate(
                        path,
                        volumeId,
                        tier,
                        null,
                        Math.Max(0, length),
                        InventoryCandidateKind.TemporaryNotOrphan,
                        "temporary-file"));
            }

            if (!Directory.Exists(Path.GetFullPath(hotRoot.Trim())))
            {
                inventoryComplete = false;
                notes.Add("Hot root inaccessible or missing: " + hotRoot);
            }
            else
            {
                foreach (var path in SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot))
                {
                    ClassifyFinal(path, StorageIndexConstants.HotVolumeId, IndexedStorageTier.Hot, hotRoot);
                }

                foreach (var path in SegmentPathLayout.EnumerateHotSegmentTempFiles(hotRoot))
                {
                    ClassifyTemporary(path, StorageIndexConstants.HotVolumeId, IndexedStorageTier.Hot);
                }
            }

            foreach (var (volumeId, jbodPath) in jbodDestinations)
            {
                if (string.IsNullOrWhiteSpace(jbodPath) || !Directory.Exists(Path.GetFullPath(jbodPath.Trim())))
                {
                    inventoryComplete = false;
                    notes.Add("JBOD root inaccessible or missing: volumeId=" + volumeId + " path=" + jbodPath);
                    continue;
                }

                foreach (var path in SegmentPathLayout.EnumerateColdSegmentFiles(jbodPath))
                {
                    ClassifyFinal(path, volumeId, IndexedStorageTier.Cold, jbodPath);
                }

                foreach (var path in SegmentPathLayout.EnumerateColdMigrationTempFiles(jbodPath))
                {
                    ClassifyTemporary(path, volumeId, IndexedStorageTier.Cold);
                }
            }

            progress?.Invoke(new Progress(files, 0, null));
            sw.Stop();
            notes.Add(
                "Detect complete: finalsScanned="
                + files.ToString()
                + " finalOrphans="
                + finalOrphans.ToString()
                + " orphanBytes="
                + finalOrphanBytes.ToString()
                + " hotOrphans="
                + hotOrphans.ToString()
                + " coldOrphans="
                + coldOrphans.ToString()
                + " temporary="
                + temporaryFiles.ToString()
                + " corrupt="
                + corrupt.ToString()
                + " inaccessible="
                + inaccessible.ToString()
                + " alreadyPublished="
                + alreadyPublished.ToString()
                + " inventoryComplete="
                + inventoryComplete.ToString());

            return new InventoryReport(
                finalOrphans,
                finalOrphanBytes,
                hotOrphans,
                hotOrphanBytes,
                coldOrphans,
                coldOrphanBytes,
                temporaryFiles,
                temporaryBytes,
                corrupt,
                inaccessible,
                alreadyPublished,
                inventoryComplete,
                DateTimeOffset.UtcNow,
                candidates,
                notes,
                sw.Elapsed);
        }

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
        /// Prefer <see cref="Detect"/> first for a dry-run preview.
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
