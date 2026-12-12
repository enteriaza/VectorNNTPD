using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>
    /// Read-only comparison of one physical segment against SQLite using existing scan/validation APIs.
    /// </summary>
    internal static class StorageReconciliationComparer
    {
        private const int MaxRecentDiscrepancies = 64;

        /// <summary>Validates a physical file and compares it to SQLite; never mutates the index.</summary>
        public static void ComparePhysicalFile(
            IStorageSqliteIndex index,
            string volumeId,
            string durableVolumeKey,
            string volumeRoot,
            string absolutePath,
            StorageReconciliationWorkerSnapshot snapshot,
            Action<StorageReconciliationDiscrepancy> onDiscrepancy)
        {
            ArgumentNullException.ThrowIfNull(index);
            ArgumentNullException.ThrowIfNull(snapshot);
            ArgumentNullException.ThrowIfNull(onDiscrepancy);

            var rel = ToRelative(volumeRoot, absolutePath);
            if (SegmentPathLayout.IsTempSegmentFileName(Path.GetFileName(absolutePath))
                || SegmentPathLayout.IsMigrationTempFileName(Path.GetFileName(absolutePath)))
            {
                snapshot.SkippedLifecycle++;
                Report(
                    onDiscrepancy,
                    snapshot,
                    new StorageReconciliationDiscrepancy(
                        StorageReconciliationDiscrepancyKind.SkippedLifecycle,
                        volumeId,
                        durableVolumeKey,
                        null,
                        rel,
                        "temporary-or-migration-file"));
                return;
            }

            var migTemp = absolutePath + ".mig.tmp";
            if (File.Exists(migTemp) || File.Exists(absolutePath + ".hsg.mig.tmp"))
            {
                // Sibling migration temp indicates an in-flight cold publish; defer.
                snapshot.SkippedLifecycle++;
                Report(
                    onDiscrepancy,
                    snapshot,
                    new StorageReconciliationDiscrepancy(
                        StorageReconciliationDiscrepancyKind.SkippedLifecycle,
                        volumeId,
                        durableVolumeKey,
                        null,
                        rel,
                        "migration-temp-present"));
                return;
            }

            long length;
            try
            {
                if (!File.Exists(absolutePath))
                {
                    // Race: enumerated then deleted/renamed before validation. Not proof of class A.
                    snapshot.RetryCount++;
                    Report(
                        onDiscrepancy,
                        snapshot,
                        new StorageReconciliationDiscrepancy(
                            StorageReconciliationDiscrepancyKind.VolumeUnavailable,
                            volumeId,
                            durableVolumeKey,
                            null,
                            rel,
                            "file-absent-at-validate"));
                    return;
                }

                length = new FileInfo(absolutePath).Length;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                snapshot.RetryCount++;
                Report(
                    onDiscrepancy,
                    snapshot,
                    new StorageReconciliationDiscrepancy(
                        StorageReconciliationDiscrepancyKind.VolumeUnavailable,
                        volumeId,
                        durableVolumeKey,
                        null,
                        rel,
                        "stat-failed:" + ex.GetType().Name));
                return;
            }

            snapshot.BytesRead += Math.Min(length, SegmentRecordFormat.SegmentHeaderSize);
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> scanned;
            uint segmentId;
            long fileLength;
            bool corrupt;
            string? note;
            try
            {
                scanned = SegmentFileArticleScanner.Scan(
                    absolutePath,
                    out segmentId,
                    out fileLength,
                    out corrupt,
                    out note);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                // Includes FileNotFoundException / sharing violations during open or read.
                snapshot.RetryCount++;
                Report(
                    onDiscrepancy,
                    snapshot,
                    new StorageReconciliationDiscrepancy(
                        StorageReconciliationDiscrepancyKind.VolumeUnavailable,
                        volumeId,
                        durableVolumeKey,
                        null,
                        rel,
                        "scan-io:" + ex.GetType().Name));
                return;
            }

            snapshot.BytesRead += Math.Max(0, fileLength - SegmentRecordFormat.SegmentHeaderSize);
            snapshot.SegmentsValidated++;
            snapshot.ArticlesExamined += scanned.Count;

            if (corrupt || (scanned.Count == 0 && fileLength < SegmentRecordFormat.SegmentHeaderSize))
            {
                snapshot.CorruptOrIncomplete++;
                Report(
                    onDiscrepancy,
                    snapshot,
                    new StorageReconciliationDiscrepancy(
                        StorageReconciliationDiscrepancyKind.CorruptOrIncompleteSegment,
                        volumeId,
                        durableVolumeKey,
                        segmentId == 0 ? null : segmentId,
                        rel,
                        note ?? "corrupt-or-incomplete"));
                return;
            }

            if (scanned.Count == 0)
            {
                snapshot.CorruptOrIncomplete++;
                Report(
                    onDiscrepancy,
                    snapshot,
                    new StorageReconciliationDiscrepancy(
                        StorageReconciliationDiscrepancyKind.CorruptOrIncompleteSegment,
                        volumeId,
                        durableVolumeKey,
                        segmentId == 0 ? null : segmentId,
                        rel,
                        note ?? "no-complete-records"));
                return;
            }

            var hasSegment = index.TryGetSegment(segmentId, out var row);
            if (!hasSegment
                || row.State != IndexedSegmentState.Published
                || index.ListArticlesForSegment(segmentId).Count == 0)
            {
                if (hasSegment && row.State is IndexedSegmentState.PendingDelete or IndexedSegmentState.Missing)
                {
                    snapshot.SkippedLifecycle++;
                    Report(
                        onDiscrepancy,
                        snapshot,
                        new StorageReconciliationDiscrepancy(
                            StorageReconciliationDiscrepancyKind.SkippedLifecycle,
                            volumeId,
                            durableVolumeKey,
                            segmentId,
                            rel,
                            "sqlite-state-" + row.State.ToString()));
                    return;
                }

                snapshot.OrphanPhysicalSegments++;
                Report(
                    onDiscrepancy,
                    snapshot,
                    new StorageReconciliationDiscrepancy(
                        StorageReconciliationDiscrepancyKind.OrphanPhysicalSegment,
                        volumeId,
                        durableVolumeKey,
                        segmentId,
                        rel,
                        "physical-segment-not-in-sqlite articles=" + scanned.Count.ToString()));
                return;
            }

            CompareArticles(
                index,
                volumeId,
                durableVolumeKey,
                segmentId,
                rel,
                scanned,
                snapshot,
                onDiscrepancy);
        }

        /// <summary>Checks SQLite Published segments for this volume against the filesystem.</summary>
        public static void CompareIndexedSegments(
            IStorageSqliteIndex index,
            string volumeId,
            string durableVolumeKey,
            string volumeRoot,
            bool volumeReadable,
            StorageReconciliationWorkerSnapshot snapshot,
            Action<StorageReconciliationDiscrepancy> onDiscrepancy)
        {
            ArgumentNullException.ThrowIfNull(index);
            foreach (var row in index.ListAllSegments())
            {
                if (!string.Equals(row.StorageVolumeId, volumeId, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (row.State == IndexedSegmentState.PendingDelete)
                {
                    snapshot.SkippedLifecycle++;
                    Report(
                        onDiscrepancy,
                        snapshot,
                        new StorageReconciliationDiscrepancy(
                            StorageReconciliationDiscrepancyKind.SkippedLifecycle,
                            volumeId,
                            durableVolumeKey,
                            row.SegmentId,
                            row.RelativePath,
                            "pending-delete"));
                    continue;
                }

                if (row.State == IndexedSegmentState.Missing)
                {
                    snapshot.SkippedLifecycle++;
                    continue;
                }

                if (row.State != IndexedSegmentState.Published)
                {
                    continue;
                }

                var full = Path.GetFullPath(
                    Path.Combine(volumeRoot, row.RelativePath.Replace('/', Path.DirectorySeparatorChar)));
                if (!volumeReadable)
                {
                    Report(
                        onDiscrepancy,
                        snapshot,
                        new StorageReconciliationDiscrepancy(
                            StorageReconciliationDiscrepancyKind.VolumeUnavailable,
                            volumeId,
                            durableVolumeKey,
                            row.SegmentId,
                            row.RelativePath,
                            "volume-not-readable"));
                    continue;
                }

                try
                {
                    if (!File.Exists(full))
                    {
                        snapshot.MissingPhysicalSegments++;
                        Report(
                            onDiscrepancy,
                            snapshot,
                            new StorageReconciliationDiscrepancy(
                                StorageReconciliationDiscrepancyKind.MissingPhysicalSegment,
                                volumeId,
                                durableVolumeKey,
                                row.SegmentId,
                                row.RelativePath,
                                "expected-file-absent"));
                    }
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    snapshot.RetryCount++;
                    Report(
                        onDiscrepancy,
                        snapshot,
                        new StorageReconciliationDiscrepancy(
                            StorageReconciliationDiscrepancyKind.VolumeUnavailable,
                            volumeId,
                            durableVolumeKey,
                            row.SegmentId,
                            row.RelativePath,
                            "exists-check-failed:" + ex.GetType().Name));
                }
            }
        }

        private static void CompareArticles(
            IStorageSqliteIndex index,
            string volumeId,
            string durableVolumeKey,
            uint segmentId,
            string relativePath,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> physical,
            StorageReconciliationWorkerSnapshot snapshot,
            Action<StorageReconciliationDiscrepancy> onDiscrepancy)
        {
            var sqliteRows = index.ListArticlesForSegment(segmentId);
            var sqliteByKey = new Dictionary<HashedMessageId, IndexedArticleRow>();
            foreach (var row in sqliteRows)
            {
                sqliteByKey[row.ArticleKey] = row;
            }

            var physicalKeys = new HashSet<HashedMessageId>();
            foreach (var (key, entry) in physical)
            {
                physicalKeys.Add(key);
                if (!sqliteByKey.TryGetValue(key, out var row))
                {
                    snapshot.MissingSqliteArticles++;
                    Report(
                        onDiscrepancy,
                        snapshot,
                        new StorageReconciliationDiscrepancy(
                            StorageReconciliationDiscrepancyKind.MissingSqliteArticle,
                            volumeId,
                            durableVolumeKey,
                            segmentId,
                            relativePath,
                            "physical-article-absent-from-sqlite offset=" + entry.RecordOffset.ToString()));
                    continue;
                }

                if (row.RecordOffset != entry.RecordOffset
                    || row.PayloadLength != entry.PayloadLength
                    || row.SegmentId != entry.SegmentId)
                {
                    snapshot.ArticleConflicts++;
                    Report(
                        onDiscrepancy,
                        snapshot,
                        new StorageReconciliationDiscrepancy(
                            StorageReconciliationDiscrepancyKind.ArticleMetadataConflict,
                            volumeId,
                            durableVolumeKey,
                            segmentId,
                            relativePath,
                            "offset/length/segment mismatch"));
                }
            }

            foreach (var row in sqliteRows)
            {
                if (!physicalKeys.Contains(row.ArticleKey))
                {
                    snapshot.StaleSqliteArticles++;
                    Report(
                        onDiscrepancy,
                        snapshot,
                        new StorageReconciliationDiscrepancy(
                            StorageReconciliationDiscrepancyKind.StaleSqliteArticle,
                            volumeId,
                            durableVolumeKey,
                            segmentId,
                            relativePath,
                            "sqlite-article-absent-from-physical offset=" + row.RecordOffset.ToString()));
                }
            }
        }

        private static void Report(
            Action<StorageReconciliationDiscrepancy> onDiscrepancy,
            StorageReconciliationWorkerSnapshot snapshot,
            StorageReconciliationDiscrepancy discrepancy)
        {
            onDiscrepancy(discrepancy);
            if (snapshot.RecentDiscrepancies.Count < MaxRecentDiscrepancies)
            {
                snapshot.RecentDiscrepancies.Add(discrepancy);
            }
        }

        private static string ToRelative(string volumeRoot, string absolutePath)
        {
            var root = Path.GetFullPath(volumeRoot.Trim());
            var full = Path.GetFullPath(absolutePath);
            return Path.GetRelativePath(root, full).Replace('\\', '/');
        }
    }
}
