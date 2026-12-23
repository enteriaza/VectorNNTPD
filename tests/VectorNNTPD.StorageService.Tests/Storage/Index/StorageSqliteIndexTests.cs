using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Tests.Storage.Index
{
    /// <summary>
    /// Regresses StorageSqliteIndex schema, uniqueness, cold location, pending-delete, transactions, and store integration.
    /// </summary>
    public sealed class StorageSqliteIndexTests
    {
        /// <summary>
        /// Verifies WAL, synchronous, foreign_keys, busy_timeout, and journal_size_limit on the owned connection.
        /// </summary>
        [Fact]
        public async Task Open_AppliesExpectedPragmas()
        {
            await using var db = await OpenTempAsync();
            Assert.True(db.Index.IsOpen);
            Assert.Equal("wal", db.Index.ReadPragmaForTests("journal_mode"), ignoreCase: true);
            Assert.Equal("1", db.Index.ReadPragmaForTests("synchronous")); // NORMAL
            Assert.Equal("1", db.Index.ReadPragmaForTests("foreign_keys"));
            Assert.Equal("5000", db.Index.ReadPragmaForTests("busy_timeout"));
            Assert.Equal("67108864", db.Index.ReadPragmaForTests("journal_size_limit"));
        }

        /// <summary>
        /// Verifies open creates schema and survives reopen.
        /// </summary>
        [Fact]
        public async Task Open_CreatesSchema_AndSurvivesReopen()
        {
            await using var db = await OpenTempAsync();
            Assert.True(db.Index.IsOpen);
            Assert.True(File.Exists(db.Index.DatabasePath));

            var id = HashedMessageId.FromMessageId("<schema@example>"u8);
            var entry = new SegmentIndexEntry(1, SegmentRecordFormat.SegmentHeaderSize, 12);
            var utc = DateTimeOffset.Parse("2026-06-01T12:00:00Z");
            db.Index.CommitHotSegmentPublished(
                1,
                "seg-00000001.hsg",
                SegmentRecordFormat.SegmentHeaderSize + entry.RecordLength,
                [(id, entry)],
                utc);

            await db.Index.DisposeAsync();

            await using var reopened = await OpenAtAsync(db.Directory, db.FileName);
            Assert.True(reopened.Index.TryGetSegment(1, out var seg));
            Assert.Equal(IndexedStorageTier.Hot, seg.Tier);
            Assert.Equal(IndexedSegmentState.Published, seg.State);
            Assert.Equal(StorageIndexConstants.HotVolumeId, seg.StorageVolumeId);
            Assert.True(reopened.Index.TryGetArticle(id, out var art));
            Assert.Equal(1u, art.SegmentId);
            Assert.Equal(entry.RecordOffset, art.RecordOffset);
            Assert.Equal(entry.RecordLength, art.RecordLength);
            Assert.Equal(entry.PayloadLength, art.PayloadLength);
        }
        /// <summary>
        /// Verifies article key is unique first wins.
        /// </summary>
        [Fact]
        public async Task ArticleKey_IsUnique_FirstWins()
        {
            await using var db = await OpenTempAsync();
            var id = HashedMessageId.FromMessageId("<dup@example>"u8);
            var first = new SegmentIndexEntry(1, 64, 10);
            var second = new SegmentIndexEntry(2, 128, 20);
            var utc = DateTimeOffset.UtcNow;
            db.Index.CommitHotSegmentPublished(1, "seg-00000001.hsg", 200, [(id, first)], utc);
            db.Index.CommitHotSegmentPublished(2, "seg-00000002.hsg", 300, [(id, second)], utc);

            Assert.True(db.Index.TryGetArticle(id, out var art));
            Assert.Equal(1u, art.SegmentId);
            Assert.Equal(10, art.PayloadLength);
            Assert.Single(db.Index.ListArticlesForSegment(1));
            Assert.Empty(db.Index.ListArticlesForSegment(2));
        }
        /// <summary>
        /// Verifies commit cold location updates segment leaves articles.
        /// </summary>
        [Fact]
        public async Task CommitColdLocation_UpdatesSegment_LeavesArticles()
        {
            await using var db = await OpenTempAsync();
            var id = HashedMessageId.FromMessageId("<mig@example>"u8);
            var entry = new SegmentIndexEntry(7, 64, 8);
            var utc = DateTimeOffset.UtcNow;
            db.Index.CommitHotSegmentPublished(7, "seg-00000007.hsg", 100, [(id, entry)], utc);
            db.Index.CommitColdSegmentLocation(7, "jbod-0000", "07/seg-00000007.hsg", 100, utc);

            Assert.True(db.Index.TryGetSegment(7, out var seg));
            Assert.Equal(IndexedStorageTier.Cold, seg.Tier);
            Assert.Equal("jbod-0000", seg.StorageVolumeId);
            Assert.Equal("07/seg-00000007.hsg", seg.RelativePath);
            Assert.True(db.Index.TryGetArticle(id, out var art));
            Assert.Equal(entry.RecordOffset, art.RecordOffset);
        }
        /// <summary>
        /// Verifies pending delete hides article lookup cascade removes rows.
        /// </summary>
        [Fact]
        public async Task PendingDelete_HidesArticleLookup_CascadeRemovesRows()
        {
            await using var db = await OpenTempAsync();
            var id = HashedMessageId.FromMessageId("<evict@example>"u8);
            var entry = new SegmentIndexEntry(3, 64, 4);
            var utc = DateTimeOffset.UtcNow;
            db.Index.CommitHotSegmentPublished(3, "seg-00000003.hsg", 80, [(id, entry)], utc);
            db.Index.MarkSegmentPendingDelete(3, utc);
            Assert.False(db.Index.TryGetArticle(id, out _));
            Assert.True(db.Index.TryGetSegment(3, out var seg));
            Assert.Equal(IndexedSegmentState.PendingDelete, seg.State);

            db.Index.DeleteSegmentCascade(3);
            Assert.False(db.Index.TryGetSegment(3, out _));
            Assert.Empty(db.Index.ListArticlesForSegment(3));
        }
        /// <summary>
        /// Verifies transaction rollback does not persist partial segment.
        /// </summary>
        [Fact]
        public async Task TransactionRollback_DoesNotPersistPartialSegment()
        {
            await using var db = await OpenTempAsync();
            await using var connection = new SqliteConnection(
                new SqliteConnectionStringBuilder { DataSource = db.Index.DatabasePath! }.ConnectionString);
            connection.Open();
            using (var tx = connection.BeginTransaction())
            {
                using (var cmd = connection.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        INSERT INTO segments (
                          segment_id, storage_volume_id, storage_tier, relative_path, file_name,
                          file_length_bytes, segment_state, created_utc, published_utc, last_verified_utc)
                        VALUES (99, 'hot', 1, 'seg-00000099.hsg', 'seg-00000099.hsg', 10, 1,
                                '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', NULL);
                        """;
                    cmd.ExecuteNonQuery();
                }

                tx.Rollback();
            }

            Assert.False(db.Index.TryGetSegment(99, out _));
        }
        /// <summary>
        /// Verifies list published article entries skips pending delete.
        /// </summary>
        [Fact]
        public async Task ListPublishedArticleEntries_SkipsPendingDelete()
        {
            await using var db = await OpenTempAsync();
            var keep = HashedMessageId.FromMessageId("<keep@example>"u8);
            var drop = HashedMessageId.FromMessageId("<drop@example>"u8);
            var utc = DateTimeOffset.UtcNow;
            db.Index.CommitHotSegmentPublished(
                1,
                "seg-00000001.hsg",
                100,
                [(keep, new SegmentIndexEntry(1, 64, 5))],
                utc);
            db.Index.CommitHotSegmentPublished(
                2,
                "seg-00000002.hsg",
                100,
                [(drop, new SegmentIndexEntry(2, 64, 5))],
                utc);
            db.Index.MarkSegmentPendingDelete(2, utc);

            var published = db.Index.ListPublishedArticleEntries();
            Assert.Single(published);
            Assert.Equal(keep, published[0].Key);
        }
        /// <summary>
        /// Verifies reconciler imports missing file and marks absent rows missing.
        /// </summary>
        [Fact]
        public async Task Reconciler_ImportsMissingFile_AndMarksAbsentRowsMissing()
        {
            var root = Path.Join(Path.GetTempPath(), "sqlite-reconcile-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = root,
                        SegmentCapacityBytes = 256 * 1024,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: null);
                await store.OpenAsync();

                var payload = new byte[8 * 1024];
                payload.AsSpan().Fill(0x11);
                for (var i = 0; i < 8; i++)
                {
                    var mid = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes("<rec-" + i + "@example>"));
                    await using var input = new MemoryStream(payload);
                    Assert.Equal(
                        HotArticlePublishStatus.Published,
                        (await store.PublishAsync(mid, input, payload.Length, CancellationToken.None)).Status);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
                var files = Directory.GetFiles(root, "*.hsg", SearchOption.AllDirectories);
                Assert.NotEmpty(files);

                await using var db = await OpenTempAsync();
                var report = StorageIndexReconciler.ReconcileAndLoad(
                    db.Index,
                    new SegmentArticleIndex(),
                    root,
                    [],
                    DateTimeOffset.UtcNow);
                Assert.True(report.SegmentsImported >= 1);
                Assert.True(report.ArticlesImported >= 1);
                Assert.True(db.Index.ListPublishedSegments().Count >= 1);

                var orphanId = 4242u;
                db.Index.CommitRecoveredPublishedSegment(
                    new IndexedSegmentRow(
                        orphanId,
                        StorageIndexConstants.HotVolumeId,
                        IndexedStorageTier.Hot,
                        "seg-00004242.hsg",
                        "seg-00004242.hsg",
                        10,
                        IndexedSegmentState.Published,
                        DateTimeOffset.UtcNow,
                        DateTimeOffset.UtcNow,
                        DateTimeOffset.UtcNow),
                    []);
                var missingReport = StorageIndexReconciler.ReconcileAndLoad(
                    db.Index,
                    new SegmentArticleIndex(),
                    root,
                    [],
                    DateTimeOffset.UtcNow);
                Assert.True(missingReport.SegmentsMarkedMissing >= 1);
                Assert.True(db.Index.TryGetSegment(orphanId, out var missing));
                Assert.Equal(IndexedSegmentState.Missing, missing.State);
            }
            finally
            {
                try
                {
                    Directory.Delete(root, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }
        /// <summary>
        /// Verifies store publish dump reopen resolves from SQLite.
        /// </summary>
        [Fact]
        public async Task Store_PublishDump_Reopen_ResolvesFromSqlite()
        {
            var root = Path.Join(Path.GetTempPath(), "sqlite-store-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "sqlite-store-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(indexDir);
            var id = HashedMessageId.FromMessageId("<persist@example>"u8);
            var payload = new byte[16 * 1024];
            payload.AsSpan().Fill(0x5A);

            try
            {
                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = root,
                            SegmentCapacityBytes = 128 * 1024,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: index);
                    await store.OpenAsync();
                    for (var i = 0; i < 6; i++)
                    {
                        var mid = HashedMessageId.FromMessageId(
                            System.Text.Encoding.ASCII.GetBytes("<fill-" + i + "@example>"));
                        await using var input = new MemoryStream(payload);
                        Assert.Equal(
                            HotArticlePublishStatus.Published,
                            (await store.PublishAsync(mid, input, payload.Length, CancellationToken.None)).Status);
                    }

                    await using (var input = new MemoryStream(payload))
                    {
                        Assert.Equal(
                            HotArticlePublishStatus.Published,
                            (await store.PublishAsync(id, input, payload.Length, CancellationToken.None)).Status);
                    }

                    await store.SealActiveAsync();
                    await store.WaitForIdleDumpAsync();
                    Assert.True(index.TryGetArticle(id, out _));
                }

                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = root,
                            SegmentCapacityBytes = 128 * 1024,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: index);
                    await store.OpenAsync();
                    Assert.True(store.LastStartupMetrics.LoadedFromSqlite);
                    Assert.Equal(0, store.LastStartupMetrics.HsgFilesOpened);
                    Assert.Equal(0, store.LastStartupMetrics.HotDirectoryEnumerationsForArticleIndex);
                    Assert.True(store.LastStartupMetrics.ArticleRowsLoaded >= 1);
                    var open = await store.OpenReadAsync(id, CancellationToken.None);
                    Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                    await using (open.Stream)
                    {
                        using var ms = new MemoryStream();
                        await open.Stream!.CopyToAsync(ms);
                        Assert.Equal(payload, ms.ToArray());
                    }
                }
            }
            finally
            {
                TryDelete(root);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies store cold publish updates SQLite location.
        /// </summary>
        [Fact]
        public async Task Store_ColdPublish_UpdatesSqliteLocation()
        {
            var root = Path.Join(Path.GetTempPath(), "sqlite-cold-" + Guid.NewGuid().ToString("N"));
            var jbod = Path.Join(Path.GetTempPath(), "sqlite-jbod-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "sqlite-cold-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(jbod);
            Directory.CreateDirectory(indexDir);
            try
            {
                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = root,
                        SegmentCapacityBytes = 64 * 1024,
                        LogicalMaxBytes = 32 * 1024,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: index);
                await store.OpenAsync();

                var payload = new byte[8 * 1024];
                payload.AsSpan().Fill(0x22);
                HashedMessageId? first = null;
                for (var i = 0; i < 4; i++)
                {
                    var mid = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes("<cold-" + i + "@example>"));
                    first ??= mid;
                    await using var input = new MemoryStream(payload);
                    Assert.Equal(
                        HotArticlePublishStatus.Published,
                        (await store.PublishAsync(mid, input, payload.Length, CancellationToken.None)).Status);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
                Assert.True(store.TryClaimOldestHotSegmentForMigration(out var victim));
                var coldPath = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
                Directory.CreateDirectory(Path.GetDirectoryName(coldPath)!);
                File.Copy(victim.Path, coldPath);
                store.PublishColdSegmentLocation(victim, coldPath, "jbod-0000");

                Assert.True(index.TryGetSegment(victim.SegmentId, out var seg));
                Assert.Equal(IndexedStorageTier.Cold, seg.Tier);
                Assert.Equal("jbod-0000", seg.StorageVolumeId);
                Assert.True(index.TryGetArticle(first!.Value, out var art));
                Assert.Equal(victim.SegmentId, art.SegmentId);

                await store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None);
                Assert.True(index.TryGetSegment(victim.SegmentId, out seg));
                Assert.Equal(IndexedStorageTier.Cold, seg.Tier);
            }
            finally
            {
                TryDelete(root);
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies store hot eviction cascades SQLite after delete.
        /// </summary>
        [Fact]
        public async Task Store_HotEviction_CascadesSqliteAfterDelete()
        {
            var root = Path.Join(Path.GetTempPath(), "sqlite-evict-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "sqlite-evict-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(indexDir);
            try
            {
                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = root,
                        SegmentCapacityBytes = 64 * 1024,
                        LogicalMaxBytes = 40 * 1024,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: index);
                await store.OpenAsync();

                var payload = new byte[8 * 1024];
                payload.AsSpan().Fill(0x33);
                var ids = new List<HashedMessageId>();
                for (var i = 0; i < 8; i++)
                {
                    var mid = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes("<ev-" + i + "@example>"));
                    ids.Add(mid);
                    await using var input = new MemoryStream(payload);
                    Assert.Equal(
                        HotArticlePublishStatus.Published,
                        (await store.PublishAsync(mid, input, payload.Length, CancellationToken.None)).Status);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
                await store.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(10));

                foreach (var s in index.ListAllSegments())
                {
                    if (s.State != IndexedSegmentState.Published || s.Tier != IndexedStorageTier.Hot)
                    {
                        continue;
                    }

                    if (index.ListArticlesForSegment(s.SegmentId).Count == 0)
                    {
                        continue;
                    }

                    var path = Path.Join(root, s.RelativePath.Replace('/', Path.DirectorySeparatorChar));
                    Assert.True(File.Exists(path), "Published hot segment missing file: " + path);
                }

                // Evicted articles must not resolve.
                var anyMissing = false;
                using var loopEnumerator78 = (ids).GetEnumerator();
                while (loopEnumerator78.MoveNext())
                {
                    var mid = loopEnumerator78.Current;
                    if (!index.TryGetArticle(mid, out _))
                    {
                        anyMissing = true;
                        var open = await store.OpenReadAsync(mid, CancellationToken.None);
                        Assert.Equal(HotArticleOpenStatus.NotFound, open.Status);
                    }
                }

                Assert.True(anyMissing);
            }
            finally
            {
                TryDelete(root);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Creates a StorageSqliteIndex bound to the given directory for the test.
        /// </summary>
        /// <param name="directory">Directory that holds the temporary index or inventory.</param>
        /// <param name="db">The db argument.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        private static StorageSqliteIndex CreateIndex(string directory, string fileName = "ArticlesDB.sqlite") =>
            new(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(directory, fileName));

        /// <summary>
        /// Creates and opens a temporary SQLite index harness.
        /// </summary>
        /// <returns>Completed task producing the helper result for the scenario.</returns>
        private static async Task<TempDb> OpenTempAsync()
        {
            var dir = Path.Join(Path.GetTempPath(), "sqlite-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            var index = CreateIndex(dir);
            await index.OpenAsync();
            return new TempDb(dir, "ArticlesDB.sqlite", index);
        }

        /// <summary>
        /// Opens a SQLite index harness at the given directory and file name.
        /// </summary>
        /// <param name="directory">Directory that holds the temporary index or inventory.</param>
        /// <param name="fileName">SQLite database file name.</param>
        /// <returns>Completed task producing the helper result for the scenario.</returns>
        private static async Task<TempDb> OpenAtAsync(string directory, string fileName)
        {
            var index = CreateIndex(directory, fileName);
            await index.OpenAsync();
            return new TempDb(directory, fileName, index);
        }

        /// <summary>
        /// Best-effort recursive delete that swallows cleanup failures.
        /// </summary>
        /// <param name="path">Filesystem path under test.</param>
        private static void TryDelete(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }

        /// <summary>
        /// Temporary SQLite index harness that deletes its directory on dispose.
        /// </summary>
        /// <param name="directory">Directory that holds the temporary index or inventory.</param>
        /// <param name="fileName">SQLite database file name.</param>
        /// <param name="index">Opened SQLite article index for the scenario.</param>
        private sealed class TempDb(string directory, string fileName, StorageSqliteIndex index) : IAsyncDisposable
        {
            /// <summary>
            /// Exposes Directory for test assertions and scripting.
            /// </summary>
            public string Directory { get; } = directory;

            /// <summary>
            /// Exposes FileName for test assertions and scripting.
            /// </summary>
            public string FileName { get; } = fileName;

            /// <summary>
            /// Exposes Index for test assertions and scripting.
            /// </summary>
            public StorageSqliteIndex Index { get; } = index;

            /// <summary>
            /// Releases owned resources and deletes temporary directories when configured.
            /// </summary>
            public async ValueTask DisposeAsync()
            {
                await Index.DisposeAsync().ConfigureAwait(false);
                TryDelete(Directory);
            }
        }
    }
}
