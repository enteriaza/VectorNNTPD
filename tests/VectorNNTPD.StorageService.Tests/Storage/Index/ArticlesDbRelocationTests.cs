using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Tests.Storage.Index
{
    /// <summary>Regresses ArticlesDB relocation under DbDir without .hsg rebuild.</summary>
    public sealed class ArticlesDbRelocationTests
    {
        /// <summary>
        /// Existing legacy articles.db contents survive automatic relocate to ArticlesDB.sqlite.
        /// </summary>
        [Fact]
        public async Task Existing_database_contents_survive_relocation()
        {
            var root = Path.Join(Path.GetTempPath(), "articles-reloc-" + Guid.NewGuid().ToString("N"));
            var legacyDir = Path.Join(root, "storage-index");
            var dbDir = Path.Join(root, "Db");
            Directory.CreateDirectory(legacyDir);
            Directory.CreateDirectory(dbDir);
            var legacyPath = Path.Join(legacyDir, "articles.db");
            try
            {
                await using (var seed = new StorageSqliteIndex(
                    Options.Create(new StorageIndexOptions { Enabled = true }),
                    legacyPath))
                {
                    await seed.OpenAsync();
                    Assert.True(File.Exists(legacyPath));
                }

                Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
                var target = StorageDatabasePaths.ResolveArticlesDatabasePath(dbDir, out var relocatedFrom);
                Assert.Equal(legacyPath, relocatedFrom);
                Assert.Equal(StorageDatabasePaths.ArticlesDbPath(dbDir), target);
                Assert.True(File.Exists(target));
                Assert.False(File.Exists(legacyPath));

                await using var index = new StorageSqliteIndex(
                    Options.Create(new StorageIndexOptions { Enabled = true }),
                    target);
                await index.OpenAsync();
                Assert.Equal(target, index.DatabasePath);
                Assert.True(index.IsOpen);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Opening ArticlesDB under DbDir does not scan or require .hsg files.
        /// </summary>
        [Fact]
        public async Task Open_does_not_require_hsg_scan()
        {
            var dbDir = Path.Join(Path.GetTempPath(), "articles-noscan-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dbDir);
            try
            {
                var path = StorageDatabasePaths.ArticlesDbPath(dbDir);
                await using var index = new StorageSqliteIndex(
                    Options.Create(new StorageIndexOptions { Enabled = true }),
                    path);
                await index.OpenAsync();
                Assert.True(index.IsOpen);
                Assert.Equal(path, index.DatabasePath);
                Assert.Empty(Directory.GetFiles(dbDir, "*.hsg", SearchOption.AllDirectories));
            }
            finally
            {
                TryDelete(dbDir);
            }
        }

        /// <summary>
        /// Multiple legacy ArticlesDB candidates with missing target fail closed (no empty invent).
        /// </summary>
        [Fact]
        public void Multiple_legacy_candidates_fail_closed()
        {
            var root = Path.Join(Path.GetTempPath(), "articles-multi-" + Guid.NewGuid().ToString("N"));
            var dbDir = Path.Join(root, "Db");
            var a = Path.Join(root, "storage-index");
            var b = Path.Join(root, "index");
            Directory.CreateDirectory(dbDir);
            Directory.CreateDirectory(a);
            Directory.CreateDirectory(b);
            File.WriteAllBytes(Path.Join(a, "articles.db"), [1, 2, 3]);
            File.WriteAllBytes(Path.Join(b, "articles.db"), [4, 5, 6]);
            try
            {
                var ex = Assert.Throws<InvalidOperationException>(() =>
                    StorageDatabasePaths.ResolveArticlesDatabasePath(dbDir, out _));
                Assert.Contains("multiple legacy", ex.Message, StringComparison.OrdinalIgnoreCase);
                Assert.False(File.Exists(StorageDatabasePaths.ArticlesDbPath(dbDir)));
            }
            finally
            {
                TryDelete(root);
            }
        }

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
    }
}
