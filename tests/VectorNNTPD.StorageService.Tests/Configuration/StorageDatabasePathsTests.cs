using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Tests.Configuration
{
    /// <summary>Regresses <see cref="StorageDatabasePaths"/> and <see cref="StorageServerOptions.DbDir"/> resolution.</summary>
    public sealed class StorageDatabasePathsTests
    {
        /// <summary>Default DbDir resolves under <see cref="AppContext.BaseDirectory"/>.</summary>
        [Fact]
        public void Default_DbDir_resolves_under_application_base()
        {
            var resolved = StorageDatabasePaths.ResolveDbDir(StorageServerOptions.DefaultDbDir);
            var expected = Path.GetFullPath(Path.Join(AppContext.BaseDirectory, "Db"));
            Assert.Equal(expected, resolved);
        }

        /// <summary>Relative configured DbDir resolves against application base, not the process CWD.</summary>
        [Fact]
        public void Relative_DbDir_resolves_against_application_base()
        {
            var previous = Environment.CurrentDirectory;
            var other = Path.Join(Path.GetTempPath(), "vectornntp-cwd-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(other);
            try
            {
                Environment.CurrentDirectory = other;
                var resolved = StorageDatabasePaths.ResolveDbDir("relative-db");
                Assert.Equal(
                    Path.GetFullPath(Path.Join(AppContext.BaseDirectory, "relative-db")),
                    resolved);
                Assert.DoesNotContain(
                    Path.GetFullPath(other),
                    resolved,
                    OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal);
            }
            finally
            {
                Environment.CurrentDirectory = previous;
                try
                {
                    Directory.Delete(other, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }

        /// <summary>Absolute configured DbDir is preserved (normalized).</summary>
        [Fact]
        public void Absolute_DbDir_is_preserved()
        {
            var absolute = Path.Join(Path.GetTempPath(), "vectornntp-abs-db-" + Guid.NewGuid().ToString("N"));
            var resolved = StorageDatabasePaths.ResolveDbDir(absolute);
            Assert.Equal(Path.GetFullPath(absolute), resolved);
        }

        /// <summary>Both SQLite paths use the same resolved directory.</summary>
        [Fact]
        public void Both_database_paths_use_resolved_DbDir()
        {
            var dbDir = StorageDatabasePaths.ResolveDbDir("shared-db-" + Guid.NewGuid().ToString("N"));
            var articles = StorageDatabasePaths.ArticlesDbPath(dbDir);
            var metadata = StorageDatabasePaths.StorageMetadataDbPath(dbDir);
            Assert.Equal(dbDir, Path.GetDirectoryName(articles));
            Assert.Equal(dbDir, Path.GetDirectoryName(metadata));
            Assert.Equal(StorageDatabasePaths.ArticlesDbFileName, Path.GetFileName(articles));
            Assert.Equal(StorageDatabasePaths.StorageMetadataDbFileName, Path.GetFileName(metadata));
        }

        /// <summary>Unwritable DbDir fails StorageServer validation with a clear message.</summary>
        [Fact]
        public void Invalid_DbDir_fails_validation_clearly()
        {
            var validator = new StorageServerOptionsValidator();
            var options = new StorageServerOptions
            {
                ServerId = 1,
                BindPortTls = 1191,
                DbDir = OperatingSystem.IsWindows()
                    ? @"\\?\INVALID\path\that\cannot\exist\<>|"
                    : "/proc/1/cwd/vectornntp-unwritable-db",
            };
            var result = validator.Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains("StorageServer:DbDir", result.FailureMessage, StringComparison.Ordinal);
        }
    }
}
