using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Resolves <see cref="StorageServerOptions.DbDir"/> and the two authoritative SQLite paths under it.
    /// </summary>
    public static class StorageDatabasePaths
    {
        /// <summary>Articles index file name under DbDir.</summary>
        public const string ArticlesDbFileName = "ArticlesDB.sqlite";

        /// <summary>Combined volume inventory + SMART history file name under DbDir.</summary>
        public const string StorageMetadataDbFileName = "StorageMetadataDB.sqlite";

        /// <summary>
        /// Resolves <paramref name="configuredDbDir"/> against <see cref="AppContext.BaseDirectory"/> when relative.
        /// </summary>
        /// <param name="configuredDbDir">Configured <see cref="StorageServerOptions.DbDir"/> value.</param>
        /// <returns>Normalized absolute directory path.</returns>
        public static string ResolveDbDir(string configuredDbDir)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(configuredDbDir);
            var trimmed = configuredDbDir.Trim();
            var rooted = Path.IsPathRooted(trimmed)
                ? trimmed
                : Path.Join(AppContext.BaseDirectory, trimmed);
            return Path.GetFullPath(rooted);
        }

        /// <summary>Creates <paramref name="dbDir"/> when missing and verifies write access.</summary>
        /// <param name="dbDir">Resolved absolute database directory.</param>
        public static void EnsureDbDirWritable(string dbDir)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(dbDir);
            Directory.CreateDirectory(dbDir);
            var probe = StorageRelativePath.CombineUnder(dbDir, ".vectornntp-dbdir-write-probe");
            try
            {
                File.WriteAllText(probe, "ok");
            }
            finally
            {
                try
                {
                    if (File.Exists(probe))
                    {
                        File.Delete(probe);
                    }
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort probe cleanup.
                }
            }
        }

        /// <summary>Absolute path of <see cref="ArticlesDbFileName"/> under <paramref name="dbDir"/>.</summary>
        public static string ArticlesDbPath(string dbDir) =>
            StorageRelativePath.CombineUnder(dbDir, ArticlesDbFileName);

        /// <summary>Absolute path of <see cref="StorageMetadataDbFileName"/> under <paramref name="dbDir"/>.</summary>
        public static string StorageMetadataDbPath(string dbDir) =>
            StorageRelativePath.CombineUnder(dbDir, StorageMetadataDbFileName);

        /// <summary>
        /// Common legacy ArticlesDB locations operators may still have after introducing DbDir.
        /// Used only for relocate-or-fail diagnostics — never opened as a silent fallback.
        /// </summary>
        /// <param name="resolvedDbDir">Resolved <see cref="StorageServerOptions.DbDir"/>; used to discover sibling legacy paths.</param>
        public static IReadOnlyList<string> LegacyArticlesDbCandidatePaths(string? resolvedDbDir = null)
        {
            var candidates = new List<string>
            {
                Path.GetFullPath(StorageRelativePath.CombineUnder(AppContext.BaseDirectory, "storage-index", "articles.db")),
                Path.GetFullPath(StorageRelativePath.CombineUnder(AppContext.BaseDirectory, "Db", "articles.db")),
            };

            if (!string.IsNullOrWhiteSpace(resolvedDbDir))
            {
                var trimmed = resolvedDbDir.TrimEnd(
                    Path.DirectorySeparatorChar,
                    Path.AltDirectorySeparatorChar);
                var parent = Path.GetDirectoryName(trimmed);
                if (!string.IsNullOrWhiteSpace(parent))
                {
                    candidates.Add(Path.GetFullPath(StorageRelativePath.CombineUnder(parent, "storage-index", "articles.db")));
                    candidates.Add(Path.GetFullPath(StorageRelativePath.CombineUnder(parent, "index", "articles.db")));
                }
            }

            var target = string.IsNullOrWhiteSpace(resolvedDbDir)
                ? null
                : ArticlesDbPath(resolvedDbDir);
            var distinct = new List<string>();
            var seen = new HashSet<string>(OperatingSystem.IsWindows()
                ? StringComparer.OrdinalIgnoreCase
                : StringComparer.Ordinal);
            foreach (var path in candidates)
            {
                if (target is not null
                    && string.Equals(
                        path,
                        target,
                        OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
                {
                    continue;
                }

                if (seen.Add(path))
                {
                    distinct.Add(path);
                }
            }

            return distinct;
        }

        /// <summary>
        /// Resolves the ArticlesDB path under <paramref name="resolvedDbDir"/>, relocating a single
        /// legacy <c>articles.db</c> (plus WAL/SHM sidecars) when the target is absent.
        /// </summary>
        /// <param name="resolvedDbDir">Resolved absolute DbDir.</param>
        /// <param name="relocatedFrom">Legacy path when a relocate occurred; otherwise null.</param>
        /// <returns>Absolute ArticlesDB path under DbDir.</returns>
        /// <exception cref="InvalidOperationException">
        /// Thrown when a legacy database exists and cannot be relocated safely (multiple candidates,
        /// target already partially present, or move failure). Never opens the legacy path in place.
        /// </exception>
        public static string ResolveArticlesDatabasePath(string resolvedDbDir, out string? relocatedFrom)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(resolvedDbDir);
            EnsureDbDirWritable(resolvedDbDir);
            var target = ArticlesDbPath(resolvedDbDir);
            relocatedFrom = null;
            if (File.Exists(target))
            {
                return target;
            }

            var legacyHits = LegacyArticlesDbCandidatePaths(resolvedDbDir)
                .Where(static p => File.Exists(p))
                .ToList();
            if (legacyHits.Count == 0)
            {
                return target;
            }

            if (legacyHits.Count > 1)
            {
                throw new InvalidOperationException(
                    "ArticlesDB target '"
                    + target
                    + "' is missing, but multiple legacy article index databases were found: "
                    + string.Join(", ", legacyHits)
                    + ". Move the authoritative database (and any -wal/-shm sidecars) to '"
                    + target
                    + "' manually, then restart. StorageService will not invent an empty ArticlesDB.");
            }

            var legacy = legacyHits[0];
            try
            {
                RelocateSqliteDatabaseFiles(legacy, target);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new InvalidOperationException(
                    "ArticlesDB target '"
                    + target
                    + "' is missing and the legacy database at '"
                    + legacy
                    + "' could not be relocated (including -wal/-shm sidecars). "
                    + "Move the files to the target path manually, then restart. "
                    + "StorageService will not invent an empty ArticlesDB. "
                    + ex.Message,
                    ex);
            }

            relocatedFrom = legacy;
            return target;
        }

        /// <summary>Moves a SQLite main database and optional <c>-wal</c>/<c>-shm</c> sidecars.</summary>
        private static void RelocateSqliteDatabaseFiles(string sourceDbPath, string targetDbPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(sourceDbPath);
            ArgumentException.ThrowIfNullOrWhiteSpace(targetDbPath);
            Directory.CreateDirectory(Path.GetDirectoryName(targetDbPath)!);
            // Microsoft.Data.Sqlite may keep pooled handles; clear before File.Move on Windows.
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            MoveIfExists(sourceDbPath, targetDbPath);
            MoveIfExists(sourceDbPath + "-wal", targetDbPath + "-wal");
            MoveIfExists(sourceDbPath + "-shm", targetDbPath + "-shm");
        }

        private static void MoveIfExists(string source, string destination)
        {
            if (!File.Exists(source))
            {
                return;
            }

            if (File.Exists(destination))
            {
                throw new IOException(
                    "Cannot relocate '" + source + "' because destination '" + destination + "' already exists.");
            }

            File.Move(source, destination);
        }
    }
}
