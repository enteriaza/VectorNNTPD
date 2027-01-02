using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>Atomic durable replacement of one sidecar file.</summary>
    /// <remarks>
    /// Locator and partition sidecars share this replacement path. A failed replace leaves the
    /// previous destination intact whenever the platform replace did not complete.
    /// </remarks>
    internal static class DurableFileStore
    {
        /// <summary>
        /// Writes <paramref name="bytes"/> to a temporary file, flushes it, replaces the destination, and flushes the directory.
        /// </summary>
        /// <param name="path">Destination path.</param>
        /// <param name="bytes">Encoded record.</param>
        /// <param name="storage">Durability primitives.</param>
        /// <exception cref="IOException">Thrown when the flushed temporary file cannot replace the destination.</exception>
        internal static void WriteAtomic(string path, byte[] bytes, IDurableStorage storage)
        {
            var directory = Path.GetDirectoryName(path) ?? throw new OverviewStoreException($"Path '{path}' has no directory.");
            Directory.CreateDirectory(directory);
            var temporary = path + ".tmp";
            using (var stream = new FileStream(temporary, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                stream.Write(bytes);
                storage.FlushFile(stream);
            }

            ReplaceDestination(temporary, path);
            storage.FlushDirectory(directory);
        }

        /// <summary>
        /// Replaces <paramref name="path"/> with the flushed temporary file.
        /// </summary>
        /// <param name="temporary">Flushed temporary sidecar path.</param>
        /// <param name="path">Destination sidecar path.</param>
        /// <remarks>
        /// Windows <see cref="File.Move(string, string, bool)"/> overwrite can fail with
        /// <see cref="UnauthorizedAccessException"/> while the destination is briefly locked.
        /// <see cref="File.Replace(string, string, string)"/> is used when the destination exists.
        /// Transient replace failures are retried a bounded number of times. A persistent failure
        /// still fails closed and does not skip the durability flush of the temporary file.
        /// </remarks>
        private static void ReplaceDestination(string temporary, string path)
        {
            const int maxAttempts = 8;
            Exception? lastFailure = null;
            for (var attempt = 1; attempt <= maxAttempts; attempt++)
            {
                try
                {
                    if (File.Exists(path))
                    {
                        File.Replace(temporary, path, destinationBackupFileName: null);
                    }
                    else
                    {
                        File.Move(temporary, path);
                    }

                    return;
                }
                catch (Exception ex) when (attempt < maxAttempts && IsTransientReplaceFailure(ex))
                {
                    lastFailure = ex;
                    Thread.Sleep(attempt);
                }
            }

            throw new IOException("Unable to replace durable sidecar '" + path + "'.", lastFailure);
        }

        /// <summary>
        /// Returns whether a sidecar replace failure may succeed on a later bounded retry.
        /// </summary>
        /// <param name="exception">Replace failure.</param>
        /// <returns><see langword="true"/> for sharing or access failures observed during Windows replace.</returns>
        private static bool IsTransientReplaceFailure(Exception exception) =>
            exception is UnauthorizedAccessException
            || exception is IOException;

        /// <summary>Reads a sidecar file, or returns null when it does not exist.</summary>
        /// <param name="path">File path.</param>
        /// <returns>File bytes, or null.</returns>
        internal static byte[]? TryRead(string path) =>
            File.Exists(path) ? File.ReadAllBytes(path) : null;

        /// <summary>Deletes a sidecar if it exists and flushes the directory.</summary>
        /// <param name="path">File path.</param>
        /// <param name="storage">Durability primitives.</param>
        internal static void DeleteIfExists(string path, IDurableStorage storage)
        {
            if (!File.Exists(path))
            {
                return;
            }

            File.Delete(path);
            var directory = Path.GetDirectoryName(path);
            if (directory is not null)
            {
                storage.FlushDirectory(directory);
            }
        }
    }
}
