namespace VectorNNTPD.NumberingService.Catalogue
{
    /// <summary>
    /// Exclusive process lock for one NumberingService data directory.
    /// </summary>
    /// <remarks>
    /// The lock file is <c>allocator.lock</c> beside <c>allocator.sqlite</c>. The operating system
    /// releases the lock when the process exits, including after an abrupt termination. This lock
    /// does not fence a second host that uses a different data directory.
    /// </remarks>
    internal sealed class AllocatorProcessLock : IDisposable
    {
        /// <summary>Exclusive handle. Null after dispose.</summary>
        private FileStream? _stream;

        /// <summary>Acquires an exclusive lock on <paramref name="lockPath"/>.</summary>
        /// <param name="lockPath">Absolute path of the lock file.</param>
        /// <exception cref="ArgumentException"><paramref name="lockPath"/> is empty.</exception>
        /// <exception cref="InvalidOperationException">Another process already holds the lock, or the file cannot be opened.</exception>
        internal AllocatorProcessLock(string lockPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(lockPath);
            var directory = Path.GetDirectoryName(lockPath);
            if (!string.IsNullOrEmpty(directory))
            {
                Directory.CreateDirectory(directory);
            }

            try
            {
                _stream = new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                throw new InvalidOperationException("NumberingService ownership is held by another instance.", ex);
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            _stream?.Dispose();
            _stream = null;
        }
    }
}
