namespace VectorNNTPD.OverviewDbService.Log
{
    /// <summary>
    /// Cross-process exclusive writer lock for one partition or log directory.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The lock is an operating-system exclusive open of a stable <see cref="FileName"/> file.
    /// The file is created if absent and is never deleted by this type. Deleting and recreating
    /// the file can produce a new inode on Unix, which would allow a second process to lock the
    /// replacement while the original holder still owns the unlinked inode.
    /// </para>
    /// <para>
    /// On Windows the exclusive open is a mandatory share-mode denial. On Linux, .NET maps
    /// <see cref="FileShare.None"/> to an exclusive <c>flock</c>. The lock is released when the
    /// handle is closed, including process termination. It is not a timeout lease and it is not
    /// tied to <c>OverviewDb:ServerId</c>.
    /// </para>
    /// <para>
    /// Partition directories are assumed to live on a local filesystem that honours these locks.
    /// Network filesystems that ignore mandatory sharing or <c>flock</c> are outside this contract.
    /// </para>
    /// </remarks>
    internal sealed class ExclusiveWriterLock : IDisposable
    {
        /// <summary>Stable lock file name held for the writer lifetime.</summary>
        internal const string FileName = "writer.ovlk";

        private readonly string _path;
        private FileStream? _stream;

        private ExclusiveWriterLock(string path, FileStream stream)
        {
            _path = path;
            _stream = stream;
        }

        /// <summary>Gets the lock file path.</summary>
        internal string PathName => _path;

        /// <summary>
        /// Creates the directory if needed and acquires exclusive writer ownership.
        /// </summary>
        /// <param name="directory">Partition or log directory.</param>
        /// <returns>The held lock. The caller must dispose it to release ownership.</returns>
        /// <exception cref="IOException">
        /// Thrown when exclusive ownership cannot be established. The caller must fail closed and
        /// must not recover or modify partition state.
        /// </exception>
        internal static ExclusiveWriterLock Acquire(string directory)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(directory);
            Directory.CreateDirectory(directory);
            var path = Path.Combine(directory, FileName);
            try
            {
                var stream = new FileStream(
                    path,
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    bufferSize: 1,
                    FileOptions.None);
                return new ExclusiveWriterLock(path, stream);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                throw new IOException(
                    "Exclusive writer ownership could not be established for '" + path + "'.",
                    ex);
            }
        }

        /// <summary>
        /// Fails closed when this process no longer holds the lock handle.
        /// </summary>
        /// <exception cref="IOException">Thrown when the lock handle is closed.</exception>
        internal void ThrowIfNotHeld()
        {
            var stream = _stream;
            if (stream is null || !stream.CanWrite)
            {
                throw new IOException("Exclusive writer ownership is no longer held for '" + _path + "'.");
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            var stream = _stream;
            _stream = null;
            stream?.Dispose();
        }
    }
}
