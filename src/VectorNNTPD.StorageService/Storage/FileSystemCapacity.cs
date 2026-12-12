namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>One filesystem measurement for a configured storage path.</summary>
    /// <param name="Path">Configured path that was probed.</param>
    /// <param name="Available">Whether the filesystem could be measured.</param>
    /// <param name="TotalBytes">Filesystem total size when available; otherwise 0.</param>
    /// <param name="AvailableBytes">Filesystem free bytes when available; otherwise 0.</param>
    /// <param name="UsedBytes">Filesystem used bytes when available; otherwise 0.</param>
    /// <param name="VolumeKey">
    /// Stable volume identity for double-count detection (drive root / mount identity).
    /// Empty when unavailable.
    /// </param>
    /// <param name="Error">Non-secret failure reason when <paramref name="Available"/> is false.</param>
    public readonly record struct FileSystemCapacity(
        string Path,
        bool Available,
        long TotalBytes,
        long AvailableBytes,
        long UsedBytes,
        string VolumeKey,
        string? Error);

    /// <summary>Reads filesystem capacity without recursive directory scans.</summary>
    public interface IFileSystemCapacityProbe
    {
        /// <summary>Attempts to measure the volume that contains <paramref name="path"/>.</summary>
        /// <param name="path">Configured directory or file path on the volume to measure.</param>
        /// <returns>
        /// A <see cref="FileSystemCapacity"/> with <see cref="FileSystemCapacity.Available"/> true on
        /// success, or a zeroed unavailable result with a non-secret <see cref="FileSystemCapacity.Error"/>.
        /// </returns>
        FileSystemCapacity Probe(string path);
    }

    /// <summary><see cref="DriveInfo"/>-based probe for Windows and Linux.</summary>
    /// <remarks>
    /// Uses <see cref="Path.GetPathRoot(string?)"/> then <see cref="DriveInfo"/>; does not create
    /// directories and does not recurse into article content. Negative capacity reports and unreadiness
    /// map to unavailable results rather than throwing.
    /// </remarks>
    public sealed class DriveInfoFileSystemCapacityProbe : IFileSystemCapacityProbe
    {
        /// <inheritdoc />
        public FileSystemCapacity Probe(string path)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(path);
            var configured = path.Trim();
            try
            {
                var drivePath = Path.GetPathRoot(Path.GetFullPath(configured));
                if (string.IsNullOrWhiteSpace(drivePath))
                {
                    return Unavailable(configured, "Path has no filesystem root.");
                }

                var drive = new DriveInfo(drivePath);
                if (!drive.IsReady)
                {
                    return Unavailable(configured, $"Filesystem '{drive.Name}' is not ready.", drive.Name);
                }

                var total = drive.TotalSize;
                var available = drive.AvailableFreeSpace;
                if (total < 0 || available < 0)
                {
                    return Unavailable(configured, "Filesystem reported negative capacity.", drive.Name);
                }

                var used = total >= available ? total - available : 0;
                return new FileSystemCapacity(
                    configured,
                    Available: true,
                    TotalBytes: total,
                    AvailableBytes: available,
                    UsedBytes: used,
                    VolumeKey: drive.Name.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar),
                    Error: null);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
            {
                return Unavailable(configured, ex.GetType().Name + ": " + ex.Message);
            }
        }

        /// <summary>Builds an unavailable capacity result for <paramref name="path"/>.</summary>
        /// <param name="path">Configured path that failed measurement.</param>
        /// <param name="error">Non-secret failure reason.</param>
        /// <param name="volumeKey">Optional volume identity when known despite failure.</param>
        /// <returns>Zeroed unavailable <see cref="FileSystemCapacity"/>.</returns>
        private static FileSystemCapacity Unavailable(string path, string error, string? volumeKey = null) =>
            new(path, Available: false, 0, 0, 0, volumeKey ?? string.Empty, error);
    }
}
