namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Stable filesystem identity for a mounted volume.
    /// </summary>
    /// <remarks>
    /// A filesystem UUID identifies a filesystem, not necessarily the physical disk currently
    /// hosting it. Never treat filesystem UUID alone as proof that the expected physical disk
    /// has returned.
    /// </remarks>
    /// <param name="FilesystemUuid">UUID / volume serial equivalent when known.</param>
    /// <param name="FilesystemType">Filesystem type (for example <c>ext4</c>, <c>NTFS</c>).</param>
    /// <param name="MountPath">Configured or observed mount path.</param>
    /// <param name="IsMountPoint">
    /// Whether <paramref name="MountPath"/> is verified as a distinct mount/volume root
    /// (not an ordinary directory that could fall through to a parent filesystem).
    /// </param>
    /// <param name="TotalBytes">Filesystem total capacity when measured.</param>
    /// <param name="UsedBytes">Filesystem used capacity when measured.</param>
    /// <param name="AvailableBytes">Filesystem available capacity when measured.</param>
    /// <param name="Available">Whether the filesystem responded to measurement.</param>
    /// <param name="Error">Non-secret failure reason when unavailable.</param>
    public sealed record FilesystemIdentity(
        string? FilesystemUuid,
        string? FilesystemType,
        string MountPath,
        bool IsMountPoint,
        long TotalBytes,
        long UsedBytes,
        long AvailableBytes,
        bool Available,
        string? Error)
    {
        /// <summary>Whether a durable filesystem key is present.</summary>
        public bool HasDurableKey => !string.IsNullOrWhiteSpace(FilesystemUuid);

        /// <summary>Normalized filesystem UUID.</summary>
        public string? NormalizedUuid =>
            string.IsNullOrWhiteSpace(FilesystemUuid) ? null : FilesystemUuid.Trim().ToLowerInvariant();
    }
}
