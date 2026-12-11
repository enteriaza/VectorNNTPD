namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Classified failure cause for a volume or controller.</summary>
    public enum StorageVolumeFailureKind
    {
        /// <summary>No failure classified.</summary>
        None = 0,

        /// <summary>Expected device is not present.</summary>
        DeviceMissing = 1,

        /// <summary>Device temporarily unavailable (transient).</summary>
        DeviceTemporarilyUnavailable = 2,

        /// <summary>Controller/HBA reset affecting a failure domain.</summary>
        ControllerReset = 3,

        /// <summary>Filesystem not available for measurement.</summary>
        FilesystemUnavailable = 4,

        /// <summary>Configured path is not the expected mount/volume root.</summary>
        MountIdentityMismatch = 5,

        /// <summary>Permission denied accessing the volume.</summary>
        PermissionFailure = 6,

        /// <summary>I/O operation timed out.</summary>
        IoTimeout = 7,

        /// <summary>I/O error reported by the OS.</summary>
        IoError = 8,

        /// <summary>Filesystem corruption indication from the OS.</summary>
        FilesystemCorruptionIndication = 9,

        /// <summary>A different physical disk appeared where the expected one should be.</summary>
        UnexpectedReplacement = 10,

        /// <summary>Conflicting durable identities observed.</summary>
        IdentityConflict = 11,

        /// <summary>On-disk volume manifest does not match authoritative inventory.</summary>
        ManifestMismatch = 12,

        /// <summary>Physical identity mismatch versus inventory.</summary>
        PhysicalIdentityMismatch = 13,

        /// <summary>Filesystem UUID mismatch versus inventory.</summary>
        FilesystemIdentityMismatch = 14,

        /// <summary>SMART-derived environmental or operational warning (recoverable).</summary>
        SmartEnvironmental = 15,

        /// <summary>SMART-confirmed media/reliability failure (latched until replacement).</summary>
        SmartMediaFailure = 16,
    }
}
