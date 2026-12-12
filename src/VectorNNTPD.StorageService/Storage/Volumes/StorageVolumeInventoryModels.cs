using System.Text.Json.Serialization;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Authoritative on-disk inventory document (server-local; not stored only on JBOD).</summary>
    public sealed class StorageVolumeInventoryDocument
    {
        /// <summary>Manifest format version.</summary>
        public int Version { get; set; } = 1;

        /// <summary>UTC last write time.</summary>
        public DateTimeOffset UpdatedAtUtc { get; set; }

        /// <summary>Volume records.</summary>
        public List<StorageVolumeInventoryRecord> Volumes { get; set; } = [];
    }

    /// <summary>One authoritative inventory row for a logical volume.</summary>
    public sealed class StorageVolumeInventoryRecord
    {
        /// <summary>Logical volume id (<c>jbod-NNNN</c>).</summary>
        public string VolumeId { get; set; } = string.Empty;

        /// <summary>Incarnation generation; increments on explicit replacement.</summary>
        public int Generation { get; set; } = 1;

        /// <summary>Configured mount path from StorageSpool.</summary>
        public string ConfiguredPath { get; set; } = string.Empty;

        /// <summary>Expected WWN when bound.</summary>
        public string? ExpectedWwn { get; set; }

        /// <summary>Expected serial when bound.</summary>
        public string? ExpectedSerial { get; set; }

        /// <summary>Expected filesystem UUID when bound.</summary>
        public string? ExpectedFilesystemUuid { get; set; }

        /// <summary>Expected filesystem type when bound.</summary>
        public string? ExpectedFilesystemType { get; set; }

        /// <summary>Controller/failure-domain identity when known.</summary>
        public string? ControllerId { get; set; }

        /// <summary>Last persisted operational state name.</summary>
        public string LastOperationalState { get; set; } = nameof(StorageVolumeState.Unconfigured);

        /// <summary>Whether the volume was deliberately provisioned.</summary>
        public string ProvisioningState { get; set; } = "Configured";

        /// <summary>UTC when this generation was provisioned.</summary>
        public DateTimeOffset? ProvisionedAtUtc { get; set; }

        /// <summary>Auditable replacement/provisioning history (newest last).</summary>
        public List<StorageVolumeHistoryEntry> History { get; set; } = [];
    }

    /// <summary>One auditable inventory history event.</summary>
    public sealed class StorageVolumeHistoryEntry
    {
        /// <summary>UTC event time.</summary>
        public DateTimeOffset AtUtc { get; set; }

        /// <summary>Event kind (for example <c>Provisioned</c>, <c>GenerationBump</c>).</summary>
        public string Kind { get; set; } = string.Empty;

        /// <summary>Generation at the event.</summary>
        public int Generation { get; set; }

        /// <summary>Optional detail (non-secret).</summary>
        public string? Detail { get; set; }
    }

    /// <summary>
    /// Optional on-volume manifest used as additional validation (not authoritative).
    /// </summary>
    public sealed class StorageVolumeManifestDocument
    {
        /// <summary>Manifest format version.</summary>
        public int Version { get; set; } = 1;

        /// <summary>Logical volume id.</summary>
        public string VolumeId { get; set; } = string.Empty;

        /// <summary>Generation recorded on the filesystem.</summary>
        public int Generation { get; set; }

        /// <summary>Physical WWN recorded at provisioning.</summary>
        public string? Wwn { get; set; }

        /// <summary>Physical serial recorded at provisioning.</summary>
        public string? Serial { get; set; }

        /// <summary>Filesystem UUID recorded at provisioning.</summary>
        public string? FilesystemUuid { get; set; }

        /// <summary>UTC provisioning timestamp.</summary>
        public DateTimeOffset ProvisionedAtUtc { get; set; }
    }

    /// <summary>JSON serializer context helpers for inventory files.</summary>
    internal static class StorageVolumeInventoryJson
    {
        /// <summary>Shared camelCase JSON options for inventory and on-volume manifests.</summary>
        internal static readonly System.Text.Json.JsonSerializerOptions Options = new()
        {
            WriteIndented = true,
            PropertyNamingPolicy = System.Text.Json.JsonNamingPolicy.CamelCase,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
            ReadCommentHandling = System.Text.Json.JsonCommentHandling.Skip,
            AllowTrailingCommas = true,
        };
    }
}
