namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>One retained SMART observation.</summary>
    public sealed class SmartObservation
    {
        /// <summary>Persisted schema version (migration gate).</summary>
        public int SchemaVersion { get; init; } = SmartPhysicalIdentity.ObservationSchemaVersion;

        /// <summary>Durable physical key (or isolated ephemeral/ambiguous key).</summary>
        public required string DeviceKey { get; init; }

        /// <summary>UTC observation time.</summary>
        public required DateTimeOffset AtUtc { get; init; }

        /// <summary>Collection status.</summary>
        public required SmartCollectionStatus CollectionStatus { get; init; }

        /// <summary>Health when snapshot present.</summary>
        public SmartHealthState? Health { get; init; }

        /// <summary>Condition category when snapshot present.</summary>
        public SmartConditionCategory? ConditionCategory { get; init; }

        /// <summary>Identity confidence at collection time.</summary>
        public SmartIdentityConfidence? IdentityConfidence { get; init; }

        /// <summary>Physical durable key captured at collection (may differ from history file key).</summary>
        public string? DurableKey { get; init; }

        /// <summary>Correlated volume id.</summary>
        public string? VolumeId { get; init; }

        /// <summary>Correlated generation.</summary>
        public int? Generation { get; init; }

        /// <summary>Temperature when known.</summary>
        public int? TemperatureCelsius { get; init; }

        /// <summary>Selected ATA raw counters for trend detection.</summary>
        public Dictionary<string, ulong>? AtaCounters { get; init; }

        /// <summary>NVMe media errors when known.</summary>
        public ulong? NvmeMediaErrors { get; init; }

        /// <summary>Whether this observation is stale relative to monitoring.</summary>
        public bool Stale { get; set; }

        /// <summary>Assessment reasons.</summary>
        public List<string> Reasons { get; init; } = [];
    }

    /// <summary>Bounded, crash-safe SMART observation history (system volume only).</summary>
    public interface ISmartObservationStore
    {
        /// <summary>Ensures the backing store is open and schema-ready before readiness.</summary>
        void EnsureReady();

        /// <summary>Appends an observation and trims retention.</summary>
        void Append(SmartObservation observation);

        /// <summary>Latest successful snapshot observation for a device key.</summary>
        SmartObservation? GetLatestSuccessful(string deviceKey);

        /// <summary>
        /// Latest successful observation matching optional volume generation (replacement isolation).
        /// </summary>
        SmartObservation? GetLatestSuccessful(
            string deviceKey,
            string? volumeId,
            int? generation);

        /// <summary>All observations for a device key (newest last).</summary>
        IReadOnlyList<SmartObservation> GetHistory(string deviceKey);

        /// <summary>Marks prior observations stale for a device.</summary>
        void MarkStale(string deviceKey);
    }
}
