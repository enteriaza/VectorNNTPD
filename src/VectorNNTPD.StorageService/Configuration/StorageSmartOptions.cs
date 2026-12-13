namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Native SMART monitoring options under section <see cref="SectionName"/>.
    /// </summary>
    /// <remarks>
    /// Bound from base <c>VectorNNTPD.StorageService.json</c> as <c>StorageServer:MetadataDb</c>.
    /// Observation history persists in <c>{StorageServer:DbDir}/StorageMetadataDB.sqlite</c>.
    /// </remarks>
    public sealed class StorageSmartOptions
    {
        /// <summary>JSON / options section path bound by the host.</summary>
        public const string SectionName = "StorageServer:MetadataDb";

        /// <summary>Default device poll interval (5 minutes).</summary>
        public static readonly TimeSpan DefaultMonitoringInterval = TimeSpan.FromMinutes(5);

        /// <summary>Default per-device collection timeout (15 seconds).</summary>
        public static readonly TimeSpan DefaultDeviceCollectionTimeout = TimeSpan.FromSeconds(15);

        /// <summary>
        /// When <see langword="false"/>, the SMART service starts but performs no collections.
        /// </summary>
        /// <value>Default <see langword="true"/>.</value>
        public bool Enabled { get; set; } = true;

        /// <summary>Interval between device poll cycles.</summary>
        /// <value>Default <see cref="DefaultMonitoringInterval"/>.</value>
        public TimeSpan MonitoringInterval { get; set; } = DefaultMonitoringInterval;

        /// <summary>Per-device collection timeout within a poll cycle.</summary>
        /// <value>Default <see cref="DefaultDeviceCollectionTimeout"/>.</value>
        public TimeSpan DeviceCollectionTimeout { get; set; } = DefaultDeviceCollectionTimeout;

        /// <summary>Maximum concurrent device collections within a poll cycle.</summary>
        /// <value>Default 2.</value>
        public int MaxConcurrentCollections { get; set; } = 2;

        /// <summary>
        /// Minimum retained SMART history window in days, enforced independently per volume
        /// (or per device key when no volume id is present). Default 183 (~six months).
        /// </summary>
        /// <value>Default 183.</value>
        public int ObservationRetentionDays { get; set; } = 183;

        /// <summary>Temperature warning threshold (°C).</summary>
        public int WarningTemperatureCelsius { get; set; } = 50;

        /// <summary>
        /// Hysteresis margin (°C) below <see cref="WarningTemperatureCelsius"/> required before a
        /// temperature warning clears. Entry remains at the warning threshold; critical entry is
        /// never delayed by hysteresis.
        /// </summary>
        public int TemperatureWarningHysteresisCelsius { get; set; } = 2;

        /// <summary>Temperature critical threshold (°C).</summary>
        public int CriticalTemperatureCelsius { get; set; } = 60;

        /// <summary>Initial per-device delay after the first transport/collection failure.</summary>
        public static readonly TimeSpan DefaultTransportFailureBackoffInitial = TimeSpan.FromSeconds(30);

        /// <summary>Maximum per-device transport/collection failure backoff.</summary>
        public static readonly TimeSpan DefaultTransportFailureBackoffMaximum = TimeSpan.FromMinutes(15);

        /// <summary>
        /// Initial backoff after a transport/collection failure for one physical-device history key.
        /// Doubles on consecutive failures up to <see cref="TransportFailureBackoffMaximum"/>.
        /// </summary>
        public TimeSpan TransportFailureBackoffInitial { get; set; } = DefaultTransportFailureBackoffInitial;

        /// <summary>Cap for per-device transport/collection failure backoff.</summary>
        public TimeSpan TransportFailureBackoffMaximum { get; set; } = DefaultTransportFailureBackoffMaximum;

        /// <summary>NVMe percentage-used warning threshold.</summary>
        public int NvmePercentageUsedWarning { get; set; } = 80;

        /// <summary>NVMe percentage-used critical threshold.</summary>
        public int NvmePercentageUsedCritical { get; set; } = 95;

        /// <summary>ATA reallocated-sector warning threshold (raw count).</summary>
        public ulong ReallocatedSectorWarningThreshold { get; set; } = 1;

        /// <summary>ATA pending-sector warning threshold.</summary>
        public ulong PendingSectorWarningThreshold { get; set; } = 1;

        /// <summary>ATA pending-sector critical threshold.</summary>
        public ulong PendingSectorCriticalThreshold { get; set; } = 1;

        /// <summary>ATA offline-uncorrectable warning threshold.</summary>
        public ulong OfflineUncorrectableWarningThreshold { get; set; } = 1;

        /// <summary>
        /// When true, SMART Warning (environmental/reliability soft indicators) may transition a
        /// Healthy volume to Degraded.
        /// </summary>
        public bool ApplyWarningToVolumeDegraded { get; set; } = true;

        /// <summary>
        /// When true, SMART Critical environmental conditions (temperature, wear thresholds) may
        /// transition Healthy/Recovering to Degraded. They never map to Failed.
        /// </summary>
        public bool ApplyEnvironmentalCriticalToVolumeDegraded { get; set; } = true;

        /// <summary>
        /// When true, confirmed SMART media/reliability Critical may transition a volume to Failed
        /// (excludes capacity ads). Failed is latched against automatic SMART recovery.
        /// </summary>
        public bool ApplyMediaCriticalToVolumeFailed { get; set; } = true;

        /// <summary>
        /// Legacy alias for <see cref="ApplyMediaCriticalToVolumeFailed"/>. Prefer the media-specific name.
        /// </summary>
        public bool ApplyCriticalToVolumeFailed
        {
            get => ApplyMediaCriticalToVolumeFailed;
            set => ApplyMediaCriticalToVolumeFailed = value;
        }

        /// <summary>
        /// When true, clearing a SMART-derived environmental degradation may restore Healthy when
        /// no other failure reason remains and media failure is not latched.
        /// </summary>
        public bool AllowSmartEnvironmentalRecovery { get; set; } = true;
    }
}
