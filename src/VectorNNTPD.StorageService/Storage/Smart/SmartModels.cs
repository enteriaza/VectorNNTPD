using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Storage protocol for SMART collection.</summary>
    public enum SmartDeviceProtocol
    {
        /// <summary>Unknown or unsupported.</summary>
        Unknown = 0,

        /// <summary>ATA/SATA SMART.</summary>
        Ata = 1,

        /// <summary>NVMe SMART / Health Information Log.</summary>
        Nvme = 2,
    }

    /// <summary>Assessed SMART health (distinct from volume state machine).</summary>
    public enum SmartHealthState
    {
        /// <summary>No successful assessment yet, or assessment inconclusive.</summary>
        Unknown = 0,

        /// <summary>No critical/warning conditions from a successful collection.</summary>
        Healthy = 1,

        /// <summary>Degraded reliability indicators without confirmed failure.</summary>
        Warning = 2,

        /// <summary>Device-reported or threshold-critical failure.</summary>
        Critical = 3,

        /// <summary>SMART is unsupported or permanently unavailable on this path.</summary>
        Unavailable = 4,
    }

    /// <summary>Outcome of a collection attempt (independent of health).</summary>
    public enum SmartCollectionStatus
    {
        /// <summary>Collection succeeded and produced a parseable snapshot.</summary>
        Succeeded = 0,

        /// <summary>Device does not support SMART / health logs.</summary>
        Unsupported = 1,

        /// <summary>Permission denied opening or commanding the device.</summary>
        PermissionDenied = 2,

        /// <summary>Device path disappeared.</summary>
        DeviceNotPresent = 3,

        /// <summary>Device busy; retry later.</summary>
        DeviceBusy = 4,

        /// <summary>Controller/driver does not support pass-through.</summary>
        PassThroughUnsupported = 5,

        /// <summary>Command rejected as unsupported.</summary>
        UnsupportedCommand = 6,

        /// <summary>Transport/I/O error.</summary>
        TransportError = 7,

        /// <summary>Collection timed out.</summary>
        Timeout = 8,

        /// <summary>Response malformed or checksum failed.</summary>
        MalformedResponse = 9,

        /// <summary>Cancelled.</summary>
        Cancelled = 10,

        /// <summary>Other classified failure.</summary>
        Failed = 11,
    }

    /// <summary>Physical device identity used for SMART correlation (not a volume mount path).</summary>
    /// <param name="DurableKey">Stable key (wwn:… or serial:…); null when unavailable.</param>
    /// <param name="Wwn">WWN when known.</param>
    /// <param name="SerialNumber">Serial when known.</param>
    /// <param name="Model">Model when known.</param>
    /// <param name="ControllerId">Controller/HBA identity when known.</param>
    /// <param name="DevicePath">OS transport locator only.</param>
    /// <param name="Protocol">ATA or NVMe.</param>
    /// <param name="Confidence">How trustworthy <paramref name="DurableKey"/> is for history.</param>
    public sealed record SmartDeviceIdentity(
        string? DurableKey,
        string? Wwn,
        string? SerialNumber,
        string? Model,
        string? ControllerId,
        string? DevicePath,
        SmartDeviceProtocol Protocol,
        SmartIdentityConfidence Confidence = SmartIdentityConfidence.Unavailable)
    {
        /// <summary>Builds from an existing volume physical identity.</summary>
        public static SmartDeviceIdentity FromPhysical(
            PhysicalDeviceIdentity physical,
            SmartDeviceProtocol protocol,
            SmartIdentityConfidence? confidence = null) =>
            new(
                physical.DurableKey,
                physical.Wwn,
                physical.SerialNumber,
                physical.Model,
                physical.ControllerId,
                physical.DevicePath,
                protocol,
                confidence ?? SmartPhysicalIdentity.Classify(physical));
    }

    /// <summary>One discovered SMART-capable (or attempted) physical device.</summary>
    /// <param name="Identity">Physical identity and transport locator.</param>
    /// <param name="SupportsSmart">Whether the platform believes SMART/health is exposed.</param>
    /// <param name="CorrelatedVolumeId">Matched logical volume when known.</param>
    /// <param name="CorrelatedGeneration">Matched volume generation when known.</param>
    public sealed record SmartDevice(
        SmartDeviceIdentity Identity,
        bool SupportsSmart,
        string? CorrelatedVolumeId,
        int? CorrelatedGeneration);

    /// <summary>One ATA SMART attribute observation.</summary>
    /// <param name="Id">Attribute ID (1–255).</param>
    /// <param name="Current">Normalized current value when present.</param>
    /// <param name="Worst">Normalized worst value when present.</param>
    /// <param name="Threshold">Threshold when present; null if unavailable.</param>
    /// <param name="Raw">Raw 48-bit (or vendor) value preserved as ulong.</param>
    /// <param name="Flags">Attribute flags word.</param>
    /// <param name="Name">Well-known name when recognized; otherwise null.</param>
    public sealed record SmartAttribute(
        byte Id,
        byte Current,
        byte Worst,
        byte? Threshold,
        ulong Raw,
        ushort Flags,
        string? Name);

    /// <summary>Normalized health snapshot from a successful collection.</summary>
    public sealed class SmartHealthSnapshot
    {
        /// <summary>Assessed health.</summary>
        public required SmartHealthState Health { get; init; }

        /// <summary>Protocol of this snapshot.</summary>
        public required SmartDeviceProtocol Protocol { get; init; }

        /// <summary>UTC collection time.</summary>
        public required DateTimeOffset CollectedAtUtc { get; init; }

        /// <summary>ATA attributes when protocol is ATA.</summary>
        public IReadOnlyList<SmartAttribute> AtaAttributes { get; init; } = [];

        /// <summary>ATA overall-health pass when known (SMART RETURN STATUS).</summary>
        public bool? AtaOverallHealthPassed { get; init; }

        /// <summary>NVMe critical warning byte when known.</summary>
        public byte? NvmeCriticalWarning { get; init; }

        /// <summary>NVMe composite temperature in Celsius when known.</summary>
        public int? TemperatureCelsius { get; init; }

        /// <summary>NVMe available spare percent when known.</summary>
        public byte? NvmeAvailableSpare { get; init; }

        /// <summary>NVMe available spare threshold when known.</summary>
        public byte? NvmeAvailableSpareThreshold { get; init; }

        /// <summary>NVMe percentage used when known.</summary>
        public byte? NvmePercentageUsed { get; init; }

        /// <summary>NVMe media/data integrity errors when known.</summary>
        public ulong? NvmeMediaErrors { get; init; }

        /// <summary>NVMe unsafe shutdowns when known.</summary>
        public ulong? NvmeUnsafeShutdowns { get; init; }

        /// <summary>NVMe power-on hours when known.</summary>
        public ulong? NvmePowerOnHours { get; init; }

        /// <summary>Human-readable assessment reasons (non-secret).</summary>
        public IReadOnlyList<string> Reasons { get; init; } = [];

        /// <summary>
        /// Dominant condition category for volume policy (media wins over environmental).
        /// </summary>
        public SmartConditionCategory ConditionCategory { get; init; } = SmartConditionCategory.None;

        /// <summary>True when a confirmed media/reliability Critical condition is present.</summary>
        public bool MediaFailureConfirmed { get; init; }

        /// <summary>True when an environmental Warning or Critical condition is present.</summary>
        public bool EnvironmentalCondition { get; init; }

        /// <summary>Raw page bytes retained for diagnostics (may be empty).</summary>
        public byte[] RawPage { get; init; } = [];
    }

    /// <summary>Result of one collection attempt.</summary>
    public sealed class SmartCollectionResult
    {
        /// <summary>Device identity.</summary>
        public required SmartDeviceIdentity Identity { get; init; }

        /// <summary>Collection status.</summary>
        public required SmartCollectionStatus Status { get; init; }

        /// <summary>Duration of the attempt.</summary>
        public required TimeSpan Duration { get; init; }

        /// <summary>UTC end time.</summary>
        public required DateTimeOffset CompletedAtUtc { get; init; }

        /// <summary>Snapshot when <see cref="Status"/> is Succeeded.</summary>
        public SmartHealthSnapshot? Snapshot { get; init; }

        /// <summary>Non-secret error detail.</summary>
        public string? ErrorDetail { get; init; }

        /// <summary>Correlated volume id when known.</summary>
        public string? CorrelatedVolumeId { get; init; }

        /// <summary>Correlated generation when known.</summary>
        public int? CorrelatedGeneration { get; init; }
    }
}
