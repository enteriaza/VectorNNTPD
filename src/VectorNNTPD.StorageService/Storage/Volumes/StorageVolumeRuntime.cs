namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Runtime view of one logical volume (inventory + live discovery/validation).</summary>
    public sealed class StorageVolumeRuntime
    {
        /// <summary>Serializes mutable runtime fields.</summary>
        private readonly Lock _sync = new();
        /// <summary>Current operational state (restart demotes Healthy/Recovering/Degraded to Discovering).</summary>
        private StorageVolumeState _state;
        /// <summary>Last observed physical identity.</summary>
        private PhysicalDeviceIdentity _physical = PhysicalDeviceIdentity.Unknown;
        /// <summary>Last observed filesystem identity.</summary>
        private FilesystemIdentity? _filesystem;
        /// <summary>Last classified failure kind.</summary>
        private StorageVolumeFailureKind _failureKind;
        /// <summary>Non-secret last failure detail.</summary>
        private string? _failureDetail;
        /// <summary>Consecutive transient failures for threshold transitions.</summary>
        private int _consecutiveTransientFailures;
        /// <summary>UTC of last state change.</summary>
        private DateTimeOffset _lastStateChangeUtc;
        /// <summary>UTC of last successful validation clear.</summary>
        private DateTimeOffset _lastValidatedUtc;
        /// <summary>UTC of last discovery observation update.</summary>
        private DateTimeOffset _lastDiscoveryUtc;
        /// <summary>SMART environmental ownership flag; blocks Healthy until SMART recovery.</summary>
        private bool _smartDerivedDegradation;
        /// <summary>Latched SMART media failure; cleared only by generation bump.</summary>
        private bool _smartMediaFailureLatched;

        /// <summary>Creates a runtime entry from an inventory record.</summary>
        public StorageVolumeRuntime(StorageVolumeInventoryRecord record, DateTimeOffset utcNow)
        {
            ArgumentNullException.ThrowIfNull(record);
            VolumeId = new StorageVolumeId(record.VolumeId);
            Generation = record.Generation <= 0 ? 1 : record.Generation;
            ConfiguredPath = record.ConfiguredPath.Trim();
            ExpectedWwn = Normalize(record.ExpectedWwn);
            ExpectedSerial = Normalize(record.ExpectedSerial);
            ExpectedFilesystemUuid = Normalize(record.ExpectedFilesystemUuid);
            ExpectedFilesystemType = record.ExpectedFilesystemType?.Trim();
            ControllerId = Normalize(record.ControllerId);
            _state = Enum.TryParse(record.LastOperationalState, ignoreCase: true, out StorageVolumeState parsed)
                ? parsed
                : StorageVolumeState.Unconfigured;
            // Restart must not inherit Healthy without revalidation.
            if (_state is StorageVolumeState.Healthy or StorageVolumeState.Recovering or StorageVolumeState.Degraded
                or StorageVolumeState.Present or StorageVolumeState.Validating)
            {
                _state = StorageVolumeState.Discovering;
            }

            _lastStateChangeUtc = utcNow;
        }

        /// <summary>Logical volume id.</summary>
        public StorageVolumeId VolumeId { get; }

        /// <summary>Current generation.</summary>
        public int Generation { get; private set; }

        /// <summary>Configured mount path.</summary>
        public string ConfiguredPath { get; private set; }

        /// <summary>Expected WWN.</summary>
        public string? ExpectedWwn { get; private set; }

        /// <summary>Expected serial.</summary>
        public string? ExpectedSerial { get; private set; }

        /// <summary>Expected filesystem UUID.</summary>
        public string? ExpectedFilesystemUuid { get; private set; }

        /// <summary>Expected filesystem type.</summary>
        public string? ExpectedFilesystemType { get; private set; }

        /// <summary>Controller/failure-domain id.</summary>
        public string? ControllerId { get; private set; }

        /// <summary>Current operational state.</summary>
        public StorageVolumeState State
        {
            get
            {
                lock (_sync)
                {
                    return _state;
                }
            }
        }

        /// <summary>Last observed physical identity.</summary>
        public PhysicalDeviceIdentity Physical
        {
            get
            {
                lock (_sync)
                {
                    return _physical;
                }
            }
        }

        /// <summary>Last observed filesystem identity.</summary>
        public FilesystemIdentity? Filesystem
        {
            get
            {
                lock (_sync)
                {
                    return _filesystem;
                }
            }
        }

        /// <summary>Last classified failure.</summary>
        public StorageVolumeFailureKind FailureKind
        {
            get
            {
                lock (_sync)
                {
                    return _failureKind;
                }
            }
        }

        /// <summary>Non-secret failure detail.</summary>
        public string? FailureDetail
        {
            get
            {
                lock (_sync)
                {
                    return _failureDetail;
                }
            }
        }

        /// <summary>Consecutive transient failure count for circuit-breaker policy.</summary>
        public int ConsecutiveTransientFailures
        {
            get
            {
                lock (_sync)
                {
                    return _consecutiveTransientFailures;
                }
            }
        }

        /// <summary>
        /// True when the current Degraded state (or pending clear) was contributed by SMART
        /// environmental policy. Independent of other subsystem failure kinds.
        /// </summary>
        public bool SmartDerivedDegradation
        {
            get
            {
                lock (_sync)
                {
                    return _smartDerivedDegradation;
                }
            }
        }

        /// <summary>
        /// True after a confirmed SMART media/reliability Critical. Blocks automatic return to
        /// Healthy until an explicit generation bump (replacement).
        /// </summary>
        public bool SmartMediaFailureLatched
        {
            get
            {
                lock (_sync)
                {
                    return _smartMediaFailureLatched;
                }
            }
        }

        /// <summary>UTC of last state change.</summary>
        public DateTimeOffset LastStateChangeUtc
        {
            get
            {
                lock (_sync)
                {
                    return _lastStateChangeUtc;
                }
            }
        }

        /// <summary>UTC of last successful validation.</summary>
        public DateTimeOffset LastValidatedUtc
        {
            get
            {
                lock (_sync)
                {
                    return _lastValidatedUtc;
                }
            }
        }

        /// <summary>Attempts a state transition; returns false when invalid.</summary>
        public bool TryTransition(StorageVolumeState to, DateTimeOffset utcNow, string? detail = null)
        {
            lock (_sync)
            {
                // Confirmed media failure cannot return to Healthy without replacement (generation bump).
                if (to == StorageVolumeState.Healthy && _smartMediaFailureLatched)
                {
                    return false;
                }

                // SMART environmental degradation clears only via SmartVolumeHealthPolicy after a
                // Healthy SMART observation — mount validation must not promote past it.
                if (to == StorageVolumeState.Healthy && _smartDerivedDegradation)
                {
                    return false;
                }

                if (!StorageVolumeStateMachine.CanTransition(_state, to))
                {
                    return false;
                }

                if (_state != to)
                {
                    _state = to;
                    _lastStateChangeUtc = utcNow;
                    if (!string.IsNullOrWhiteSpace(detail))
                    {
                        _failureDetail = detail;
                    }
                }

                return true;
            }
        }

        /// <summary>Applies a classified failure and optional state transition.</summary>
        public void ReportFailure(
            StorageVolumeFailureKind kind,
            string detail,
            StorageVolumeState? targetState,
            DateTimeOffset utcNow,
            bool transient)
        {
            lock (_sync)
            {
                _failureKind = kind;
                _failureDetail = detail;
                if (kind is not StorageVolumeFailureKind.SmartEnvironmental
                    and not StorageVolumeFailureKind.SmartMediaFailure)
                {
                    // Another subsystem owns the failure reason; drop SMART environmental ownership.
                    _smartDerivedDegradation = false;
                }

                if (transient)
                {
                    _consecutiveTransientFailures++;
                }
                else
                {
                    _consecutiveTransientFailures = 0;
                }

                if (targetState is { } to && StorageVolumeStateMachine.CanTransition(_state, to))
                {
                    if (to == StorageVolumeState.Healthy
                        && (_smartMediaFailureLatched || _smartDerivedDegradation))
                    {
                        return;
                    }

                    _state = to;
                    _lastStateChangeUtc = utcNow;
                }
            }
        }

        /// <summary>Clears transient failure counters after successful validation.</summary>
        public void ClearTransientFailures(DateTimeOffset utcNow)
        {
            lock (_sync)
            {
                _consecutiveTransientFailures = 0;
                _lastValidatedUtc = utcNow;
                if (_smartMediaFailureLatched)
                {
                    _failureKind = StorageVolumeFailureKind.SmartMediaFailure;
                    return;
                }

                if (_smartDerivedDegradation)
                {
                    _failureKind = StorageVolumeFailureKind.SmartEnvironmental;
                    return;
                }

                _failureKind = StorageVolumeFailureKind.None;
                _failureDetail = null;
            }
        }

        /// <summary>Records SMART environmental degradation ownership.</summary>
        public void SetSmartEnvironmentalDegradation(DateTimeOffset utcNow, string detail)
        {
            lock (_sync)
            {
                _smartDerivedDegradation = true;
                _failureKind = StorageVolumeFailureKind.SmartEnvironmental;
                _failureDetail = detail;
                _ = utcNow;
            }
        }

        /// <summary>Latches confirmed SMART media failure (cleared only by generation bump).</summary>
        public void LatchSmartMediaFailure(DateTimeOffset utcNow, string detail)
        {
            lock (_sync)
            {
                _smartMediaFailureLatched = true;
                _smartDerivedDegradation = false;
                _failureKind = StorageVolumeFailureKind.SmartMediaFailure;
                _failureDetail = detail;
                _ = utcNow;
            }
        }

        /// <summary>Clears SMART environmental ownership after recovery.</summary>
        public void ClearSmartEnvironmentalDegradation(DateTimeOffset utcNow)
        {
            lock (_sync)
            {
                _smartDerivedDegradation = false;
                if (_failureKind == StorageVolumeFailureKind.SmartEnvironmental)
                {
                    _failureKind = StorageVolumeFailureKind.None;
                    _failureDetail = null;
                }

                _ = utcNow;
            }
        }

        /// <summary>
        /// Drops the SMART environmental flag without changing volume state (unrelated failure remains).
        /// </summary>
        public void ClearSmartEnvironmentalFlagOnly()
        {
            lock (_sync)
            {
                _smartDerivedDegradation = false;
            }
        }

        /// <summary>Updates live discovery observations.</summary>
        public void UpdateDiscovery(
            PhysicalDeviceIdentity physical,
            FilesystemIdentity? filesystem,
            string? controllerId,
            DateTimeOffset utcNow)
        {
            ArgumentNullException.ThrowIfNull(physical);
            lock (_sync)
            {
                _physical = physical;
                _filesystem = filesystem;
                if (!string.IsNullOrWhiteSpace(controllerId))
                {
                    ControllerId = Normalize(controllerId);
                }

                _lastDiscoveryUtc = utcNow;
            }
        }

        /// <summary>Binds expected identities after successful first validation or provisioning.</summary>
        public void BindExpectedIdentities(
            string? wwn,
            string? serial,
            string? filesystemUuid,
            string? filesystemType,
            string? controllerId)
        {
            lock (_sync)
            {
                ExpectedWwn ??= Normalize(wwn);
                ExpectedSerial ??= Normalize(serial);
                ExpectedFilesystemUuid ??= Normalize(filesystemUuid);
                ExpectedFilesystemType ??= filesystemType?.Trim();
                ControllerId ??= Normalize(controllerId);
            }
        }

        /// <summary>Explicit generation bump for replacement provisioning.</summary>
        public void BumpGeneration(int newGeneration, string configuredPath)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(newGeneration, Generation + 1);
            lock (_sync)
            {
                Generation = newGeneration;
                ConfiguredPath = configuredPath.Trim();
                ExpectedWwn = null;
                ExpectedSerial = null;
                ExpectedFilesystemUuid = null;
                ExpectedFilesystemType = null;
                _physical = PhysicalDeviceIdentity.Unknown;
                _filesystem = null;
                _consecutiveTransientFailures = 0;
                _smartDerivedDegradation = false;
                _smartMediaFailureLatched = false;
                if (_failureKind is StorageVolumeFailureKind.SmartEnvironmental
                    or StorageVolumeFailureKind.SmartMediaFailure)
                {
                    _failureKind = StorageVolumeFailureKind.None;
                    _failureDetail = null;
                }
            }
        }

        /// <summary>Projects inventory fields for persistence.</summary>
        public StorageVolumeInventoryRecord ToInventoryRecord()
        {
            lock (_sync)
            {
                return new StorageVolumeInventoryRecord
                {
                    VolumeId = VolumeId.Value,
                    Generation = Generation,
                    ConfiguredPath = ConfiguredPath,
                    ExpectedWwn = ExpectedWwn,
                    ExpectedSerial = ExpectedSerial,
                    ExpectedFilesystemUuid = ExpectedFilesystemUuid,
                    ExpectedFilesystemType = ExpectedFilesystemType,
                    ControllerId = ControllerId,
                    LastOperationalState = _state.ToString(),
                    ProvisioningState = _state is StorageVolumeState.Provisioning
                        ? "Provisioning"
                        : ExpectedWwn is not null || ExpectedFilesystemUuid is not null
                            ? "Bound"
                            : "Configured",
                };
            }
        }

        /// <summary>Snapshot used by capacity aggregation.</summary>
        public JbodSpoolCapacityStatus ToCapacityStatus()
        {
            lock (_sync)
            {
                var fs = _filesystem;
                var include = StorageVolumeStateMachine.ContributesToAdvertisedCapacity(_state)
                    && fs is { Available: true };
                if (!include || fs is null)
                {
                    return new JbodSpoolCapacityStatus(
                        ConfiguredPath,
                        Available: false,
                        0,
                        0,
                        0,
                        VolumeKey: VolumeId.Value,
                        IncludedInAggregate: false,
                        Error: _failureDetail ?? _state.ToString());
                }

                var volumeKey = fs.NormalizedUuid ?? _physical.DurableKey ?? VolumeId.Value;
                return new JbodSpoolCapacityStatus(
                    ConfiguredPath,
                    Available: true,
                    fs.TotalBytes,
                    fs.UsedBytes,
                    fs.AvailableBytes,
                    volumeKey,
                    IncludedInAggregate: true,
                    Error: null);
            }
        }

        /// <summary>Trims and lowercases identity strings; empty becomes null.</summary>
        /// <param name="value">Raw identity text.</param>
        /// <returns>Normalized text, or null when blank.</returns>
        private static string? Normalize(string? value) =>
            string.IsNullOrWhiteSpace(value) ? null : value.Trim().ToLowerInvariant();
    }
}
