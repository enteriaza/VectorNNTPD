using System.Collections.Concurrent;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Controller / failure-domain health state.</summary>
    public enum StorageControllerState
    {
        /// <summary>No adverse observation.</summary>
        Healthy = 0,

        /// <summary>Some member volumes are unhealthy.</summary>
        Degraded = 1,

        /// <summary>Simultaneous multi-volume loss suggestive of controller reset.</summary>
        ResetDetected = 2,

        /// <summary>Waiting for device rediscovery after reset.</summary>
        Recovering = 3,

        /// <summary>Rediscovering member devices.</summary>
        Rediscovering = 4,

        /// <summary>Validating recovered members.</summary>
        Validating = 5,

        /// <summary>All known members validated.</summary>
        Operational = 6,

        /// <summary>Controller domain considered failed.</summary>
        Failed = 7,
    }

    /// <summary>Runtime controller / failure-domain record.</summary>
    public sealed class StorageControllerRuntime
    {
        /// <summary>Controller identity key.</summary>
        public required string ControllerId { get; init; }

        /// <summary>Current state.</summary>
        public StorageControllerState State { get; set; } = StorageControllerState.Healthy;

        /// <summary>Member volume ids.</summary>
        public HashSet<string> MemberVolumeIds { get; } = new(StringComparer.Ordinal);

        /// <summary>UTC of last state change.</summary>
        public DateTimeOffset LastChangeUtc { get; set; }
    }

    /// <summary>
    /// Tracks controller/failure-domain health and correlated multi-volume loss.
    /// </summary>
    /// <remarks>
    /// When reliable controller identity is unavailable, volumes without a controller id are
    /// isolated individually (no invented shared domain).
    /// </remarks>
    public sealed class StorageControllerMonitor
    {
        /// <summary>Controller runtimes keyed by controller id.</summary>
        private readonly ConcurrentDictionary<string, StorageControllerRuntime> _controllers =
            new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Minimum simultaneous member losses that indicate controller reset.</summary>
        private readonly int _correlatedLossThreshold;

        /// <summary>Creates a monitor.</summary>
        /// <param name="correlatedLossThreshold">
        /// Minimum simultaneously missing/suspect members that indicate a controller reset.
        /// </param>
        public StorageControllerMonitor(int correlatedLossThreshold = 2)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(correlatedLossThreshold, 2);
            _correlatedLossThreshold = correlatedLossThreshold;
        }

        /// <summary>Registers or updates a volume's controller membership.</summary>
        public void Associate(string? controllerId, StorageVolumeId volumeId)
        {
            if (string.IsNullOrWhiteSpace(controllerId))
            {
                return;
            }

            var runtime = _controllers.GetOrAdd(
                controllerId.Trim(),
                id => new StorageControllerRuntime { ControllerId = id, LastChangeUtc = DateTimeOffset.UtcNow });
            runtime.MemberVolumeIds.Add(volumeId.Value);
        }

        /// <summary>
        /// Evaluates whether correlated loss implies a controller reset for <paramref name="controllerId"/>.
        /// </summary>
        public StorageControllerState Evaluate(
            string? controllerId,
            IReadOnlyDictionary<string, StorageVolumeState> memberStates,
            DateTimeOffset utcNow)
        {
            if (string.IsNullOrWhiteSpace(controllerId))
            {
                return StorageControllerState.Healthy;
            }

            var runtime = _controllers.GetOrAdd(
                controllerId.Trim(),
                id => new StorageControllerRuntime { ControllerId = id, LastChangeUtc = utcNow });

            var missingOrSuspect = 0;
            var healthy = 0;
            foreach (var volumeId in runtime.MemberVolumeIds)
            {
                if (!memberStates.TryGetValue(volumeId, out var state))
                {
                    continue;
                }

                if (state is StorageVolumeState.Missing or StorageVolumeState.Suspect
                    or StorageVolumeState.Failed or StorageVolumeState.Recovering)
                {
                    missingOrSuspect++;
                }
                else if (state is StorageVolumeState.Healthy)
                {
                    healthy++;
                }
            }

            StorageControllerState next;
            if (missingOrSuspect >= _correlatedLossThreshold)
            {
                next = runtime.State is StorageControllerState.ResetDetected
                    or StorageControllerState.Recovering
                    or StorageControllerState.Rediscovering
                    or StorageControllerState.Validating
                    ? StorageControllerState.Rediscovering
                    : StorageControllerState.ResetDetected;
            }
            else if (missingOrSuspect > 0)
            {
                next = StorageControllerState.Degraded;
            }
            else if (healthy > 0)
            {
                next = runtime.State is StorageControllerState.Rediscovering
                    or StorageControllerState.Validating
                    or StorageControllerState.Recovering
                    or StorageControllerState.ResetDetected
                    ? StorageControllerState.Operational
                    : StorageControllerState.Healthy;
            }
            else
            {
                next = StorageControllerState.Healthy;
            }

            if (next != runtime.State)
            {
                runtime.State = next;
                runtime.LastChangeUtc = utcNow;
            }

            return runtime.State;
        }

        /// <summary>Marks a controller as recovering after reset detection.</summary>
        public void BeginRecovery(string controllerId, DateTimeOffset utcNow)
        {
            if (_controllers.TryGetValue(controllerId, out var runtime))
            {
                runtime.State = StorageControllerState.Recovering;
                runtime.LastChangeUtc = utcNow;
            }
        }

        /// <summary>Snapshot of controller states.</summary>
        public IReadOnlyList<StorageControllerRuntime> Snapshot() => _controllers.Values.ToArray();
    }
}
