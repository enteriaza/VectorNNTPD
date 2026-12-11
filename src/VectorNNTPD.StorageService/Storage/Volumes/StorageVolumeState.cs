namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Operational state of one logical JBOD volume.</summary>
    public enum StorageVolumeState
    {
        /// <summary>Configured path exists in options but inventory has not been initialized.</summary>
        Unconfigured = 0,

        /// <summary>Device/filesystem discovery is in progress.</summary>
        Discovering = 1,

        /// <summary>Expected device is not present.</summary>
        Missing = 2,

        /// <summary>A device/filesystem is present at the configured path but not yet validated.</summary>
        Present = 3,

        /// <summary>Identity and mount checks are running.</summary>
        Validating = 4,

        /// <summary>Validated and admitting I/O.</summary>
        Healthy = 5,

        /// <summary>Usable with elevated risk (transient errors); I/O may be restricted.</summary>
        Degraded = 6,

        /// <summary>Recent failures; new admission rejected pending rediscovery.</summary>
        Suspect = 7,

        /// <summary>Passed rediscovery; gradual admission restoration in progress.</summary>
        Recovering = 8,

        /// <summary>Confirmed permanent failure or identity loss requiring operator action.</summary>
        Failed = 9,

        /// <summary>Awaiting explicit replacement provisioning.</summary>
        ReplacementPending = 10,

        /// <summary>Operator-driven provisioning of a replacement disk.</summary>
        Provisioning = 11,

        /// <summary>Administratively offline; excluded from capacity and admission.</summary>
        Offline = 12,
    }

    /// <summary>Validates and applies <see cref="StorageVolumeState"/> transitions.</summary>
    public static class StorageVolumeStateMachine
    {
        /// <summary>Returns whether a transition is permitted.</summary>
        public static bool CanTransition(StorageVolumeState from, StorageVolumeState to)
        {
            if (from == to)
            {
                return true;
            }

            return (from, to) switch
            {
                (StorageVolumeState.Unconfigured, StorageVolumeState.Discovering) => true,
                (StorageVolumeState.Unconfigured, StorageVolumeState.Offline) => true,

                (StorageVolumeState.Discovering, StorageVolumeState.Present) => true,
                (StorageVolumeState.Discovering, StorageVolumeState.Missing) => true,
                (StorageVolumeState.Discovering, StorageVolumeState.Offline) => true,

                (StorageVolumeState.Present, StorageVolumeState.Validating) => true,
                (StorageVolumeState.Present, StorageVolumeState.Missing) => true,
                (StorageVolumeState.Present, StorageVolumeState.Suspect) => true,

                (StorageVolumeState.Validating, StorageVolumeState.Healthy) => true,
                (StorageVolumeState.Validating, StorageVolumeState.Degraded) => true,
                (StorageVolumeState.Validating, StorageVolumeState.Suspect) => true,
                (StorageVolumeState.Validating, StorageVolumeState.Failed) => true,
                (StorageVolumeState.Validating, StorageVolumeState.Missing) => true,
                (StorageVolumeState.Validating, StorageVolumeState.ReplacementPending) => true,

                (StorageVolumeState.Healthy, StorageVolumeState.Degraded) => true,
                (StorageVolumeState.Healthy, StorageVolumeState.Suspect) => true,
                (StorageVolumeState.Healthy, StorageVolumeState.Missing) => true,
                (StorageVolumeState.Healthy, StorageVolumeState.Failed) => true,
                (StorageVolumeState.Healthy, StorageVolumeState.Offline) => true,
                (StorageVolumeState.Healthy, StorageVolumeState.Validating) => true,

                (StorageVolumeState.Degraded, StorageVolumeState.Healthy) => true,
                (StorageVolumeState.Degraded, StorageVolumeState.Suspect) => true,
                (StorageVolumeState.Degraded, StorageVolumeState.Missing) => true,
                (StorageVolumeState.Degraded, StorageVolumeState.Failed) => true,
                (StorageVolumeState.Degraded, StorageVolumeState.Validating) => true,
                (StorageVolumeState.Degraded, StorageVolumeState.Offline) => true,

                (StorageVolumeState.Suspect, StorageVolumeState.Missing) => true,
                (StorageVolumeState.Suspect, StorageVolumeState.Failed) => true,
                (StorageVolumeState.Suspect, StorageVolumeState.Present) => true,
                (StorageVolumeState.Suspect, StorageVolumeState.Validating) => true,
                (StorageVolumeState.Suspect, StorageVolumeState.Recovering) => true,
                (StorageVolumeState.Suspect, StorageVolumeState.ReplacementPending) => true,
                (StorageVolumeState.Suspect, StorageVolumeState.Offline) => true,

                (StorageVolumeState.Missing, StorageVolumeState.Present) => true,
                (StorageVolumeState.Missing, StorageVolumeState.Discovering) => true,
                (StorageVolumeState.Missing, StorageVolumeState.Failed) => true,
                (StorageVolumeState.Missing, StorageVolumeState.ReplacementPending) => true,
                (StorageVolumeState.Missing, StorageVolumeState.Offline) => true,

                (StorageVolumeState.Recovering, StorageVolumeState.Healthy) => true,
                (StorageVolumeState.Recovering, StorageVolumeState.Degraded) => true,
                (StorageVolumeState.Recovering, StorageVolumeState.Suspect) => true,
                (StorageVolumeState.Recovering, StorageVolumeState.Missing) => true,
                (StorageVolumeState.Recovering, StorageVolumeState.Failed) => true,
                (StorageVolumeState.Recovering, StorageVolumeState.Validating) => true,

                (StorageVolumeState.Failed, StorageVolumeState.ReplacementPending) => true,
                (StorageVolumeState.Failed, StorageVolumeState.Offline) => true,
                (StorageVolumeState.Failed, StorageVolumeState.Discovering) => true,

                (StorageVolumeState.ReplacementPending, StorageVolumeState.Provisioning) => true,
                (StorageVolumeState.ReplacementPending, StorageVolumeState.Offline) => true,

                (StorageVolumeState.Provisioning, StorageVolumeState.Validating) => true,
                (StorageVolumeState.Provisioning, StorageVolumeState.Failed) => true,
                (StorageVolumeState.Provisioning, StorageVolumeState.ReplacementPending) => true,

                (StorageVolumeState.Offline, StorageVolumeState.Discovering) => true,
                (StorageVolumeState.Offline, StorageVolumeState.ReplacementPending) => true,

                _ => false,
            };
        }

        /// <summary>
        /// Transitions <paramref name="from"/> to <paramref name="to"/> or throws
        /// <see cref="InvalidOperationException"/>.
        /// </summary>
        public static StorageVolumeState Transition(StorageVolumeState from, StorageVolumeState to)
        {
            if (!CanTransition(from, to))
            {
                throw new InvalidOperationException(
                    $"Invalid volume state transition {from} → {to}.");
            }

            return to;
        }

        /// <summary>Whether the state may contribute to advertised JBOD capacity.</summary>
        public static bool ContributesToAdvertisedCapacity(StorageVolumeState state) =>
            state is StorageVolumeState.Healthy;

        /// <summary>Whether new storage I/O may be admitted.</summary>
        public static bool AllowsIoAdmission(StorageVolumeState state) =>
            state is StorageVolumeState.Healthy or StorageVolumeState.Recovering;

        /// <summary>Whether recovery admission is partial (Recovering only).</summary>
        public static bool IsGradualAdmission(StorageVolumeState state) =>
            state is StorageVolumeState.Recovering;
    }
}
