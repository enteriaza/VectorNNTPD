using System.Collections.Concurrent;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>
    /// Per-volume scriptable migration health gate for lifecycle tests.
    /// </summary>
    internal sealed class ScriptableJbodMigrationDestinationHealth : IJbodMigrationDestinationHealth
    {
        /// <summary>
        /// Verifies by volume.
        /// </summary>
        /// <param name="OrdinalIgnoreCase">The OrdinalIgnoreCase argument.</param>
        private readonly ConcurrentDictionary<string, JbodMigrationDestinationHealthVerdict> _byVolume =
            new(StringComparer.OrdinalIgnoreCase);

        /// <summary>
        /// Verifies evaluate counts.
        /// </summary>
        /// <param name="OrdinalIgnoreCase">The OrdinalIgnoreCase argument.</param>
        private readonly ConcurrentDictionary<string, int> _evaluateCounts =
            new(StringComparer.OrdinalIgnoreCase);

        /// <summary>
        /// Verifies global evaluate count.
        /// </summary>
        private int _globalEvaluateCount;
        /// <summary>
        /// Verifies fail after global evaluates.
        /// </summary>
        private int? _failAfterGlobalEvaluates;
        /// <summary>
        /// Verifies fail verdict.
        /// </summary>
        private JbodMigrationDestinationHealthVerdict? _failVerdict;

        /// <summary>
        /// Supports GlobalEvaluateCount for the surrounding StorageService test.
        /// </summary>
        /// <param name="_globalEvaluateCount">The _globalEvaluateCount argument.</param>
        public int GlobalEvaluateCount => Volatile.Read(ref _globalEvaluateCount);

        /// <summary>
        /// Verifies set eligible.
        /// </summary>
        /// <param name="volumeId">Configured JBOD volume id.</param>
        public void SetEligible(string volumeId) =>
            _byVolume[volumeId] = EligibleVerdict();

        /// <summary>
        /// Verifies set ineligible.
        /// </summary>
        /// <param name="volumeId">Configured JBOD volume id.</param>
        /// <param name="reason">The reason argument.</param>
        /// <param name="Failed">The Failed argument.</param>
        /// <param name="Critical">The Critical argument.</param>
        public void SetIneligible(
            string volumeId,
            string reason,
            StorageVolumeState? volumeState = StorageVolumeState.Failed,
            SmartHealthState? smart = SmartHealthState.Critical,
            bool smartFresh = true,
            string? detail = null) =>
            _byVolume[volumeId] = new JbodMigrationDestinationHealthVerdict(
                Eligible: false,
                Reason: reason,
                Detail: detail ?? reason,
                VolumeState: volumeState,
                SmartHealth: smart,
                SmartFresh: smartFresh,
                VolumeValidatedUtc: DateTimeOffset.UtcNow,
                SmartObservedUtc: DateTimeOffset.UtcNow);

        /// <summary>
        /// After <paramref name="count"/> Evaluate calls (any volume), subsequent calls return
        /// <paramref name="failVerdict"/> (or a default critical ineligible).
        /// </summary>
        public void FailAfterGlobalEvaluates(int count, JbodMigrationDestinationHealthVerdict? failVerdict = null)
        {
            _failAfterGlobalEvaluates = count;
            _failVerdict = failVerdict ?? new JbodMigrationDestinationHealthVerdict(
                Eligible: false,
                Reason: "smart-health-critical",
                Detail: "scripted mid-lifecycle failure",
                VolumeState: StorageVolumeState.Healthy,
                SmartHealth: SmartHealthState.Critical,
                SmartFresh: true,
                VolumeValidatedUtc: DateTimeOffset.UtcNow,
                SmartObservedUtc: DateTimeOffset.UtcNow);
        }

        /// <summary>
        /// Supports EvaluateCount for the surrounding StorageService test.
        /// </summary>
        /// <param name="volumeId">Configured JBOD volume id.</param>
        public int EvaluateCount(string volumeId) =>
            _evaluateCounts.TryGetValue(volumeId, out var n) ? n : 0;

        /// <summary>
        /// Supports Evaluate for the surrounding StorageService test.
        /// </summary>
        /// <param name="volumeId">Configured JBOD volume id.</param>
        /// <param name="jbodPath">Configured JBOD filesystem path.</param>
        /// <param name="boundPhysicalKey">Startup-bound physical disk key for the destination.</param>
        public JbodMigrationDestinationHealthVerdict Evaluate(
            string volumeId,
            string jbodPath,
            string boundPhysicalKey)
        {
            _ = jbodPath;
            _ = boundPhysicalKey;
            _evaluateCounts.AddOrUpdate(volumeId, 1, static (_, n) => n + 1);
            var n = Interlocked.Increment(ref _globalEvaluateCount);
            if (_failAfterGlobalEvaluates is { } threshold && n > threshold)
            {
                return _failVerdict!.Value;
            }

            if (_byVolume.TryGetValue(volumeId, out var verdict))
            {
                return verdict;
            }

            return EligibleVerdict();
        }

        /// <summary>
        /// Supports EligibleVerdict for the surrounding StorageService test.
        /// </summary>
        private static JbodMigrationDestinationHealthVerdict EligibleVerdict() =>
            new(
                Eligible: true,
                Reason: "eligible",
                Detail: "scripted-eligible",
                VolumeState: StorageVolumeState.Healthy,
                SmartHealth: SmartHealthState.Healthy,
                SmartFresh: true,
                VolumeValidatedUtc: DateTimeOffset.UtcNow,
                SmartObservedUtc: DateTimeOffset.UtcNow);
    }
}
