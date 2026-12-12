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
        private readonly ConcurrentDictionary<string, JbodMigrationDestinationHealthVerdict> _byVolume =
            new(StringComparer.OrdinalIgnoreCase);

        private readonly ConcurrentDictionary<string, int> _evaluateCounts =
            new(StringComparer.OrdinalIgnoreCase);

        private int _globalEvaluateCount;
        private int? _failAfterGlobalEvaluates;
        private JbodMigrationDestinationHealthVerdict? _failVerdict;

        public int GlobalEvaluateCount => Volatile.Read(ref _globalEvaluateCount);

        public void SetEligible(string volumeId) =>
            _byVolume[volumeId] = EligibleVerdict();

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

        public int EvaluateCount(string volumeId) =>
            _evaluateCounts.TryGetValue(volumeId, out var n) ? n : 0;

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
