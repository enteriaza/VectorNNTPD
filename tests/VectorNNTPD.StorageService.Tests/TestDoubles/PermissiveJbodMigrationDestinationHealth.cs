using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>
    /// Always-eligible destination health gate for migration unit tests that are not about health.
    /// </summary>
    internal sealed class PermissiveJbodMigrationDestinationHealth : IJbodMigrationDestinationHealth
    {
        /// <summary>
        /// Supports Evaluate for the surrounding StorageService test.
        /// </summary>
        /// <param name="volumeId">Configured JBOD volume id.</param>
        /// <param name="jbodPath">Configured JBOD filesystem path.</param>
        /// <param name="boundPhysicalKey">Startup-bound physical disk key for the destination.</param>
        public JbodMigrationDestinationHealthVerdict Evaluate(
            string volumeId,
            string jbodPath,
            string boundPhysicalKey) =>
            new(
                Eligible: true,
                Reason: "eligible",
                Detail: "permissive-test-double bound=" + boundPhysicalKey,
                VolumeState: StorageVolumeState.Healthy,
                SmartHealth: SmartHealthState.Healthy,
                SmartFresh: true,
                VolumeValidatedUtc: DateTimeOffset.UtcNow,
                SmartObservedUtc: DateTimeOffset.UtcNow);
    }
}
