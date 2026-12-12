using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses SMART health evaluation thresholds and state transitions.
    /// </summary>
    public sealed class SmartHealthEvaluatorTests
    {
        /// <summary>
        /// Verifies ata healthy when no errors.
        /// </summary>
        [Fact]
        public void Ata_Healthy_WhenNoErrors()
        {
            var evaluator = Create();
            var attrs = new[]
            {
                new SmartAttribute(5, 100, 100, 10, 0, 0, "ReallocatedSectorCount"),
                new SmartAttribute(197, 100, 100, 0, 0, 0, "CurrentPendingSector"),
            };
            var snap = evaluator.EvaluateAta(attrs, overallHealthPassed: true, DateTimeOffset.UtcNow, previous: null);
            Assert.Equal(SmartHealthState.Healthy, snap.Health);
        }
        /// <summary>
        /// Verifies ata critical on return status failure.
        /// </summary>
        [Fact]
        public void Ata_Critical_OnReturnStatusFailure()
        {
            var evaluator = Create();
            var snap = evaluator.EvaluateAta([], overallHealthPassed: false, DateTimeOffset.UtcNow, null);
            Assert.Equal(SmartHealthState.Critical, snap.Health);
            Assert.True(snap.MediaFailureConfirmed);
            Assert.Equal(SmartConditionCategory.MediaReliability, snap.ConditionCategory);
        }
        /// <summary>
        /// Verifies ata warning on pending sectors.
        /// </summary>
        [Fact]
        public void Ata_Warning_OnPendingSectors()
        {
            var evaluator = Create();
            var attrs = new[]
            {
                new SmartAttribute(197, 100, 100, 0, 2, 0, "CurrentPendingSector"),
            };
            var snap = evaluator.EvaluateAta(attrs, true, DateTimeOffset.UtcNow, null);
            Assert.Equal(SmartHealthState.Critical, snap.Health); // pending >= critical threshold (1)
            Assert.True(snap.MediaFailureConfirmed);
        }
        /// <summary>
        /// Verifies ata warning on reallocated sectors above configured threshold.
        /// </summary>
        [Fact]
        public void Ata_Warning_OnReallocatedSectors_AboveConfiguredThreshold()
        {
            // Matches soak disk WD-WX61D65NN4DH: raw=569, ATA RETURN STATUS still passed,
            // pending/offline-uncorrectable=0. Established ReallocatedSectorWarningThreshold=1.
            var evaluator = Create();
            var attrs = new[]
            {
                new SmartAttribute(5, 181, 181, 140, 569, 0, "ReallocatedSectorCount"),
                new SmartAttribute(197, 200, 200, 0, 0, 0, "CurrentPendingSector"),
                new SmartAttribute(198, 100, 253, 0, 0, 0, "OfflineUncorrectable"),
                new SmartAttribute(194, 119, 91, 0, 33, 0, "Temperature"),
            };
            var snap = evaluator.EvaluateAta(attrs, overallHealthPassed: true, DateTimeOffset.UtcNow, previous: null);
            Assert.Equal(SmartHealthState.Warning, snap.Health);
            Assert.Equal(SmartConditionCategory.Environmental, snap.ConditionCategory);
            Assert.True(snap.EnvironmentalCondition);
            Assert.False(snap.MediaFailureConfirmed);
            Assert.Contains(snap.Reasons, static r => r.StartsWith("ReallocatedSector raw=569", StringComparison.Ordinal));
        }
        /// <summary>
        /// Verifies ata temperature critical is environmental not media.
        /// </summary>
        [Fact]
        public void Ata_TemperatureCritical_IsEnvironmental_NotMedia()
        {
            var evaluator = Create();
            var attrs = new[]
            {
                new SmartAttribute(194, 100, 100, 0, 70, 0, "Temperature"),
            };
            var snap = evaluator.EvaluateAta(attrs, true, DateTimeOffset.UtcNow, null);
            Assert.Equal(SmartHealthState.Critical, snap.Health);
            Assert.False(snap.MediaFailureConfirmed);
            Assert.True(snap.EnvironmentalCondition);
            Assert.Equal(SmartConditionCategory.Environmental, snap.ConditionCategory);
        }
        /// <summary>
        /// Verifies nvme percentage used critical is environmental.
        /// </summary>
        [Fact]
        public void Nvme_PercentageUsedCritical_IsEnvironmental()
        {
            var evaluator = Create();
            var fields = new NvmeSmartParser.NvmeSmartFields
            {
                CriticalWarning = 0,
                CompositeTemperatureKelvin = 300,
                AvailableSpare = 100,
                AvailableSpareThreshold = 10,
                PercentageUsed = 96,
            };
            var snap = evaluator.EvaluateNvme(fields, DateTimeOffset.UtcNow, null);
            Assert.Equal(SmartHealthState.Critical, snap.Health);
            Assert.Equal(SmartConditionCategory.Environmental, snap.ConditionCategory);
            Assert.False(snap.MediaFailureConfirmed);
        }
        /// <summary>
        /// Verifies ata increasing counter warns.
        /// </summary>
        [Fact]
        public void Ata_IncreasingCounter_Warns()
        {
            var evaluator = Create();
            var previous = evaluator.EvaluateAta(
                [new SmartAttribute(199, 100, 100, 0, 1, 0, "UdmaCrcErrorCount")],
                true,
                DateTimeOffset.UtcNow,
                null);
            var current = evaluator.EvaluateAta(
                [new SmartAttribute(199, 100, 100, 0, 5, 0, "UdmaCrcErrorCount")],
                true,
                DateTimeOffset.UtcNow,
                previous);
            Assert.Equal(SmartHealthState.Warning, current.Health);
        }
        /// <summary>
        /// Verifies nvme critical warning reliability.
        /// </summary>
        [Fact]
        public void Nvme_CriticalWarning_Reliability()
        {
            var evaluator = Create();
            var fields = new NvmeSmartParser.NvmeSmartFields
            {
                CriticalWarning = NvmeSmartParser.CriticalWarningBits.ReliabilityDegraded,
                CompositeTemperatureKelvin = 300,
                AvailableSpare = 100,
                AvailableSpareThreshold = 10,
                PercentageUsed = 10,
            };
            var snap = evaluator.EvaluateNvme(fields, DateTimeOffset.UtcNow, null);
            Assert.Equal(SmartHealthState.Critical, snap.Health);
        }
        /// <summary>
        /// Verifies missing attributes are not treated as zero counters.
        /// </summary>
        [Fact]
        public void MissingAttributes_AreNotTreatedAsZeroCounters()
        {
            var evaluator = Create();
            var snap = evaluator.EvaluateAta(
                [new SmartAttribute(9, 100, 100, 0, 1000, 0, "PowerOnHours")],
                true,
                DateTimeOffset.UtcNow,
                null);
            Assert.Equal(SmartHealthState.Healthy, snap.Health);
            Assert.DoesNotContain(snap.Reasons, static r => r.Contains("Pending", StringComparison.Ordinal));
        }
        /// <summary>
        /// Verifies temperature crosses warning entry.
        /// </summary>
        [Fact]
        public void Temperature_CrossesWarningEntry()
        {
            var evaluator = Create();
            var snap = evaluator.EvaluateAta(
                [new SmartAttribute(194, 100, 100, 0, 50, 0, "Temperature")],
                true,
                DateTimeOffset.UtcNow,
                null);
            Assert.Equal(SmartHealthState.Warning, snap.Health);
            Assert.True(snap.EnvironmentalCondition);
            Assert.False(snap.MediaFailureConfirmed);
            Assert.Contains(snap.Reasons, static r => r.Contains("warning", StringComparison.Ordinal));
        }
        /// <summary>
        /// Verifies temperature fluctuates around entry remains warning until recovery.
        /// </summary>
        [Fact]
        public void Temperature_FluctuatesAroundEntry_RemainsWarningUntilRecovery()
        {
            var evaluator = Create();
            var entry = evaluator.EvaluateAta(
                [new SmartAttribute(194, 100, 100, 0, 50, 0, "Temperature")],
                true,
                DateTimeOffset.UtcNow,
                null);
            Assert.Equal(SmartHealthState.Warning, entry.Health);

            // 49 is below entry (50) but above recovery (48) with default hysteresis 2.
            var band = evaluator.EvaluateAta(
                [new SmartAttribute(194, 100, 100, 0, 49, 0, "Temperature")],
                true,
                DateTimeOffset.UtcNow,
                entry);
            Assert.Equal(SmartHealthState.Warning, band.Health);
            Assert.Contains(band.Reasons, static r => r.Contains("recovery", StringComparison.Ordinal));

            var recovered = evaluator.EvaluateAta(
                [new SmartAttribute(194, 100, 100, 0, 48, 0, "Temperature")],
                true,
                DateTimeOffset.UtcNow,
                band);
            Assert.Equal(SmartHealthState.Healthy, recovered.Health);
            Assert.DoesNotContain(recovered.Reasons, static r => r.StartsWith("Temperature ", StringComparison.Ordinal));
        }
        /// <summary>
        /// Verifies temperature escalates to critical immediately.
        /// </summary>
        [Fact]
        public void Temperature_EscalatesToCriticalImmediately()
        {
            var evaluator = Create();
            var warning = evaluator.EvaluateAta(
                [new SmartAttribute(194, 100, 100, 0, 50, 0, "Temperature")],
                true,
                DateTimeOffset.UtcNow,
                null);
            var critical = evaluator.EvaluateAta(
                [new SmartAttribute(194, 100, 100, 0, 60, 0, "Temperature")],
                true,
                DateTimeOffset.UtcNow,
                warning);
            Assert.Equal(SmartHealthState.Critical, critical.Health);
            Assert.Equal(SmartConditionCategory.Environmental, critical.ConditionCategory);
            Assert.False(critical.MediaFailureConfirmed);
        }
        /// <summary>
        /// Verifies temperature missing retains prior alert does not clear media.
        /// </summary>
        [Fact]
        public void Temperature_Missing_RetainsPriorAlert_DoesNotClearMedia()
        {
            var evaluator = Create();
            var prior = evaluator.EvaluateAta(
                [
                    new SmartAttribute(194, 100, 100, 0, 55, 0, "Temperature"),
                    new SmartAttribute(197, 100, 100, 0, 2, 0, "CurrentPendingSector"),
                ],
                true,
                DateTimeOffset.UtcNow,
                null);
            Assert.True(prior.MediaFailureConfirmed);

            var missingTemp = evaluator.EvaluateAta(
                [new SmartAttribute(197, 100, 100, 0, 2, 0, "CurrentPendingSector")],
                true,
                DateTimeOffset.UtcNow,
                prior);
            Assert.True(missingTemp.MediaFailureConfirmed);
            Assert.Contains(missingTemp.Reasons, static r => r.Contains("retaining prior temperature", StringComparison.Ordinal));
            Assert.True(missingTemp.EnvironmentalCondition);
        }
        /// <summary>
        /// Verifies temperature missing without prior does not invent alert.
        /// </summary>
        [Fact]
        public void Temperature_MissingWithoutPrior_DoesNotInventAlert()
        {
            var evaluator = Create();
            var snap = evaluator.EvaluateAta(
                [new SmartAttribute(9, 100, 100, 0, 100, 0, "PowerOnHours")],
                true,
                DateTimeOffset.UtcNow,
                null);
            Assert.Equal(SmartHealthState.Healthy, snap.Health);
            Assert.DoesNotContain(snap.Reasons, static r => r.Contains("Temperature", StringComparison.Ordinal));
        }

        /// <summary>
        /// Supports Create for the surrounding StorageService test.
        /// </summary>
        private static SmartHealthEvaluator Create() =>
            new(Options.Create(new StorageSmartOptions()));
    }
}
