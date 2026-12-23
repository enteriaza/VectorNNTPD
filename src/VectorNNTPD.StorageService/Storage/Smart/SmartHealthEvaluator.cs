using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Deterministic SMART health classification from a snapshot and prior observation.</summary>
    /// <remarks>
    /// Severity (<see cref="SmartHealthState"/>) is independent of cause category
    /// (<see cref="SmartConditionCategory"/>). Environmental Critical must not be treated as
    /// confirmed media failure by volume policy.
    /// </remarks>
    public sealed class SmartHealthEvaluator
    {
        /// <summary>Threshold and policy options for assessment.</summary>
        private readonly StorageSmartOptions _options;

        /// <summary>Creates an evaluator.</summary>
        public SmartHealthEvaluator(IOptions<StorageSmartOptions> options)
        {
            ArgumentNullException.ThrowIfNull(options);
            _options = options.Value;
        }

        /// <summary>Evaluates ATA attributes and overall status.</summary>
        public SmartHealthSnapshot EvaluateAta(
            IReadOnlyList<SmartAttribute> attributes,
            bool? overallHealthPassed,
            DateTimeOffset collectedAtUtc,
            SmartHealthSnapshot? previous,
            byte[]? rawPage = null)
        {
            ArgumentNullException.ThrowIfNull(attributes);
            var reasons = new List<string>();
            var assessment = new HealthAssessment { Health = SmartHealthState.Healthy };

            if (overallHealthPassed == false)
            {
                assessment.Health = SmartHealthState.Critical;
                assessment.MediaCritical = true;
                reasons.Add("ATA SMART RETURN STATUS reported failure.");
            }

            ApplyMediaCounter(
                attributes,
                AtaSmartParser.AttributeIds.CurrentPendingSector,
                _options.PendingSectorWarningThreshold,
                _options.PendingSectorCriticalThreshold,
                "PendingSector",
                ref assessment,
                reasons,
                previous);
            ApplyMediaCounter(
                attributes,
                AtaSmartParser.AttributeIds.OfflineUncorrectable,
                _options.OfflineUncorrectableWarningThreshold,
                _options.OfflineUncorrectableWarningThreshold,
                "OfflineUncorrectable",
                ref assessment,
                reasons,
                previous);
            ApplyMediaCounter(
                attributes,
                AtaSmartParser.AttributeIds.ReallocatedSectorCount,
                _options.ReallocatedSectorWarningThreshold,
                ulong.MaxValue,
                "ReallocatedSector",
                ref assessment,
                reasons,
                previous);

            var temp = FindRaw(attributes, AtaSmartParser.AttributeIds.Temperature);
            if (temp is { } t)
            {
                // Common convention: low byte of raw is Celsius.
                var celsius = (int)(t & 0xFF);
                ApplyTemperature(
                    celsius,
                    previous,
                    ref assessment,
                    reasons);
            }
            else
            {
                RetainTemperatureAlertWhenUnavailable(
                    previous,
                    ref assessment,
                    reasons);
            }

            ApplyIncreasing(
                attributes,
                AtaSmartParser.AttributeIds.UdmaCrcErrorCount,
                "UdmaCrcErrorCount",
                previous,
                ref assessment.Health,
                ref assessment.EnvironmentalWarning,
                reasons);

            if (overallHealthPassed is null && attributes.Count == 0)
            {
                assessment.Health = SmartHealthState.Unknown;
                reasons.Add("No ATA attributes available.");
            }

            return BuildSnapshot(
                assessment.Health,
                SmartDeviceProtocol.Ata,
                collectedAtUtc,
                assessment.MediaCritical,
                assessment.EnvironmentalCritical,
                assessment.EnvironmentalWarning,
                reasons,
                rawPage,
                attributes: attributes,
                overallHealthPassed: overallHealthPassed,
                temperatureCelsius: temp is { } tv ? (int)(tv & 0xFF) : null);
        }

        /// <summary>Evaluates NVMe SMART / Health Information fields.</summary>
        public SmartHealthSnapshot EvaluateNvme(
            NvmeSmartParser.NvmeSmartFields fields,
            DateTimeOffset collectedAtUtc,
            SmartHealthSnapshot? previous,
            byte[]? rawPage = null)
        {
            ArgumentNullException.ThrowIfNull(fields);
            var reasons = new List<string>();
            var assessment = new HealthAssessment { Health = SmartHealthState.Healthy };
            var cw = fields.CriticalWarning;

            if ((cw & NvmeSmartParser.CriticalWarningBits.ReliabilityDegraded) != 0
                || (cw & NvmeSmartParser.CriticalWarningBits.MediaReadOnly) != 0
                || (cw & NvmeSmartParser.CriticalWarningBits.VolatileMemoryBackupFailed) != 0)
            {
                assessment.Health = SmartHealthState.Critical;
                assessment.MediaCritical = true;
                reasons.Add($"NVMe CriticalWarning=0x{cw:X2} indicates critical reliability condition.");
            }
            else if ((cw & NvmeSmartParser.CriticalWarningBits.AvailableSpareBelowThreshold) != 0
                     || (cw & NvmeSmartParser.CriticalWarningBits.TemperatureThreshold) != 0)
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
                reasons.Add($"NVMe CriticalWarning=0x{cw:X2} indicates warning condition.");
            }

            if (fields.AvailableSpare < fields.AvailableSpareThreshold)
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
                reasons.Add(
                    $"NVMe available spare {fields.AvailableSpare}% below threshold {fields.AvailableSpareThreshold}%.");
            }

            if (fields.PercentageUsed >= _options.NvmePercentageUsedCritical)
            {
                Elevate(ref assessment.Health, SmartHealthState.Critical);
                assessment.EnvironmentalCritical = true;
                reasons.Add($"NVMe percentage used {fields.PercentageUsed}% >= critical threshold.");
            }
            else if (fields.PercentageUsed >= _options.NvmePercentageUsedWarning)
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
                reasons.Add($"NVMe percentage used {fields.PercentageUsed}% >= warning threshold.");
            }

            ApplyTemperature(
                fields.CompositeTemperatureCelsius,
                previous,
                ref assessment,
                reasons);

            var media = ToULongClamped(fields.MediaAndDataIntegrityErrors);
            if (media > 0)
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
                reasons.Add($"NVMe media/data integrity errors={media}.");
                if (previous?.NvmeMediaErrors is { } prev && media > prev)
                {
                    Elevate(ref assessment.Health, SmartHealthState.Critical);
                    assessment.MediaCritical = true;
                    reasons.Add("NVMe media errors increased.");
                }
            }

            return BuildSnapshot(
                assessment.Health,
                SmartDeviceProtocol.Nvme,
                collectedAtUtc,
                assessment.MediaCritical,
                assessment.EnvironmentalCritical,
                assessment.EnvironmentalWarning,
                reasons,
                rawPage,
                nvmeCriticalWarning: cw,
                temperatureCelsius: fields.CompositeTemperatureCelsius,
                nvmeAvailableSpare: fields.AvailableSpare,
                nvmeAvailableSpareThreshold: fields.AvailableSpareThreshold,
                nvmePercentageUsed: fields.PercentageUsed,
                nvmeMediaErrors: media,
                nvmeUnsafeShutdowns: ToULongClamped(fields.UnsafeShutdowns),
                nvmePowerOnHours: ToULongClamped(fields.PowerOnHours));
        }

        /// <summary>Mutable SMART assessment accumulated while evaluating one device.</summary>
        private struct HealthAssessment
        {
            /// <summary>Current health.</summary>
            public SmartHealthState Health;

            /// <summary>Whether a media-critical condition was observed.</summary>
            public bool MediaCritical;

            /// <summary>Whether an environmental-critical condition was observed.</summary>
            public bool EnvironmentalCritical;

            /// <summary>Whether an environmental warning was observed.</summary>
            public bool EnvironmentalWarning;
        }

        /// <summary>
        /// Temperature entry/recovery with warning hysteresis.
        /// Entry warning: <c>&gt;= WarningTemperatureCelsius</c>.
        /// Recovery: <c>&lt;= WarningTemperatureCelsius - TemperatureWarningHysteresisCelsius</c>.
        /// Critical entry is immediate at <c>&gt;= CriticalTemperatureCelsius</c> (no hysteresis delay).
        /// Leaving critical uses the critical threshold; residual warning still obeys recovery.
        /// </summary>
        private void ApplyTemperature(
            int celsius,
            SmartHealthSnapshot? previous,
            ref HealthAssessment assessment,
            List<string> reasons)
        {
            var warningEntry = _options.WarningTemperatureCelsius;
            var recovery = warningEntry - _options.TemperatureWarningHysteresisCelsius;
            var criticalEntry = _options.CriticalTemperatureCelsius;
            var priorTempAlert = HadTemperatureAlert(previous);

            if (celsius >= criticalEntry)
            {
                Elevate(ref assessment.Health, SmartHealthState.Critical);
                assessment.EnvironmentalCritical = true;
                reasons.Add($"Temperature {celsius}°C >= critical {criticalEntry}°C.");
                return;
            }

            if (celsius >= warningEntry)
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
                reasons.Add($"Temperature {celsius}°C >= warning {warningEntry}°C.");
                return;
            }

            // Hysteresis band: remain in warning until recovery threshold (inclusive clear at <= recovery).
            if (priorTempAlert && celsius > recovery)
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
                reasons.Add(
                    $"Temperature {celsius}°C still above recovery {recovery}°C (warning entry {warningEntry}°C, hysteresis {_options.TemperatureWarningHysteresisCelsius}°C).");
            }
        }

        /// <summary>
        /// Missing/unavailable temperature must not clear a prior temperature alert as healthy.
        /// </summary>
        private static void RetainTemperatureAlertWhenUnavailable(
            SmartHealthSnapshot? previous,
            ref HealthAssessment assessment,
            List<string> reasons)
        {
            if (!HadTemperatureAlert(previous))
            {
                return;
            }

            var priorCritical = previous!.Reasons.Any(static r =>
                r.StartsWith("Temperature ", StringComparison.Ordinal)
                && r.Contains("critical", StringComparison.Ordinal));
            if (priorCritical || previous.Health == SmartHealthState.Critical)
            {
                Elevate(ref assessment.Health, SmartHealthState.Critical);
                assessment.EnvironmentalCritical = true;
            }
            else
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
            }

            reasons.Add("Temperature unavailable; retaining prior temperature alert.");
        }

        /// <summary>Whether the previous snapshot recorded a temperature alert reason (hysteresis).</summary>
        /// <param name="previous">Previous snapshot.</param>
        /// <returns><see langword="true"/> when a temperature alert reason is present.</returns>
        private static bool HadTemperatureAlert(SmartHealthSnapshot? previous) =>
            previous?.Reasons.Any(static r => r.StartsWith("Temperature ", StringComparison.Ordinal)) == true;

        /// <summary>Applies a media/reliability counter threshold and increase rule.</summary>
        /// <param name="attributes">Parsed ATA attributes.</param>
        /// <param name="id">Attribute id to evaluate.</param>
        /// <param name="warning">Raw warning threshold.</param>
        /// <param name="critical">Raw critical threshold (<see cref="ulong.MaxValue"/> disables).</param>
        /// <param name="name">Display name for reasons.</param>
        /// <param name="assessment">Current health and alert flags, elevated in place.</param>
        /// <param name="reasons">Reason list to append.</param>
        /// <param name="previous">Previous snapshot for increase detection.</param>
        private static void ApplyMediaCounter(
            IReadOnlyList<SmartAttribute> attributes,
            byte id,
            ulong warning,
            ulong critical,
            string name,
            ref HealthAssessment assessment,
            List<string> reasons,
            SmartHealthSnapshot? previous)
        {
            var raw = FindRaw(attributes, id);
            if (raw is null)
            {
                return;
            }

            if (raw.Value >= critical && critical != ulong.MaxValue)
            {
                Elevate(ref assessment.Health, SmartHealthState.Critical);
                assessment.MediaCritical = true;
                reasons.Add($"{name} raw={raw.Value} >= critical {critical}.");
            }
            else if (raw.Value >= warning)
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
                reasons.Add($"{name} raw={raw.Value} >= warning {warning}.");
            }

            var prevRaw = previous?.AtaAttributes.FirstOrDefault(a => a.Id == id)?.Raw;
            if (prevRaw is { } p && raw.Value > p)
            {
                Elevate(ref assessment.Health, SmartHealthState.Warning);
                assessment.EnvironmentalWarning = true;
                reasons.Add($"{name} increased {p} → {raw.Value}.");
            }
            else if (prevRaw is { } prev && raw.Value < prev)
            {
                // Counter reset / replacement: do not treat as improvement.
                reasons.Add($"{name} decreased {prev} → {raw.Value} (possible reset; not scored as improvement).");
            }
        }

        /// <summary>Elevates health when a counter increased versus the previous snapshot.</summary>
        /// <param name="attributes">Parsed ATA attributes.</param>
        /// <param name="id">Attribute id to evaluate.</param>
        /// <param name="name">Display name for reasons.</param>
        /// <param name="previous">Previous snapshot for increase detection.</param>
        /// <param name="health">Current health (elevated in place).</param>
        /// <param name="environmentalWarning">Set when an increase is observed.</param>
        /// <param name="reasons">Reason list to append.</param>
        private static void ApplyIncreasing(
            IReadOnlyList<SmartAttribute> attributes,
            byte id,
            string name,
            SmartHealthSnapshot? previous,
            ref SmartHealthState health,
            ref bool environmentalWarning,
            List<string> reasons)
        {
            var raw = FindRaw(attributes, id);
            var prev = previous?.AtaAttributes.FirstOrDefault(a => a.Id == id)?.Raw;
            if (raw is { } r && prev is { } p && r > p)
            {
                Elevate(ref health, SmartHealthState.Warning);
                environmentalWarning = true;
                reasons.Add($"{name} increased {p} → {r}.");
            }
        }

        /// <summary>Constructs the final snapshot with reasons and condition category.</summary>
        /// <returns>Normalized health snapshot.</returns>
        private static SmartHealthSnapshot BuildSnapshot(
            SmartHealthState health,
            SmartDeviceProtocol protocol,
            DateTimeOffset collectedAtUtc,
            bool mediaCritical,
            bool environmentalCritical,
            bool environmentalWarning,
            List<string> reasons,
            byte[]? rawPage,
            IReadOnlyList<SmartAttribute>? attributes = null,
            bool? overallHealthPassed = null,
            byte? nvmeCriticalWarning = null,
            int? temperatureCelsius = null,
            byte? nvmeAvailableSpare = null,
            byte? nvmeAvailableSpareThreshold = null,
            byte? nvmePercentageUsed = null,
            ulong? nvmeMediaErrors = null,
            ulong? nvmeUnsafeShutdowns = null,
            ulong? nvmePowerOnHours = null)
        {
            var category = SmartConditionCategory.None;
            if (mediaCritical)
            {
                category = SmartConditionCategory.MediaReliability;
            }
            else if (environmentalCritical || environmentalWarning)
            {
                category = SmartConditionCategory.Environmental;
            }

            return new SmartHealthSnapshot
            {
                Health = health,
                Protocol = protocol,
                CollectedAtUtc = collectedAtUtc,
                AtaAttributes = attributes ?? [],
                AtaOverallHealthPassed = overallHealthPassed,
                NvmeCriticalWarning = nvmeCriticalWarning,
                TemperatureCelsius = temperatureCelsius,
                NvmeAvailableSpare = nvmeAvailableSpare,
                NvmeAvailableSpareThreshold = nvmeAvailableSpareThreshold,
                NvmePercentageUsed = nvmePercentageUsed,
                NvmeMediaErrors = nvmeMediaErrors,
                NvmeUnsafeShutdowns = nvmeUnsafeShutdowns,
                NvmePowerOnHours = nvmePowerOnHours,
                Reasons = reasons,
                ConditionCategory = category,
                MediaFailureConfirmed = mediaCritical,
                EnvironmentalCondition = environmentalCritical || environmentalWarning,
                RawPage = rawPage ?? [],
            };
        }

        /// <summary>Finds an attribute raw value by id.</summary>
        /// <param name="attributes">ATA attributes.</param>
        /// <param name="id">Attribute id.</param>
        /// <returns>Raw value when present.</returns>
        private static ulong? FindRaw(IReadOnlyList<SmartAttribute> attributes, byte id)
        {
            foreach (var attribute in attributes)
            {
                if (attribute.Id == id)
                {
                    return attribute.Raw;
                }
            }

            return null;
        }

        /// <summary>Raises health severity to at least <paramref name="candidate"/>.</summary>
        /// <param name="health">Current health (updated in place).</param>
        /// <param name="candidate">Candidate severity.</param>
        private static void Elevate(ref SmartHealthState health, SmartHealthState candidate)
        {
            if ((int)candidate > (int)health
                && health is not SmartHealthState.Unavailable)
            {
                // Unknown elevates; Critical > Warning > Healthy.
                if (health == SmartHealthState.Unknown
                    || candidate == SmartHealthState.Critical
                    || (candidate == SmartHealthState.Warning && health == SmartHealthState.Healthy))
                {
                    health = candidate;
                }
            }
            else if (health == SmartHealthState.Healthy || health == SmartHealthState.Unknown)
            {
                health = candidate;
            }
        }

        /// <summary>Clamps a BigInteger raw counter into ulong range.</summary>
        /// <param name="value">Raw counter.</param>
        /// <returns>Clamped ulong.</returns>
        private static ulong ToULongClamped(System.Numerics.BigInteger value)
        {
            if (value <= 0)
            {
                return 0;
            }

            if (value >= ulong.MaxValue)
            {
                return ulong.MaxValue;
            }

            return (ulong)value;
        }
    }
}
