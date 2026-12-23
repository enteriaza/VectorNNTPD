using System.Diagnostics;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Platform-neutral collector that uses <see cref="ISmartCommandTransport"/>.</summary>
    public sealed class SmartDeviceCollector : ISmartDeviceCollector
    {
        /// <summary>Platform command transport.</summary>
        private readonly ISmartCommandTransport _transport;
        /// <summary>Parses raw pages into health snapshots.</summary>
        private readonly SmartHealthEvaluator _evaluator;

        /// <summary>Creates the collector.</summary>
        public SmartDeviceCollector(ISmartCommandTransport transport, SmartHealthEvaluator evaluator)
        {
            ArgumentNullException.ThrowIfNull(transport);
            ArgumentNullException.ThrowIfNull(evaluator);
            _transport = transport;
            _evaluator = evaluator;
        }

        /// <inheritdoc />
        public async Task<SmartCollectionResult> CollectAsync(
            SmartDevice device,
            SmartHealthSnapshot? previousSnapshot,
            TimeSpan timeout,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(device);
            var sw = Stopwatch.StartNew();
            var path = device.Identity.DevicePath;
            if (string.IsNullOrWhiteSpace(path))
            {
                return Fail(
                    device,
                    SmartCollectionStatus.DeviceNotPresent,
                    sw.Elapsed,
                    "Device path unavailable.");
            }

            try
            {
                return device.Identity.Protocol switch
                {
                    SmartDeviceProtocol.Ata => await CollectAtaAsync(
                            device,
                            path,
                            previousSnapshot,
                            timeout,
                            cancellationToken,
                            sw)
                        .ConfigureAwait(false),
                    SmartDeviceProtocol.Nvme => await CollectNvmeAsync(
                            device,
                            path,
                            previousSnapshot,
                            timeout,
                            cancellationToken,
                            sw)
                        .ConfigureAwait(false),
                    _ => Fail(device, SmartCollectionStatus.Unsupported, sw.Elapsed, "Unknown protocol."),
                };
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return Fail(device, SmartCollectionStatus.Cancelled, sw.Elapsed, "Cancelled.");
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                return Fail(device, SmartCollectionStatus.Failed, sw.Elapsed, ex.GetType().Name + ": " + ex.Message);
            }
        }

        /// <summary>ATA SMART READ DATA / thresholds / RETURN STATUS collection path.</summary>
        /// <param name="device">Target device.</param>
        /// <param name="path">OS device path for pass-through.</param>
        /// <param name="previous">Previous snapshot for trends.</param>
        /// <param name="timeout">Per-command timeout budget.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <param name="sw">Elapsed timer started by the caller.</param>
        /// <returns>Classified collection result.</returns>
        private async Task<SmartCollectionResult> CollectAtaAsync(
            SmartDevice device,
            string path,
            SmartHealthSnapshot? previous,
            TimeSpan timeout,
            CancellationToken cancellationToken,
            Stopwatch sw)
        {
            var data = await _transport.AtaSmartReadDataAsync(path, timeout, cancellationToken)
                .ConfigureAwait(false);
            if (data.Status != SmartCollectionStatus.Succeeded)
            {
                return Fail(device, data.Status, sw.Elapsed, data.Detail);
            }

            var thresholds = await _transport.AtaSmartReadThresholdsAsync(path, timeout, cancellationToken)
                .ConfigureAwait(false);
            var thresholdPayload = thresholds.Status == SmartCollectionStatus.Succeeded
                ? thresholds.Payload
                : [];

            IReadOnlyList<SmartAttribute> attributes;
            try
            {
                attributes = AtaSmartParser.ParseAttributes(data.Payload, thresholdPayload);
            }
            catch (InvalidDataException ex)
            {
                return Fail(device, SmartCollectionStatus.MalformedResponse, sw.Elapsed, ex.Message);
            }

            bool? overall = null;
            var status = await _transport.AtaSmartReturnStatusAsync(path, timeout, cancellationToken)
                .ConfigureAwait(false);
            if (status.Status == SmartCollectionStatus.Succeeded)
            {
                overall = AtaSmartParser.InterpretReturnStatus(status.CylinderLow, status.CylinderHigh);
            }

            var snapshot = _evaluator.EvaluateAta(
                attributes,
                overall,
                DateTimeOffset.UtcNow,
                previous,
                data.Payload);
            return Succeed(device, sw.Elapsed, snapshot);
        }

        /// <summary>NVMe SMART/Health Information Log collection path.</summary>
        /// <param name="device">Target device.</param>
        /// <param name="path">OS device path for pass-through.</param>
        /// <param name="previous">Previous snapshot for trends.</param>
        /// <param name="timeout">Per-command timeout budget.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <param name="sw">Elapsed timer started by the caller.</param>
        /// <returns>Classified collection result.</returns>
        private async Task<SmartCollectionResult> CollectNvmeAsync(
            SmartDevice device,
            string path,
            SmartHealthSnapshot? previous,
            TimeSpan timeout,
            CancellationToken cancellationToken,
            Stopwatch sw)
        {
            var log = await _transport.NvmeSmartHealthLogAsync(path, timeout, cancellationToken)
                .ConfigureAwait(false);
            if (log.Status != SmartCollectionStatus.Succeeded)
            {
                return Fail(device, log.Status, sw.Elapsed, log.Detail);
            }

            NvmeSmartParser.NvmeSmartFields fields;
            try
            {
                fields = NvmeSmartParser.Parse(log.Payload);
            }
            catch (InvalidDataException ex)
            {
                return Fail(device, SmartCollectionStatus.MalformedResponse, sw.Elapsed, ex.Message);
            }

            var snapshot = _evaluator.EvaluateNvme(fields, DateTimeOffset.UtcNow, previous, log.Payload);
            return Succeed(device, sw.Elapsed, snapshot);
        }

        /// <summary>Builds a successful collection result.</summary>
        /// <param name="device">Target device.</param>
        /// <param name="duration">Elapsed collection duration.</param>
        /// <param name="snapshot">Parsed health snapshot.</param>
        /// <returns>Succeeded result.</returns>
        private static SmartCollectionResult Succeed(
            SmartDevice device,
            TimeSpan duration,
            SmartHealthSnapshot snapshot) =>
            new()
            {
                Identity = device.Identity,
                Status = SmartCollectionStatus.Succeeded,
                Duration = duration,
                CompletedAtUtc = DateTimeOffset.UtcNow,
                Snapshot = snapshot,
                CorrelatedVolumeId = device.CorrelatedVolumeId,
                CorrelatedGeneration = device.CorrelatedGeneration,
            };

        /// <summary>Builds a failed collection result without inventing health.</summary>
        /// <param name="device">Target device.</param>
        /// <param name="status">Classified failure status.</param>
        /// <param name="duration">Elapsed collection duration.</param>
        /// <param name="detail">Non-secret detail.</param>
        /// <returns>Failed result.</returns>
        private static SmartCollectionResult Fail(
            SmartDevice device,
            SmartCollectionStatus status,
            TimeSpan duration,
            string? detail) =>
            new()
            {
                Identity = device.Identity,
                Status = status,
                Duration = duration,
                CompletedAtUtc = DateTimeOffset.UtcNow,
                ErrorDetail = detail,
                CorrelatedVolumeId = device.CorrelatedVolumeId,
                CorrelatedGeneration = device.CorrelatedGeneration,
            };
    }
}
