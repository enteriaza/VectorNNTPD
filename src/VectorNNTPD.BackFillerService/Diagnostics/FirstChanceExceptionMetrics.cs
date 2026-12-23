using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Runtime.ExceptionServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace VectorNNTPD.BackFillerService.Diagnostics
{
    /// <summary>
    /// Optional first-chance exception provenance for overload diagnosis.
    /// Subscribes only when <see cref="FirstChanceExceptionOptions.Enabled"/> is true.
    /// </summary>
    /// <remarks>
    /// First-chance notifications fire for every thrown exception before catch filters run, including
    /// expected <see cref="OperationCanceledException"/> from read timeouts. This type never handles
    /// or suppresses exceptions. Stack capture is sampled per fingerprint to bound overhead.
    /// Re-entrancy from the handler itself is ignored.
    /// </remarks>
    internal sealed class FirstChanceExceptionMetrics : IHostedService, IDisposable
    {
        /// <summary>Meter name for <c>dotnet-counters</c>.</summary>
        internal const string MeterName = "VectorNNTPD.BackFillerService.FirstChanceExceptions";

        /// <summary>Counter instrument name (tagged by exception type).</summary>
        internal const string CountInstrumentName = "first_chance_exceptions";

        private readonly FirstChanceExceptionOptions _options;
        private readonly ILogger<FirstChanceExceptionMetrics> _logger;
        private readonly ConcurrentDictionary<string, CounterBox> _byType = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, FingerprintBox> _byFingerprint = new(StringComparer.Ordinal);
        private readonly Meter _meter;
        private long _total;
        private long _stacksCaptured;
        private long _stacksSkippedSample;
        private long _fingerprintsDropped;
        private int _subscribed;
        private int _disposed;
        private int _handling;
        private CancellationTokenSource? _exportCts;
        private Task? _exportLoop;
        private int _exportBusy;

        /// <summary>Creates metrics; subscription starts in <see cref="StartAsync"/> when enabled.</summary>
        public FirstChanceExceptionMetrics(
            Microsoft.Extensions.Options.IOptions<FirstChanceExceptionOptions> options,
            ILogger<FirstChanceExceptionMetrics> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options.Value;
            _logger = logger;
            _meter = new Meter(MeterName);
            _ = _meter.CreateObservableCounter(
                CountInstrumentName,
                Observe,
                unit: "{exception}",
                description: "First-chance exceptions observed since process start (by type).");
        }

        /// <summary>Total first-chance exceptions counted while subscribed.</summary>
        internal long Total => Volatile.Read(ref _total);

        /// <summary>Per-type snapshot for reports.</summary>
        internal IReadOnlyDictionary<string, long> SnapshotByType() =>
            _byType.ToDictionary(
                static p => p.Key,
                static p => Volatile.Read(ref p.Value.Count),
                StringComparer.Ordinal);

        /// <summary>Fingerprint groups ordered by descending count.</summary>
        internal IReadOnlyList<FirstChanceFingerprintSnapshot> SnapshotFingerprints()
        {
            var list = new List<FirstChanceFingerprintSnapshot>(_byFingerprint.Count);
            foreach (var pair in _byFingerprint)
            {
                var box = pair.Value;
                list.Add(new FirstChanceFingerprintSnapshot(
                    pair.Key,
                    box.ExceptionType,
                    box.MessageFingerprint,
                    box.OriginMethod,
                    Volatile.Read(ref box.Count),
                    Volatile.Read(ref box.StacksCaptured),
                    box.Samples.ToArray()));
            }

            list.Sort(static (a, b) => b.Count.CompareTo(a.Count));
            return list;
        }

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (!_options.Enabled)
            {
                FirstChanceExceptionLogMessages.Disabled(_logger);
                return Task.CompletedTask;
            }

            if (Interlocked.Exchange(ref _subscribed, 1) == 0)
            {
                AppDomain.CurrentDomain.FirstChanceException += OnFirstChance;
                FirstChanceExceptionLogMessages.Enabled(_logger);
            }

            if (!string.IsNullOrWhiteSpace(_options.ExportDirectory)
                && _options.ExportIntervalSeconds > 0)
            {
                Directory.CreateDirectory(_options.ExportDirectory);
                _exportCts = new CancellationTokenSource();
                _exportLoop = ExportLoopAsync(_exportCts.Token);
            }

            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (_exportCts is not null)
            {
                await _exportCts.CancelAsync().ConfigureAwait(false);
            }

            if (_exportLoop is not null)
            {
                try
                {
                    await _exportLoop.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected when the export loop observes stop.
                }
            }

            Unsubscribe();
            await ExportAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            try
            {
                _exportCts?.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // Already torn down.
            }

            Unsubscribe();
            _exportCts?.Dispose();
            _meter.Dispose();
        }

        private async Task ExportLoopAsync(CancellationToken cancellationToken)
        {
            var interval = TimeSpan.FromSeconds(Math.Clamp(_options.ExportIntervalSeconds, 1, 3600));
            using var timer = new PeriodicTimer(interval);
            try
            {
                while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
                {
                    try
                    {
                        await ExportAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        // Export failures must not tear down the host; next interval retries.
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Normal stop.
            }
        }

        /// <summary>
        /// Serializes an export document with the AOT-safe source-generated context.
        /// </summary>
        /// <param name="document">Document to serialize.</param>
        /// <returns>Indented JSON matching the historical export contract.</returns>
        internal static string SerializeExportDocument(FirstChanceExportDocument document) =>
            JsonSerializer.Serialize(
                document,
                FirstChanceExceptionJsonContext.Default.FirstChanceExportDocument);

        /// <summary>Writes the current snapshot to <see cref="FirstChanceExceptionOptions.ExportDirectory"/> when configured.</summary>
        internal async Task ExportAsync(CancellationToken cancellationToken)
        {
            var dir = _options.ExportDirectory;
            if (string.IsNullOrWhiteSpace(dir))
            {
                return;
            }

            // Serialize exporters so periodic + stop flushes do not interleave writes.
            if (Interlocked.Exchange(ref _exportBusy, 1) == 1)
            {
                return;
            }

            try
            {
                Directory.CreateDirectory(dir);
                var path = Path.Join(
                    dir,
                    "first-chance-" + DateTimeOffset.UtcNow.ToString("yyyyMMddTHHmmssZ", CultureInfo.InvariantCulture) + ".json");
                var payload = new FirstChanceExportDocument(
                    CapturedUtc: DateTimeOffset.UtcNow,
                    Total: Total,
                    StacksCaptured: Volatile.Read(ref _stacksCaptured),
                    StacksSkippedSample: Volatile.Read(ref _stacksSkippedSample),
                    FingerprintsDropped: Volatile.Read(ref _fingerprintsDropped),
                    StackSamplePeriod: Math.Max(1, _options.StackSamplePeriod),
                    ByType: SnapshotByType(),
                    Fingerprints: SnapshotFingerprints());
                await File.WriteAllTextAsync(
                        path,
                        SerializeExportDocument(payload),
                        cancellationToken)
                    .ConfigureAwait(false);
                FirstChanceExceptionLogMessages.Exported(_logger, path, payload.Total, payload.Fingerprints.Count);
            }
            finally
            {
                Volatile.Write(ref _exportBusy, 0);
            }
        }

        private void Unsubscribe()
        {
            if (Interlocked.Exchange(ref _subscribed, 0) == 1)
            {
                AppDomain.CurrentDomain.FirstChanceException -= OnFirstChance;
            }
        }

        private void OnFirstChance(object? sender, FirstChanceExceptionEventArgs e)
        {
            if (Interlocked.Exchange(ref _handling, 1) == 1)
            {
                return;
            }

            try
            {
                var ex = e.Exception;
                var typeName = ex.GetType().FullName ?? ex.GetType().Name;
                // Bound distinct type keys the same way fingerprints are bounded (opt-in diagnostics only).
                var maxTypes = Math.Max(1, _options.MaxFingerprints);
                if (!_byType.ContainsKey(typeName) && _byType.Count >= maxTypes)
                {
                    Interlocked.Increment(ref _total);
                    return;
                }

                var typeBox = _byType.GetOrAdd(typeName, static _ => new CounterBox());
                Interlocked.Increment(ref typeBox.Count);
                Interlocked.Increment(ref _total);

                var messageFp = FingerprintMessage(ex.Message, _options.MaxMessageFingerprintChars);
                var origin = TryOriginMethod(ex);
                var stackFp = FingerprintStack(ex, typeName, messageFp, origin);

                if (_byFingerprint.Count >= Math.Max(1, _options.MaxFingerprints)
                    && !_byFingerprint.ContainsKey(stackFp))
                {
                    Interlocked.Increment(ref _fingerprintsDropped);
                    return;
                }

                var box = _byFingerprint.GetOrAdd(
                    stackFp,
                    static (_, state) => new FingerprintBox(state.Type, state.Message, state.Origin),
                    (Type: typeName, Message: messageFp, Origin: origin));
                var count = Interlocked.Increment(ref box.Count);
                var period = Math.Max(1, _options.StackSamplePeriod);
                var shouldSample = count == 1 || (count % period) == 0;
                if (!shouldSample)
                {
                    Interlocked.Increment(ref _stacksSkippedSample);
                    return;
                }

                if (box.Samples.Count >= Math.Max(1, _options.MaxSamplesPerFingerprint))
                {
                    Interlocked.Increment(ref _stacksSkippedSample);
                    return;
                }

                // Exception.StackTrace for TaskCanceledException is often only the awaiter frame.
                // Environment.StackTrace at first-chance includes the throw site through user frames.
                var stack = CaptureStackText(ex);
                if (string.IsNullOrEmpty(stack))
                {
                    Interlocked.Increment(ref _stacksSkippedSample);
                    return;
                }

                box.Samples.Add(new FirstChanceStackSample(
                    DateTimeOffset.UtcNow,
                    count,
                    stack));
                Interlocked.Increment(ref box.StacksCaptured);
                Interlocked.Increment(ref _stacksCaptured);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Diagnostics must never throw into the first-chance callback.
            }
            finally
            {
                Volatile.Write(ref _handling, 0);
            }
        }

        private IEnumerable<Measurement<long>> Observe()
        {
            foreach (var pair in _byType)
            {
                yield return new Measurement<long>(
                    Volatile.Read(ref pair.Value.Count),
                    new KeyValuePair<string, object?>("exception_type", pair.Key));
            }
        }

        private static string FingerprintMessage(string? message, int maxChars)
        {
            if (string.IsNullOrEmpty(message))
            {
                return string.Empty;
            }

            var trimmed = message.Trim();
            if (trimmed.Length <= maxChars)
            {
                return trimmed;
            }

            return trimmed[..maxChars];
        }

        private static string CaptureStackText(Exception ex)
        {
            try
            {
                var live = Environment.StackTrace;
                if (!string.IsNullOrEmpty(live) && live.IndexOf("VectorNNTPD", StringComparison.Ordinal) >= 0)
                {
                    return TrimDiagnosticFrames(live);
                }

                if (!string.IsNullOrEmpty(ex.StackTrace)
                    && ex.StackTrace.IndexOf("VectorNNTPD", StringComparison.Ordinal) >= 0)
                {
                    return ex.StackTrace;
                }

                return !string.IsNullOrEmpty(live) ? TrimDiagnosticFrames(live) : (ex.StackTrace ?? string.Empty);
            }
            catch (Exception diagnosticEx) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(diagnosticEx))
            {
                return ex.StackTrace ?? string.Empty;
            }
        }

        private static string TrimDiagnosticFrames(string stack)
        {
            // Drop frames from this metrics type so fingerprints key on the throw site.
            using var reader = new StringReader(stack);
            var sb = new StringBuilder(stack.Length);
            while (reader.ReadLine() is { } line)
            {
                if (line.Contains("FirstChanceExceptionMetrics", StringComparison.Ordinal)
                    || line.Contains("AppDomain.OnFirstChanceException", StringComparison.Ordinal))
                {
                    continue;
                }

                if (sb.Length > 0)
                {
                    sb.AppendLine();
                }

                sb.Append(line);
            }

            return sb.ToString();
        }

        private static string TryOriginMethod(Exception ex)
        {
            var stack = CaptureStackText(ex);
            if (string.IsNullOrEmpty(stack))
            {
                return string.Empty;
            }

            using var reader = new StringReader(stack);
            while (reader.ReadLine() is { } line)
            {
                var trimmed = line.Trim();
                if (!trimmed.StartsWith("at ", StringComparison.Ordinal))
                {
                    continue;
                }

                if (trimmed.Contains("FirstChanceExceptionMetrics", StringComparison.Ordinal))
                {
                    continue;
                }

                // Prefer the first VectorNNTPD frame when present; otherwise first frame.
                if (trimmed.Contains("VectorNNTPD", StringComparison.Ordinal))
                {
                    return trimmed;
                }
            }

            using var reader2 = new StringReader(stack);
            while (reader2.ReadLine() is { } line)
            {
                var trimmed = line.Trim();
                if (trimmed.StartsWith("at ", StringComparison.Ordinal)
                    && !trimmed.Contains("FirstChanceExceptionMetrics", StringComparison.Ordinal))
                {
                    return trimmed;
                }
            }

            return string.Empty;
        }

        private static string FingerprintStack(
            Exception ex,
            string typeName,
            string messageFp,
            string origin)
        {
            // Prefer a stable hash of type + message + first few frames without allocating a full copy every time.
            var stack = ex.StackTrace ?? string.Empty;
            var span = stack.AsSpan();
            var frames = 0;
            var builder = new StringBuilder(256);
            builder.Append(typeName).Append('|').Append(messageFp).Append('|').Append(origin).Append('|');
            var start = 0;
            for (var i = 0; i <= span.Length && frames < 6; i++)
            {
                if (i != span.Length && span[i] != '\n')
                {
                    continue;
                }

                var line = span[start..i].Trim();
                start = i + 1;
                if (line.Length == 0)
                {
                    continue;
                }

                builder.Append(line).Append(';');
                frames++;
            }

            var bytes = Encoding.UTF8.GetBytes(builder.ToString());
            var hash = SHA256.HashData(bytes);
            return Convert.ToHexString(hash.AsSpan(0, 16));
        }

        /// <summary>Mutable counter cell for concurrent first-chance tallies.</summary>
        private sealed class CounterBox
        {
            /// <summary>Number of first-chance observations for one exception type.</summary>
            public long Count;
        }

        /// <summary>Per-fingerprint accumulator with bounded stack samples.</summary>
        private sealed class FingerprintBox
        {
            public FingerprintBox(string exceptionType, string messageFingerprint, string originMethod)
            {
                ExceptionType = exceptionType;
                MessageFingerprint = messageFingerprint;
                OriginMethod = originMethod;
            }

            public string ExceptionType { get; }

            public string MessageFingerprint { get; }

            public string OriginMethod { get; }

            public long Count;

            public long StacksCaptured;

            public ConcurrentBag<FirstChanceStackSample> Samples { get; } = [];
        }
    }

    /// <summary>One sampled stack for a fingerprint group.</summary>
    /// <param name="CapturedUtc">When the sample was taken.</param>
    /// <param name="OccurrenceNumber">1-based occurrence count for this fingerprint when sampled.</param>
    /// <param name="StackTrace">Exception stack text.</param>
    internal sealed record FirstChanceStackSample(
        DateTimeOffset CapturedUtc,
        long OccurrenceNumber,
        string StackTrace);

    /// <summary>Aggregated first-chance group.</summary>
    internal sealed record FirstChanceFingerprintSnapshot(
        string Fingerprint,
        string ExceptionType,
        string MessageFingerprint,
        string OriginMethod,
        long Count,
        long StacksCaptured,
        IReadOnlyList<FirstChanceStackSample> Samples);

    /// <summary>Machine-readable export document.</summary>
    internal sealed record FirstChanceExportDocument(
        DateTimeOffset CapturedUtc,
        long Total,
        long StacksCaptured,
        long StacksSkippedSample,
        long FingerprintsDropped,
        int StackSamplePeriod,
        IReadOnlyDictionary<string, long> ByType,
        IReadOnlyList<FirstChanceFingerprintSnapshot> Fingerprints);
}
