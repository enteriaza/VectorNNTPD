using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Diagnostics;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics
{
    /// <summary>
    /// Serializes first-chance metrics tests: <see cref="AppDomain.FirstChanceException"/> is process-wide,
    /// and concurrent throws from other tests race the handler's re-entrancy gate.
    /// </summary>
    [CollectionDefinition(nameof(FirstChanceExceptionMetricsTests), DisableParallelization = true)]
    public sealed class FirstChanceExceptionMetricsTestsCollection
    {
    }

    /// <summary>Regression for opt-in first-chance provenance (Phase 12/13).</summary>
    [Collection(nameof(FirstChanceExceptionMetricsTests))]
    public sealed class FirstChanceExceptionMetricsTests
    {
        [Fact]
        public async Task Disabled_by_default_does_not_subscribe()
        {
            var metrics = new FirstChanceExceptionMetrics(
                Options.Create(new FirstChanceExceptionOptions { Enabled = false }),
                NullLogger<FirstChanceExceptionMetrics>.Instance);

            await metrics.StartAsync(CancellationToken.None);
            try
            {
                try
                {
                    throw new InvalidOperationException("probe");
                }
                catch (InvalidOperationException)
                {
                    // expected
                }

                Assert.Equal(0, metrics.Total);
            }
            finally
            {
                await metrics.StopAsync(CancellationToken.None);
                VectorNNTPD.Common.Core.DisposalHelpers.Release(metrics);
            }
        }

        [Fact]
        public async Task Enabled_counts_first_chance_without_swallowing()
        {
            var metrics = new FirstChanceExceptionMetrics(
                Options.Create(new FirstChanceExceptionOptions { Enabled = true, StackSamplePeriod = 1 }),
                NullLogger<FirstChanceExceptionMetrics>.Instance);

            await metrics.StartAsync(CancellationToken.None);
            try
            {
                var before = metrics.Total;
                try
                {
                    throw new InvalidOperationException("phase13-first-chance-probe");
                }
                catch (InvalidOperationException)
                {
                    // Must still be catchable — metrics must not handle the exception.
                }

                Assert.True(metrics.Total > before);
                Assert.True(
                    metrics.SnapshotByType().ContainsKey(typeof(InvalidOperationException).FullName!));
                Assert.NotEmpty(metrics.SnapshotFingerprints());
            }
            finally
            {
                await metrics.StopAsync(CancellationToken.None);
                VectorNNTPD.Common.Core.DisposalHelpers.Release(metrics);
            }
        }

        [Fact]
        public async Task Export_writes_json_when_directory_configured()
        {
            var dir = Path.Join(Path.GetTempPath(), "vnntpd-fc-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                using var metrics = new FirstChanceExceptionMetrics(
                    Options.Create(new FirstChanceExceptionOptions
                    {
                        Enabled = true,
                        ExportDirectory = dir,
                        StackSamplePeriod = 1,
                    }),
                    NullLogger<FirstChanceExceptionMetrics>.Instance);

                await metrics.StartAsync(CancellationToken.None);
                try
                {
                    throw new InvalidOperationException("export-probe");
                }
                catch (InvalidOperationException)
                {
                    // The target is already in the state this cleanup expects.
                }

                await metrics.StopAsync(CancellationToken.None);
                metrics.Dispose();

                var files = Directory.GetFiles(dir, "first-chance-*.json");
                Assert.NotEmpty(files);
                var text = await File.ReadAllTextAsync(files[0]);
                Assert.Contains("export-probe", text, StringComparison.Ordinal);
                Assert.Contains("Fingerprints", text, StringComparison.Ordinal);

                using var document = JsonDocument.Parse(text);
                AssertExportDocumentShape(document.RootElement);
                Assert.True(document.RootElement.GetProperty("Total").GetInt64() >= 1);
            }
            finally
            {
                Directory.Delete(dir, recursive: true);
            }
        }

        [Fact]
        public void SerializeExportDocument_preserves_property_names_and_null_omission()
        {
            var captured = new DateTimeOffset(2026, 3, 15, 12, 30, 45, TimeSpan.Zero);
            var sampleCaptured = new DateTimeOffset(2026, 3, 15, 12, 31, 0, TimeSpan.Zero);
            var document = new FirstChanceExportDocument(
                CapturedUtc: captured,
                Total: 3,
                StacksCaptured: 1,
                StacksSkippedSample: 2,
                FingerprintsDropped: 0,
                StackSamplePeriod: 5,
                ByType: new Dictionary<string, long>(StringComparer.Ordinal)
                {
                    [typeof(InvalidOperationException).FullName!] = 2,
                    [typeof(OperationCanceledException).FullName!] = 1,
                },
                Fingerprints:
                [
                    new FirstChanceFingerprintSnapshot(
                        Fingerprint: "ABCDEF0123456789",
                        ExceptionType: typeof(InvalidOperationException).FullName!,
                        MessageFingerprint: "representative-message",
                        OriginMethod: "at VectorNNTPD.BackFillerService.Example.Method()",
                        Count: 2,
                        StacksCaptured: 1,
                        Samples:
                        [
                            new FirstChanceStackSample(
                                CapturedUtc: sampleCaptured,
                                OccurrenceNumber: 1,
                                StackTrace: "at VectorNNTPD.BackFillerService.Example.Method()"),
                        ]),
                ]);

            // Production ExportAsync calls this helper; equality with the context TypeInfo locks that path.
            var json = FirstChanceExceptionMetrics.SerializeExportDocument(document);
            var viaContext = JsonSerializer.Serialize(
                document,
                FirstChanceExceptionJsonContext.Default.FirstChanceExportDocument);
            Assert.Equal(viaContext, json);

            Assert.Equal(
                """
                {
                  "CapturedUtc": "2026-03-15T12:30:45+00:00",
                  "Total": 3,
                  "StacksCaptured": 1,
                  "StacksSkippedSample": 2,
                  "FingerprintsDropped": 0,
                  "StackSamplePeriod": 5,
                  "ByType": {
                    "System.InvalidOperationException": 2,
                    "System.OperationCanceledException": 1
                  },
                  "Fingerprints": [
                    {
                      "Fingerprint": "ABCDEF0123456789",
                      "ExceptionType": "System.InvalidOperationException",
                      "MessageFingerprint": "representative-message",
                      "OriginMethod": "at VectorNNTPD.BackFillerService.Example.Method()",
                      "Count": 2,
                      "StacksCaptured": 1,
                      "Samples": [
                        {
                          "CapturedUtc": "2026-03-15T12:31:00+00:00",
                          "OccurrenceNumber": 1,
                          "StackTrace": "at VectorNNTPD.BackFillerService.Example.Method()"
                        }
                      ]
                    }
                  ]
                }
                """.ReplaceLineEndings("\n"),
                json.ReplaceLineEndings("\n"));
        }

        [Fact]
        public void SerializeExportDocument_omits_null_optional_fields()
        {
            // Empty collections remain present; WhenWritingNull only drops null reference values.
            // Construct via the same records production uses, with empty samples list.
            var document = new FirstChanceExportDocument(
                CapturedUtc: new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero),
                Total: 0,
                StacksCaptured: 0,
                StacksSkippedSample: 0,
                FingerprintsDropped: 0,
                StackSamplePeriod: 1,
                ByType: new Dictionary<string, long>(StringComparer.Ordinal),
                Fingerprints:
                [
                    new FirstChanceFingerprintSnapshot(
                        Fingerprint: "0000000000000000",
                        ExceptionType: "System.Exception",
                        MessageFingerprint: string.Empty,
                        OriginMethod: string.Empty,
                        Count: 0,
                        StacksCaptured: 0,
                        Samples: Array.Empty<FirstChanceStackSample>()),
                ]);

            var json = FirstChanceExceptionMetrics.SerializeExportDocument(document);
            using var parsed = JsonDocument.Parse(json);

            AssertExportDocumentShape(parsed.RootElement);
            Assert.Equal(0, parsed.RootElement.GetProperty("Total").GetInt64());
            Assert.Empty(parsed.RootElement.GetProperty("ByType").EnumerateObject());
            var fingerprint = Assert.Single(parsed.RootElement.GetProperty("Fingerprints").EnumerateArray());
            Assert.Equal(string.Empty, fingerprint.GetProperty("MessageFingerprint").GetString());
            Assert.Equal(string.Empty, fingerprint.GetProperty("OriginMethod").GetString());
            Assert.Empty(fingerprint.GetProperty("Samples").EnumerateArray());
            Assert.DoesNotContain("null", json, StringComparison.Ordinal);
        }

        private static void AssertExportDocumentShape(JsonElement root)
        {
            Assert.Equal(JsonValueKind.Object, root.ValueKind);
            Assert.True(root.TryGetProperty("CapturedUtc", out _));
            Assert.True(root.TryGetProperty("Total", out _));
            Assert.True(root.TryGetProperty("StacksCaptured", out _));
            Assert.True(root.TryGetProperty("StacksSkippedSample", out _));
            Assert.True(root.TryGetProperty("FingerprintsDropped", out _));
            Assert.True(root.TryGetProperty("StackSamplePeriod", out _));
            Assert.True(root.TryGetProperty("ByType", out var byType));
            Assert.Equal(JsonValueKind.Object, byType.ValueKind);
            Assert.True(root.TryGetProperty("Fingerprints", out var fingerprints));
            Assert.Equal(JsonValueKind.Array, fingerprints.ValueKind);
        }
    }
}
