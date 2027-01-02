using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Log
{
    public sealed class AppendLogTests
    {
        [Fact]
        public async Task EmptySegment_RecoversWithNoRecords()
        {
            var directory = LogTestSupport.CreateDirectory();
            await using (var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)))
            {
                Assert.Empty(log.RecoveredRecords);
            }

            await using var reopened = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory));
            Assert.Empty(reopened.RecoveredRecords);
        }

        [Fact]
        public async Task AppendAndReopen_ReplaysIdenticalOrder()
        {
            var directory = LogTestSupport.CreateDirectory();
            await using (var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)))
            {
                for (var i = 1; i <= 5; i++)
                {
                    var receipt = await log.AppendAsync(LogTestSupport.Payload(i), TestContext.Current.CancellationToken);
                    Assert.Equal((ulong)i, receipt.LogSeq);
                }
            }

            await using var reopened = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory));
            Assert.Equal(5, reopened.RecoveredRecords.Count);
            for (var i = 1; i <= 5; i++)
            {
                Assert.Equal((ulong)i, reopened.RecoveredRecords[i - 1].LogSeq);
                Assert.Equal(LogTestSupport.Payload(i).MessageId, reopened.RecoveredRecords[i - 1].MessageId);
            }
        }

        [Fact]
        public async Task TornTail_IsTruncatedAndEarlierFramesReplay()
        {
            var directory = LogTestSupport.CreateDirectory();
            await using (var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)))
            {
                await log.AppendAsync(LogTestSupport.Payload(1), TestContext.Current.CancellationToken);
                await log.AppendAsync(LogTestSupport.Payload(2), TestContext.Current.CancellationToken);
            }

            var path = Directory.GetFiles(directory, "*.ovlg").Single();
            await using (var stream = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.SetLength(stream.Length - 3);
            }

            await using var reopened = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory));
            Assert.Single(reopened.RecoveredRecords);
            Assert.Equal(1UL, reopened.RecoveredRecords[0].LogSeq);
        }

        [Fact]
        public async Task TruncatedFrameHeader_IsTreatedAsTornTail()
        {
            var directory = await WriteTwoRecordsAsync();
            var path = Directory.GetFiles(directory, "*.ovlg").Single();
            await using (var stream = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.SetLength(stream.Length + 3);
            }

            await using var reopened = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory));
            Assert.Equal(2, reopened.RecoveredRecords.Count);
        }

        [Fact]
        public async Task CorruptCompleteFinalFrame_IsNotTruncated()
        {
            var directory = await WriteTwoRecordsAsync();
            var path = Directory.GetFiles(directory, "*.ovlg").Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            bytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<AppendLogException>(() => DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)));
            Assert.Contains("corrupt complete frame", error.Message, StringComparison.Ordinal);
            Assert.Equal(bytes, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CorruptMiddleFrame_IsNotTruncated()
        {
            var directory = await WriteTwoRecordsAsync();
            var path = Directory.GetFiles(directory, "*.ovlg").Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            bytes[64 + 8] ^= 0xFF;
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<AppendLogException>(() => DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)));
            Assert.Contains("corrupt complete frame", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task InvalidHeaderAndUnsupportedVersion_FailOpen()
        {
            var directory = LogTestSupport.CreateDirectory();
            await using (await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)))
            {
            }

            var path = Directory.GetFiles(directory, "*.ovlg").Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            bytes[0] ^= 0xFF;
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);
            await Assert.ThrowsAsync<AppendLogException>(() => DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)));

            bytes[0] ^= 0xFF;
            bytes[4] = 2;
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);
            var versionError = await Assert.ThrowsAsync<AppendLogException>(() => DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)));
            Assert.Contains("UnsupportedVersion", versionError.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task SequenceGap_FailsRecovery()
        {
            var directory = await WriteTwoRecordsAsync();
            var path = Directory.GetFiles(directory, "*.ovlg").Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            var secondFrame = FindSecondFrame(bytes);
            bytes[secondFrame + 8 + 4] = 9;
            RewriteFrameCrc(bytes, secondFrame);
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<AppendLogException>(() => DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)));
            Assert.Contains("sequence discontinuity", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task GroupCommitByCount_SharesOneFlush()
        {
            var directory = LogTestSupport.CreateDirectory();
            var storage = new RecordingStorage();
            await using var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, maxPending: 3, interval: TimeSpan.FromSeconds(30), storage: storage));
            var first = log.AppendAsync(LogTestSupport.Payload(1), TestContext.Current.CancellationToken).AsTask();
            var second = log.AppendAsync(LogTestSupport.Payload(2), TestContext.Current.CancellationToken).AsTask();
            var third = log.AppendAsync(LogTestSupport.Payload(3), TestContext.Current.CancellationToken).AsTask();
            await Task.WhenAll(first, second, third);
            Assert.Equal(2, storage.FileFlushCount);
            Assert.Equal(1UL, first.Result.LogSeq);
            Assert.Equal(3UL, third.Result.LogSeq);
        }

        [Fact]
        public async Task GroupCommitByInterval_CompletesWhenClockReleases()
        {
            var directory = LogTestSupport.CreateDirectory();
            var clock = new ControllableClock();
            await using var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, maxPending: 100, interval: TimeSpan.FromSeconds(30), clock: clock));
            var append = log.AppendAsync(LogTestSupport.Payload(1), TestContext.Current.CancellationToken).AsTask();
            await clock.DelayStarted.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.False(append.IsCompleted);
            clock.Release();
            var receipt = await append.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.Equal(1UL, receipt.LogSeq);
        }

        [Fact]
        public async Task DurableSuccess_WaitsForCoveringFlush()
        {
            var directory = LogTestSupport.CreateDirectory();
            var storage = new RecordingStorage();
            await using var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, storage: storage));
            storage.BlockNextFlush();
            var append = log.AppendAsync(LogTestSupport.Payload(1), TestContext.Current.CancellationToken).AsTask();
            await storage.FlushEntered.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.False(append.IsCompleted);
            storage.ReleaseFlush();
            await append.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        }

        [Fact]
        public async Task FlushFailure_FailsPendingAndSubsequentAppends()
        {
            var directory = LogTestSupport.CreateDirectory();
            var storage = new RecordingStorage();
            await using var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, storage: storage));
            storage.FailFlush = true;
            await Assert.ThrowsAsync<AppendLogException>(() => log.AppendAsync(LogTestSupport.Payload(1), TestContext.Current.CancellationToken).AsTask());
            await Assert.ThrowsAsync<AppendLogException>(() => log.AppendAsync(LogTestSupport.Payload(2), TestContext.Current.CancellationToken).AsTask());
        }

        [Fact]
        public async Task CancellationBeforeAccept_DoesNotAppend()
        {
            var directory = LogTestSupport.CreateDirectory();
            await using var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory));
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => log.AppendAsync(LogTestSupport.Payload(1), cts.Token).AsTask());
            Assert.Empty(log.RecoveredRecords);
        }

        [Fact]
        public async Task CancellationAfterAccept_StillObservesCommit()
        {
            var directory = LogTestSupport.CreateDirectory();
            var storage = new RecordingStorage();
            await using var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, storage: storage));
            storage.BlockNextFlush();
            using var cts = new CancellationTokenSource();
            var append = log.AppendAsync(LogTestSupport.Payload(1), cts.Token).AsTask();
            await storage.FlushEntered.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            cts.Cancel();
            Assert.False(append.IsCompleted);
            storage.ReleaseFlush();
            var receipt = await append.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.Equal(1UL, receipt.LogSeq);
        }

        [Fact]
        public async Task ConcurrentAppends_AssignStrictlyIncreasingSequences()
        {
            var directory = LogTestSupport.CreateDirectory();
            await using var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5)));
            var tasks = Enumerable.Range(1, 64).Select(i => log.AppendAsync(LogTestSupport.Payload(i), TestContext.Current.CancellationToken).AsTask()).ToArray();
            var receipts = await Task.WhenAll(tasks);
            var sequences = receipts.Select(r => r.LogSeq).OrderBy(v => v).ToArray();
            Assert.Equal(Enumerable.Range(1, 64).Select(i => (ulong)i), sequences);
            Assert.Equal(64, log.RecoveredRecords.Select(r => r.LogSeq).Distinct().Count());
        }

        [Fact]
        public async Task SegmentRollover_CreatesNextSegmentAndReopens()
        {
            var directory = LogTestSupport.CreateDirectory();
            var maxBytes = OverviewDbLimits.LogHeaderBytes + 400;
            await using (var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, maxSegmentBytes: maxBytes)))
            {
                for (var i = 1; i <= 8; i++)
                {
                    await log.AppendAsync(LogTestSupport.Payload(i), TestContext.Current.CancellationToken);
                }
            }

            Assert.True(Directory.GetFiles(directory, "*.ovlg").Length > 1);
            await using var reopened = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, maxSegmentBytes: maxBytes));
            Assert.Equal(8, reopened.RecoveredRecords.Count);
            Assert.Equal(8UL, reopened.RecoveredRecords[^1].LogSeq);
        }

        [Fact]
        public async Task ShutdownWithPendingRecords_CommitsOrFailsExplicitly()
        {
            var directory = LogTestSupport.CreateDirectory();
            var clock = new ControllableClock();
            var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory, maxPending: 100, interval: TimeSpan.FromSeconds(30), clock: clock));
            var append = log.AppendAsync(LogTestSupport.Payload(1), TestContext.Current.CancellationToken).AsTask();
            await clock.DelayStarted.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            var dispose = log.DisposeAsync().AsTask();
            clock.Release();
            await dispose.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            var receipt = await append.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.Equal(1UL, receipt.LogSeq);
        }

        [Fact]
        public async Task ProcessKill_RecoversDurablePrefix()
        {
            var directory = LogTestSupport.CreateDirectory();
            var host = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            var start = new System.Diagnostics.ProcessStartInfo
            {
                FileName = "dotnet",
                ArgumentList = { host, "--kill-host", directory, "3" },
                UseShellExecute = false,
            };
            using var process = System.Diagnostics.Process.Start(start)!;
            try
            {
                var progressPath = Path.Combine(directory, "progress.txt");
                var deadline = DateTime.UtcNow.AddSeconds(20);
                ulong durable = 0;
                while (DateTime.UtcNow < deadline)
                {
                    if (File.Exists(progressPath) && ulong.TryParse(await ReadSharedTextAsync(progressPath), out durable) && durable >= 5)
                    {
                        break;
                    }

                    await Task.Delay(20, TestContext.Current.CancellationToken);
                }

                Assert.True(durable >= 5, "Child process did not report a durable append.");
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync(TestContext.Current.CancellationToken);
            }
            finally
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                }
            }

            await using var reopened = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory));
            Assert.True(reopened.RecoveredRecords.Count >= 5);
            for (var i = 0; i < reopened.RecoveredRecords.Count; i++)
            {
                Assert.Equal((ulong)(i + 1), reopened.RecoveredRecords[i].LogSeq);
            }
        }

        private static async Task<string> WriteTwoRecordsAsync()
        {
            var directory = LogTestSupport.CreateDirectory();
            await using var log = await DurableAppendLog.OpenAsync(LogTestSupport.Options(directory));
            await log.AppendAsync(LogTestSupport.Payload(1), TestContext.Current.CancellationToken);
            await log.AppendAsync(LogTestSupport.Payload(2), TestContext.Current.CancellationToken);
            return directory;
        }

        private static async Task<string> ReadSharedTextAsync(string path)
        {
            await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            using var reader = new StreamReader(stream);
            return await reader.ReadToEndAsync(TestContext.Current.CancellationToken);
        }

        private static int FindSecondFrame(byte[] bytes)
        {
            var firstLength = BitConverter.ToInt32(bytes, 64);
            return 64 + 8 + firstLength;
        }

        private static void RewriteFrameCrc(byte[] bytes, int frameOffset)
        {
            var payloadLength = BitConverter.ToInt32(bytes, frameOffset);
            var crc = Crc32C.Compute(bytes.AsSpan(frameOffset + 8, payloadLength));
            BitConverter.TryWriteBytes(bytes.AsSpan(frameOffset + 4, 4), crc);
        }
    }
}
