using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Log
{
    internal static class LogTestSupport
    {
        internal static string CreateDirectory()
        {
            var path = Path.Combine(Path.GetTempPath(), "overviewdb-log-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        internal static AppendLogOptions Options(string directory, int maxPending = 1, TimeSpan? interval = null, long maxSegmentBytes = 256L * 1024 * 1024, IDurableStorage? storage = null, ICommitClock? clock = null) =>
            new()
            {
                Directory = directory,
                PartitionId = 3,
                MaxPendingRecords = maxPending,
                CommitInterval = interval ?? TimeSpan.Zero,
                MaxSegmentBytes = maxSegmentBytes,
                Storage = storage ?? PlatformDurableStorage.Instance,
                Clock = clock ?? SystemCommitClock.Instance,
            };

        internal static LogPayload Payload(int i) =>
            new()
            {
                SourceKind = SourceKind.Live,
                DateMode = DateMode.Canonical,
                GroupId = 10,
                CanonicalUtc = 1798027200,
                Bytes = (uint)(1000 + i),
                Lines = 1,
                Subject = "subject"u8.ToArray(),
                From = "a@b.c"u8.ToArray(),
                MessageId = System.Text.Encoding.ASCII.GetBytes($"<log{i}@example.com>"),
                References = Array.Empty<byte>(),
                DateRaw = Array.Empty<byte>(),
            };
    }

    internal sealed class ControllableClock : ICommitClock
    {
        private readonly TaskCompletionSource _delayStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task DelayStarted => _delayStarted.Task;

        internal void Release() => _release.TrySetResult();

        public async Task DelayAsync(TimeSpan delay, CancellationToken cancellationToken)
        {
            _delayStarted.TrySetResult();
            using var registration = cancellationToken.Register(() => _release.TrySetCanceled(cancellationToken));
            await _release.Task.ConfigureAwait(false);
        }
    }

    internal sealed class RecordingStorage : IDurableStorage
    {
        private TaskCompletionSource? _blockFlush;
        private TaskCompletionSource? _flushEntered;

        internal int FileFlushCount { get; private set; }

        internal bool FailFlush { get; set; }

        internal Task FlushEntered => _flushEntered?.Task ?? Task.CompletedTask;

        internal void BlockNextFlush()
        {
            _blockFlush = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _flushEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        internal void ReleaseFlush() => _blockFlush?.TrySetResult();

        public void FlushFile(FileStream stream)
        {
            FileFlushCount++;
            _flushEntered?.TrySetResult();
            _blockFlush?.Task.GetAwaiter().GetResult();
            if (FailFlush)
            {
                throw new IOException("Injected flush failure.");
            }

            stream.Flush(flushToDisk: true);
        }

        public void FlushDirectory(string directory)
        {
        }
    }
}
