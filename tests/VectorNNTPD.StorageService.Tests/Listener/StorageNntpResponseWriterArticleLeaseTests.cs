using System.IO.Pipelines;
using VectorNNTPD.StorageService.Listener;

namespace VectorNNTPD.StorageService.Tests.Listener
{
    /// <summary>
    /// ARTICLE materialise-before-gate must release the storage payload stream (and thus segment
    /// reader leases) before waiting on the shared response writer or transmitting bytes.
    /// </summary>
    public sealed class StorageNntpResponseWriterArticleLeaseTests
    {
        [Fact]
        public async Task WriteArticleAsync_DisposesPayload_BeforeWriteGate()
        {
            var pipe = new Pipe();
            await using var writer = new StorageNntpResponseWriter(pipe.Writer);
            var payload = new DisposeTrackingMemoryStream("article-body\r\n"u8.ToArray());
            var reachedBeforeGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var allowGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            writer.TestDelayBeforeGateAsync = async () =>
            {
                Assert.True(payload.DisposeCompleted, "Payload/lease must release before the write gate.");
                reachedBeforeGate.TrySetResult();
                await allowGate.Task.ConfigureAwait(false);
            };

            var write = writer.WriteArticleAsync(
                "220 0 <id@test> article follows\r\n"u8.ToArray(),
                payload,
                ".\r\n"u8.ToArray(),
                CancellationToken.None).AsTask();

            await reachedBeforeGate.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(payload.DisposeCompleted);
            Assert.False(write.IsCompleted);

            allowGate.TrySetResult();
            await write.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(payload.DisposeCompleted);
        }

        /// <summary>MemoryStream that records dispose completion for lease-timing assertions.</summary>
        private sealed class DisposeTrackingMemoryStream : MemoryStream
        {
            public DisposeTrackingMemoryStream(byte[] buffer)
                : base(buffer, writable: false)
            {
            }

            public bool DisposeCompleted { get; private set; }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    DisposeCompleted = true;
                }

                base.Dispose(disposing);
            }

            public override ValueTask DisposeAsync()
            {
                DisposeCompleted = true;
                return base.DisposeAsync();
            }
        }
    }
}
