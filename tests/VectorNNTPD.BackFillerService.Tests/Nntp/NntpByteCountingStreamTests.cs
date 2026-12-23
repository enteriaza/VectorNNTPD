using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Prometheus;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;

namespace VectorNNTPD.BackFillerService.Tests.Nntp
{
    /// <summary>NNTP application-stream TX/RX byte accounting (post-TLS boundary).</summary>
    [Collection(nameof(Diagnostics.Prometheus.BackFillerPrometheusInstrumentationTests))]
    public sealed class NntpByteCountingStreamTests
    {
        [Fact]
        public async Task Tx_and_rx_are_independent_and_backbone_attributed()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-bytes-01.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var inner = new MemoryStream();
                await using var stream = NntpByteCountingStream.Wrap(inner, "Giganews");
                var write = "ARTICLE <a@b>\r\n"u8.ToArray();
                await stream.WriteAsync(write);
                inner.Position = 0;
                var readBuffer = new byte[write.Length];
                var read = await stream.ReadAsync(readBuffer);
                Assert.Equal(write.Length, read);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(write.Length, CounterValue(text, "backfiller_nntp_tx_bytes_total", "Giganews"));
                Assert.Equal(write.Length, CounterValue(text, "backfiller_nntp_rx_bytes_total", "Giganews"));
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_tx_bytes_total", "Eweka"));
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_article_bytes_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Partial_reads_count_only_bytes_returned()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-bytes-02.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                await using var stream = NntpByteCountingStream.Wrap(
                    new PartialReadStream("hello-world"u8.ToArray(), maxPerRead: 4),
                    "Eweka");
                var buffer = new byte[32];
                var first = await stream.ReadAsync(buffer);
                var second = await stream.ReadAsync(buffer);
                Assert.Equal(4, first);
                Assert.Equal(4, second);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(8, CounterValue(text, "backfiller_nntp_rx_bytes_total", "Eweka"));
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_tx_bytes_total", "Eweka"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Failed_write_does_not_count_requested_length()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-bytes-03.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                await using var stream = NntpByteCountingStream.Wrap(new ThrowingWriteStream(), "Giganews");
                await Assert.ThrowsAsync<IOException>(async () => await stream.WriteAsync(new byte[64]));

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_tx_bytes_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Failed_read_does_not_count()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-bytes-04.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                await using var stream = NntpByteCountingStream.Wrap(new ThrowingReadStream(), "Giganews");
                var buffer = new byte[16];
                await Assert.ThrowsAsync<IOException>(async () => _ = await stream.ReadAsync(buffer.AsMemory(0, 16)));

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_rx_bytes_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public void Wrap_does_not_nest_duplicate_counters()
        {
            using var inner = new MemoryStream();
            var first = NntpByteCountingStream.Wrap(inner, "Giganews");
            var second = NntpByteCountingStream.Wrap(first, "Eweka");
            Assert.Same(first, second);
        }

        [Fact]
        public void DetachInner_releases_cleartext_without_disposing_it()
        {
            using var inner = new MemoryStream();
            var counted = (NntpByteCountingStream)NntpByteCountingStream.Wrap(inner, "Giganews");
            using var detached = counted.DetachInner();
            Assert.Same(inner, detached);
            Assert.Throws<ObjectDisposedException>(() => counted.Flush());
            detached.WriteByte(1);
            detached.Dispose();
        }

        private sealed class PartialReadStream(byte[] payload, int maxPerRead) : Stream
        {
            private int _offset;

            public override bool CanRead => true;

            public override bool CanSeek => false;

            public override bool CanWrite => false;

            public override long Length => throw new NotSupportedException();

            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            public override void Flush()
            {
            }

            public override int Read(byte[] buffer, int offset, int count) =>
                throw new NotSupportedException();

            public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                if (_offset >= payload.Length)
                {
                    return ValueTask.FromResult(0);
                }

                var n = Math.Min(Math.Min(maxPerRead, buffer.Length), payload.Length - _offset);
                payload.AsSpan(_offset, n).CopyTo(buffer.Span);
                _offset += n;
                return ValueTask.FromResult(n);
            }

            public override void Write(byte[] buffer, int offset, int count) =>
                throw new NotSupportedException();

            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

            public override void SetLength(long value) => throw new NotSupportedException();
        }

        private sealed class ThrowingWriteStream : Stream
        {
            public override bool CanRead => false;

            public override bool CanSeek => false;

            public override bool CanWrite => true;

            public override long Length => throw new NotSupportedException();

            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            public override void Flush()
            {
            }

            public override int Read(byte[] buffer, int offset, int count) =>
                throw new NotSupportedException();

            public override void Write(byte[] buffer, int offset, int count) =>
                throw new NotSupportedException();

            public override ValueTask WriteAsync(
                ReadOnlyMemory<byte> buffer,
                CancellationToken cancellationToken = default) =>
                ValueTask.FromException(new IOException("write failed"));

            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

            public override void SetLength(long value) => throw new NotSupportedException();
        }

        private sealed class ThrowingReadStream : Stream
        {
            public override bool CanRead => true;

            public override bool CanSeek => false;

            public override bool CanWrite => false;

            public override long Length => throw new NotSupportedException();

            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            public override void Flush()
            {
            }

            public override int Read(byte[] buffer, int offset, int count) =>
                throw new NotSupportedException();

            public override ValueTask<int> ReadAsync(
                Memory<byte> buffer,
                CancellationToken cancellationToken = default) =>
                ValueTask.FromException<int>(new IOException("read failed"));

            public override void Write(byte[] buffer, int offset, int count) =>
                throw new NotSupportedException();

            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

            public override void SetLength(long value) => throw new NotSupportedException();
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private static double CounterValue(string text, string metricName, string backbone)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*backbone=""{Regex.Escape(backbone)}""[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            return match.Success
                ? double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture)
                : 0;
        }
    }
}
