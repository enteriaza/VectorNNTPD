using VectorNNTPD.StorageService.Listener;

namespace VectorNNTPD.StorageService.Tests.Listener
{
    /// <summary>
    /// xUnit collection that serializes process-wide I/O and TLS sample counters on
    /// <see cref="StreamStorageListenerTransport"/> so listener or placement tests that construct
    /// the same type cannot race these measurements.
    /// </summary>
    [CollectionDefinition("StorageNntpTransportCounters", DisableParallelization = true)]
    public sealed class StorageNntpTransportCountersCollection
    {
    }

    /// <summary>
    /// Verifies idle-progress timeouts, suspension, cancellation distinction, and process-wide I/O
    /// counter isolation for <see cref="StreamStorageListenerTransport"/>.
    /// </summary>
    [Collection("StorageNntpTransportCounters")]
    public sealed class StorageNntpTransportTimeoutTests
    {
        /// <summary>
        /// Asserts consecutive reads that complete immediately each return one octet without timing out.
        /// </summary>
        [Fact]
        public async Task Successive_reads_complete()
        {
            await using var transport = new StreamStorageListenerTransport(new ScriptedStream(2), TimeSpan.FromSeconds(2));
            Assert.Equal(1, await transport.ReadAsync(new byte[4], CancellationToken.None));
            Assert.Equal(1, await transport.ReadAsync(new byte[4], CancellationToken.None));
        }

        /// <summary>
        /// Asserts that after one successful read, a subsequent stalled read still surfaces
        /// <see cref="TimeoutException"/> when no progress arrives within the idle timeout.
        /// </summary>
        [Fact]
        public async Task Second_stalled_read_still_times_out_after_a_successful_read()
        {
            await using var transport = new StreamStorageListenerTransport(new ScriptedStream(1), TimeSpan.FromMilliseconds(80));
            Assert.Equal(1, await transport.ReadAsync(new byte[4], CancellationToken.None));
            await Assert.ThrowsAsync<TimeoutException>(async () =>
                await transport.ReadAsync(new byte[4], CancellationToken.None));
        }

        /// <summary>
        /// Asserts a write issued while a read is blocked does not cancel that read; the read completes
        /// only after the underlying stream releases octets.
        /// </summary>
        [Fact]
        public async Task Write_during_a_blocked_read_does_not_cancel_the_read()
        {
            var stream = new HoldThenReleaseStream();
            await using var transport = new StreamStorageListenerTransport(stream, TimeSpan.FromSeconds(2));
            var read = transport.ReadAsync(new byte[4], CancellationToken.None).AsTask();
            await stream.ReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await transport.WriteAsync(new byte[] { 9, 8, 7 }, CancellationToken.None);
            Assert.False(read.IsCompleted);
            Assert.Equal(3, stream.Written);
            stream.ReleaseRead(1);
            Assert.Equal(1, await read.WaitAsync(TimeSpan.FromSeconds(2)));
        }

        /// <summary>
        /// Asserts <see cref="StreamStorageListenerTransport.SetReadProgressSuspended"/> prevents idle
        /// timeout until suspension is cleared, after which a still-stalled read times out.
        /// </summary>
        [Fact]
        public async Task Suspended_read_does_not_time_out_until_resumed()
        {
            var stream = new HoldThenReleaseStream();
            await using var transport = new StreamStorageListenerTransport(stream, TimeSpan.FromMilliseconds(80));
            var read = transport.ReadAsync(new byte[4], CancellationToken.None).AsTask();
            await stream.ReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            transport.SetReadProgressSuspended(true);

            // The delay is the subject: a suspended read must outlive the no-progress timeout.
            await Task.Delay(TimeSpan.FromMilliseconds(200));
            Assert.False(read.IsCompleted);
            transport.SetReadProgressSuspended(false);
            await Assert.ThrowsAsync<TimeoutException>(() => read);
        }

        /// <summary>
        /// Asserts a stalled write times out independently while a suspended read remains unfinished
        /// and later completes successfully once the stream releases data.
        /// </summary>
        [Fact]
        public async Task Stalled_write_times_out_without_cancelling_a_suspended_read()
        {
            var stream = new HoldThenReleaseStream { BlockWrites = true };
            await using var transport = new StreamStorageListenerTransport(stream, TimeSpan.FromMilliseconds(80));
            var read = transport.ReadAsync(new byte[4], CancellationToken.None).AsTask();
            await stream.ReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            transport.SetReadProgressSuspended(true);
            await Assert.ThrowsAsync<TimeoutException>(async () =>
                await transport.WriteAsync(new byte[] { 1, 2, 3 }, CancellationToken.None));
            Assert.False(read.IsCompleted);
            stream.ReleaseRead(1);
            Assert.Equal(1, await read.WaitAsync(TimeSpan.FromSeconds(2)));
        }

        /// <summary>
        /// Asserts caller cancellation surfaces as <see cref="OperationCanceledException"/> rather than
        /// an idle <see cref="TimeoutException"/>.
        /// </summary>
        [Fact]
        public async Task Caller_cancellation_is_not_reported_as_an_idle_timeout()
        {
            await using var transport = new StreamStorageListenerTransport(new ScriptedStream(0), TimeSpan.FromSeconds(30));
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(80));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await transport.ReadAsync(new byte[4], cts.Token));
        }

        /// <summary>
        /// Asserts two transports keep independent lifecycle/timeout state while sharing process-wide
        /// I/O split and TLS thread-cost counters, and that <see cref="StreamStorageListenerTransport.ResetIoSplit"/>
        /// clears those counters.
        /// </summary>
        [Fact]
        public async Task Independent_transports_keep_separate_timeout_state_and_share_process_io_counters()
        {
            StreamStorageListenerTransport.ResetIoSplit();
            await using var left = new StreamStorageListenerTransport(new ScriptedStream(2), TimeSpan.FromSeconds(2));
            var rightStream = new MemoryStream();
            rightStream.Write([1, 2, 3]);
            rightStream.Position = 0;
            await using var right = new StreamStorageListenerTransport(rightStream, TimeSpan.FromSeconds(2));

            Assert.Equal(1, await left.ReadAsync(new byte[4], CancellationToken.None));
            Assert.Equal(3, await right.ReadAsync(new byte[4], CancellationToken.None));
            await right.WriteAsync(new byte[] { 9 }, CancellationToken.None);

            var (timeoutSeconds, streamReadSeconds) = StreamStorageListenerTransport.ReadIoSplit();
            Assert.True(timeoutSeconds >= 0);
            Assert.True(streamReadSeconds >= 0);
            Assert.True(timeoutSeconds + streamReadSeconds > 0);

            var tls = StreamStorageListenerTransport.ReadTlsThreadCost();
            Assert.True(tls.ReadSameThread + tls.ReadHops >= 2);
            Assert.True(tls.WriteSameThread + tls.WriteHops >= 1);

            await left.DisposeAsync();
            Assert.Equal(0, await right.ReadAsync(new byte[4], CancellationToken.None));

            StreamStorageListenerTransport.ResetIoSplit();
            var afterReset = StreamStorageListenerTransport.ReadIoSplit();
            Assert.Equal(0, afterReset.TimeoutSetupSeconds);
            Assert.Equal(0, afterReset.StreamReadSeconds);
        }

        /// <summary>
        /// Asserts concurrent reads on separate transports do not corrupt instance lifecycle and that
        /// process-wide TLS read samples equal exactly sixteen when this collection disables parallelization.
        /// </summary>
        [Fact]
        public async Task Concurrent_reads_on_separate_transports_do_not_corrupt_instance_lifecycle()
        {
            StreamStorageListenerTransport.ResetIoSplit();
            await using var left = new StreamStorageListenerTransport(new ScriptedStream(8), TimeSpan.FromSeconds(2));
            await using var right = new StreamStorageListenerTransport(new ScriptedStream(8), TimeSpan.FromSeconds(2));

            for (var i = 0; i < 8; i++)
            {
                var pair = await Task.WhenAll(
                    left.ReadAsync(new byte[4], CancellationToken.None).AsTask(),
                    right.ReadAsync(new byte[4], CancellationToken.None).AsTask());
                Assert.Equal(1, pair[0]);
                Assert.Equal(1, pair[1]);
            }

            var tls = StreamStorageListenerTransport.ReadTlsThreadCost();
            // Exact sample count: this collection disables parallelization so other tests cannot
            // increment the process-wide counters between ResetIoSplit and this assert.
            Assert.Equal(16, tls.ReadSameThread + tls.ReadHops);
        }

        /// <summary>
        /// Test stream that returns a fixed number of immediate one-byte reads, then stalls until cancelled.
        /// </summary>
        private sealed class ScriptedStream : Stream
        {
            /// <summary>Number of immediate successful reads before the stream stalls forever.</summary>
            private readonly int _immediateReads;

            /// <summary>Count of <see cref="ReadAsync(Memory{byte}, CancellationToken)"/> invocations so far.</summary>
            private int _reads;

            /// <summary>Creates a stream that completes <paramref name="immediateReads"/> reads then awaits cancellation.</summary>
            /// <param name="immediateReads">How many one-byte reads succeed before infinite delay.</param>
            public ScriptedStream(int immediateReads) => _immediateReads = immediateReads;

            /// <inheritdoc />
            public override bool CanRead => true;

            /// <inheritdoc />
            public override bool CanSeek => false;

            /// <inheritdoc />
            public override bool CanWrite => false;

            /// <inheritdoc />
            public override long Length => throw new NotSupportedException();

            /// <inheritdoc />
            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            /// <inheritdoc />
            public override void Flush()
            {
            }

            /// <inheritdoc />
            public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

            /// <inheritdoc />
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

            /// <inheritdoc />
            public override void SetLength(long value) => throw new NotSupportedException();

            /// <inheritdoc />
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

            /// <summary>
            /// Returns one byte for each of the first <see cref="_immediateReads"/> calls; later calls
            /// delay until <paramref name="cancellationToken"/> is cancelled.
            /// </summary>
            /// <param name="buffer">Destination buffer; the first byte is set to <c>1</c> on success.</param>
            /// <param name="cancellationToken">Cancels a stalled read.</param>
            /// <returns>One on immediate success; otherwise never completes unless cancelled.</returns>
            public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                if (_reads++ < _immediateReads)
                {
                    buffer.Span[0] = 1;
                    return 1;
                }

                await Task.Delay(Timeout.Infinite, cancellationToken);
                return 0;
            }
        }

        /// <summary>
        /// Test stream that blocks reads until <see cref="ReleaseRead"/> and optionally blocks writes forever.
        /// </summary>
        private sealed class HoldThenReleaseStream : Stream
        {
            /// <summary>Signaled when the test releases the blocked read with a chosen byte.</summary>
            private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Byte value returned after <see cref="ReleaseRead"/>.</summary>
            private int _releaseByte;

            /// <summary>Completes when a read has entered the hold path so the test can coordinate.</summary>
            public TaskCompletionSource ReadEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Total octets accepted by successful write paths.</summary>
            public int Written { get; private set; }

            /// <summary>When true, writes delay until cancellation instead of accepting bytes.</summary>
            public bool BlockWrites { get; init; }

            /// <summary>Releases a held read so it returns <paramref name="value"/> as one octet.</summary>
            /// <param name="value">Byte written into the read buffer.</param>
            public void ReleaseRead(int value)
            {
                _releaseByte = value;
                _release.TrySetResult();
            }

            /// <inheritdoc />
            public override bool CanRead => true;

            /// <inheritdoc />
            public override bool CanSeek => false;

            /// <inheritdoc />
            public override bool CanWrite => true;

            /// <inheritdoc />
            public override long Length => throw new NotSupportedException();

            /// <inheritdoc />
            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            /// <inheritdoc />
            public override void Flush()
            {
            }

            /// <inheritdoc />
            public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

            /// <inheritdoc />
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

            /// <inheritdoc />
            public override void SetLength(long value) => throw new NotSupportedException();

            /// <summary>
            /// Accepts write octets unless <see cref="BlockWrites"/> is set, in which case the sync path is unsupported.
            /// </summary>
            /// <param name="buffer">Source buffer.</param>
            /// <param name="offset">Start offset.</param>
            /// <param name="count">Octet count.</param>
            public override void Write(byte[] buffer, int offset, int count)
            {
                if (BlockWrites)
                {
                    throw new NotSupportedException();
                }

                Written += count;
            }

            /// <summary>
            /// Signals <see cref="ReadEntered"/> then waits for <see cref="ReleaseRead"/> before returning one byte.
            /// </summary>
            /// <param name="buffer">Destination buffer.</param>
            /// <param name="cancellationToken">Cancels the hold wait.</param>
            /// <returns>Always one after release.</returns>
            public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                ReadEntered.TrySetResult();
                await _release.Task.WaitAsync(cancellationToken);
                buffer.Span[0] = (byte)_releaseByte;
                return 1;
            }

            /// <summary>
            /// Counts written octets, or delays forever when <see cref="BlockWrites"/> is true so write idle timeout can fire.
            /// </summary>
            /// <param name="buffer">Source octets.</param>
            /// <param name="cancellationToken">Cancels a blocked write.</param>
            public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
            {
                if (BlockWrites)
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                    return;
                }

                Written += buffer.Length;
            }
        }
    }
}
