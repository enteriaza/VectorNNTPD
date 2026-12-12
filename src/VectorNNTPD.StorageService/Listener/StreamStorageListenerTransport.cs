using System.Diagnostics;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Stream adapter that applies the configured I/O no-progress timeout to each read or write.
    /// </summary>
    /// <remarks>
    /// Retained for timeout / TLS-thread cost instrumentation tests. Production Storage sessions
    /// consume <see cref="VectorNNTPD.Common.Networking.Transport.INntpConnection"/> pipes via
    /// <see cref="NntpConnectionStorageListenerTransport"/>.
    /// Successive reads reuse one timeout source, and successive writes reuse another.
    /// One read may overlap one write. Two overlapping reads, or two overlapping writes, are not supported.
    /// </remarks>
    public sealed class StreamStorageListenerTransport : IAsyncDisposable
    {
        /// <summary>Inner stream that performs the actual read/write.</summary>
        private readonly Stream _stream;

        /// <summary>No-progress timeout applied to each read or write.</summary>
        private readonly TimeSpan _ioProgressTimeout;

        /// <summary>When <see langword="true"/>, dispose does not dispose <see cref="_stream"/>.</summary>
        private readonly bool _leaveInnerStreamOpen;

        /// <summary>Serializes rent/reset of the reusable read timeout source.</summary>
        private readonly object _readTimeoutGate = new();

        /// <summary>Serializes rent/reset of the reusable write timeout source.</summary>
        private readonly object _writeTimeoutGate = new();

        /// <summary>Reusable CTS for successive reads when the caller token is unchanged.</summary>
        private CancellationTokenSource? _readTimeout;

        /// <summary>Caller token associated with <see cref="_readTimeout"/>.</summary>
        private CancellationToken _readTimeoutCaller;

        /// <summary>Reusable CTS for successive writes when the caller token is unchanged.</summary>
        private CancellationTokenSource? _writeTimeout;

        /// <summary>Caller token associated with <see cref="_writeTimeout"/>.</summary>
        private CancellationToken _writeTimeoutCaller;

        /// <summary>Non-zero while the read no-progress timer is suspended (TAKETHIS backpressure).</summary>
        private int _suspendReadProgress;

        /// <summary>1 after dispose has released timeout sources and optionally the stream.</summary>
        private int _disposed;

        // Process-wide bench counters. Updated only from static helpers so concurrent transports
        // share one Interlocked total without instance methods writing static fields directly.

        /// <summary>Process-wide stopwatch ticks spent arming read timeouts.</summary>
        private static long _ioTimeoutTicks;

        /// <summary>Process-wide stopwatch ticks spent inside inner-stream reads.</summary>
        private static long _streamReadTicks;

        /// <summary>Read calls that resumed on the same OS thread.</summary>
        private static long _readSameThreadCount;

        /// <summary>Read calls that resumed on a different OS thread.</summary>
        private static long _readHopCount;

        /// <summary>Elapsed stopwatch ticks for hopped reads.</summary>
        private static long _readHopElapsedTicks;

        /// <summary>Elapsed stopwatch ticks for same-thread reads.</summary>
        private static long _readSameThreadElapsedTicks;

        /// <summary>Same-thread read CPU in 100 ns units.</summary>
        private static long _readSameThreadCpu100Ns;

        /// <summary>Write calls that resumed on the same OS thread.</summary>
        private static long _serverWriteSameThreadCount;

        /// <summary>Write calls that resumed on a different OS thread.</summary>
        private static long _serverWriteHopCount;

        /// <summary>Elapsed stopwatch ticks for hopped writes.</summary>
        private static long _serverWriteHopElapsedTicks;

        /// <summary>Elapsed stopwatch ticks for same-thread writes.</summary>
        private static long _serverWriteSameThreadElapsedTicks;

        /// <summary>Same-thread write CPU in 100 ns units.</summary>
        private static long _serverWriteSameThreadCpu100Ns;

        /// <summary>Clears the timeout-setup and stream-read split. Does not change I/O.</summary>
        internal static void ResetIoSplit()
        {
            Interlocked.Exchange(ref _ioTimeoutTicks, 0);
            Interlocked.Exchange(ref _streamReadTicks, 0);
            Interlocked.Exchange(ref _readSameThreadCount, 0);
            Interlocked.Exchange(ref _readHopCount, 0);
            Interlocked.Exchange(ref _readHopElapsedTicks, 0);
            Interlocked.Exchange(ref _readSameThreadElapsedTicks, 0);
            Interlocked.Exchange(ref _readSameThreadCpu100Ns, 0);
            Interlocked.Exchange(ref _serverWriteSameThreadCount, 0);
            Interlocked.Exchange(ref _serverWriteHopCount, 0);
            Interlocked.Exchange(ref _serverWriteHopElapsedTicks, 0);
            Interlocked.Exchange(ref _serverWriteSameThreadElapsedTicks, 0);
            Interlocked.Exchange(ref _serverWriteSameThreadCpu100Ns, 0);
        }

        /// <summary>
        /// Gets elapsed time spent arming the no-progress timeout and elapsed time inside the inner stream read.
        /// The two intervals do not overlap. Neither is CPU time.
        /// </summary>
        internal static (double TimeoutSetupSeconds, double StreamReadSeconds) ReadIoSplit()
        {
            return (
                Volatile.Read(ref _ioTimeoutTicks) / (double)Stopwatch.Frequency,
                Volatile.Read(ref _streamReadTicks) / (double)Stopwatch.Frequency);
        }

        /// <summary>
        /// Gets same-thread TLS cost. CPU is only summed when the call resumed on the thread that started it.
        /// </summary>
        internal static TlsThreadCost ReadTlsThreadCost()
        {
            return new TlsThreadCost(
                Volatile.Read(ref _readSameThreadCount),
                Volatile.Read(ref _readHopCount),
                Volatile.Read(ref _readHopElapsedTicks) / (double)Stopwatch.Frequency,
                Volatile.Read(ref _readSameThreadElapsedTicks) / (double)Stopwatch.Frequency,
                Volatile.Read(ref _readSameThreadCpu100Ns) / 10_000_000d,
                Volatile.Read(ref _serverWriteSameThreadCount),
                Volatile.Read(ref _serverWriteHopCount),
                Volatile.Read(ref _serverWriteHopElapsedTicks) / (double)Stopwatch.Frequency,
                Volatile.Read(ref _serverWriteSameThreadElapsedTicks) / (double)Stopwatch.Frequency,
                Volatile.Read(ref _serverWriteSameThreadCpu100Ns) / 10_000_000d);
        }

        /// <summary>Same-thread TLS read and write cost. Hop counts are calls whose resume thread differed.</summary>
        /// <param name="ReadSameThread">Read calls that resumed on the start OS thread.</param>
        /// <param name="ReadHops">Read calls that resumed on a different OS thread.</param>
        /// <param name="ReadHopSeconds">Elapsed seconds for hopped reads.</param>
        /// <param name="ReadSameThreadSeconds">Elapsed seconds for same-thread reads.</param>
        /// <param name="ReadSameThreadCpuSeconds">CPU seconds attributed to same-thread reads.</param>
        /// <param name="WriteSameThread">Write calls that resumed on the start OS thread.</param>
        /// <param name="WriteHops">Write calls that resumed on a different OS thread.</param>
        /// <param name="WriteHopSeconds">Elapsed seconds for hopped writes.</param>
        /// <param name="WriteSameThreadSeconds">Elapsed seconds for same-thread writes.</param>
        /// <param name="WriteSameThreadCpuSeconds">CPU seconds attributed to same-thread writes.</param>
        internal readonly record struct TlsThreadCost(
            long ReadSameThread,
            long ReadHops,
            double ReadHopSeconds,
            double ReadSameThreadSeconds,
            double ReadSameThreadCpuSeconds,
            long WriteSameThread,
            long WriteHops,
            double WriteHopSeconds,
            double WriteSameThreadSeconds,
            double WriteSameThreadCpuSeconds);

        /// <summary>Adds timeout-arming elapsed ticks to the process-wide I/O split.</summary>
        /// <param name="elapsedTicks">Stopwatch ticks spent arming the timeout.</param>
        private static void NoteIoTimeoutTicks(long elapsedTicks) =>
            Interlocked.Add(ref _ioTimeoutTicks, elapsedTicks);

        /// <summary>Adds inner-stream read elapsed ticks to the process-wide I/O split.</summary>
        /// <param name="elapsedTicks">Stopwatch ticks spent inside the stream read.</param>
        private static void NoteStreamReadTicks(long elapsedTicks) =>
            Interlocked.Add(ref _streamReadTicks, elapsedTicks);

        /// <summary>
        /// Records TLS read cost. Same-thread CPU is counted only when resume stays on the start thread.
        /// </summary>
        /// <param name="threadId">OS thread id captured before the await.</param>
        /// <param name="cpuKernel">Kernel time (100 ns) before the await.</param>
        /// <param name="cpuUser">User time (100 ns) before the await.</param>
        /// <param name="elapsedTicks">Stopwatch ticks for the read.</param>
        private static void NoteReadTlsThreadCost(int threadId, long cpuKernel, long cpuUser, long elapsedTicks)
        {
            var after = ThreadCpuTimes.Capture();
            if (threadId != 0 && threadId == ThreadCpuTimes.CurrentThreadId)
            {
                Interlocked.Increment(ref _readSameThreadCount);
                Interlocked.Add(ref _readSameThreadElapsedTicks, elapsedTicks);
                var cpu = (after.Kernel - cpuKernel) + (after.User - cpuUser);
                if (cpu > 0)
                {
                    Interlocked.Add(ref _readSameThreadCpu100Ns, cpu);
                }
            }
            else
            {
                Interlocked.Increment(ref _readHopCount);
                Interlocked.Add(ref _readHopElapsedTicks, elapsedTicks);
            }
        }

        /// <summary>
        /// Records TLS write cost. Same-thread CPU is counted only when resume stays on the start thread.
        /// </summary>
        /// <param name="threadId">OS thread id captured before the await.</param>
        /// <param name="cpuKernel">Kernel time (100 ns) before the await.</param>
        /// <param name="cpuUser">User time (100 ns) before the await.</param>
        /// <param name="elapsedTicks">Stopwatch ticks for the write.</param>
        private static void NoteWriteTlsThreadCost(int threadId, long cpuKernel, long cpuUser, long elapsedTicks)
        {
            var after = ThreadCpuTimes.Capture();
            if (threadId != 0 && threadId == ThreadCpuTimes.CurrentThreadId)
            {
                Interlocked.Increment(ref _serverWriteSameThreadCount);
                Interlocked.Add(ref _serverWriteSameThreadElapsedTicks, elapsedTicks);
                var cpu = (after.Kernel - cpuKernel) + (after.User - cpuUser);
                if (cpu > 0)
                {
                    Interlocked.Add(ref _serverWriteSameThreadCpu100Ns, cpu);
                }
            }
            else
            {
                Interlocked.Increment(ref _serverWriteHopCount);
                Interlocked.Add(ref _serverWriteHopElapsedTicks, elapsedTicks);
            }
        }

        /// <summary>Initializes a stream-backed transport.</summary>
        /// <param name="stream">Inner stream.</param>
        /// <param name="ioProgressTimeout">No-progress timeout for each read or write.</param>
        /// <param name="leaveInnerStreamOpen">When <see langword="true"/>, dispose leaves <paramref name="stream"/> open.</param>
        public StreamStorageListenerTransport(Stream stream, TimeSpan ioProgressTimeout, bool leaveInnerStreamOpen = false)
        {
            ArgumentNullException.ThrowIfNull(stream);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(ioProgressTimeout, TimeSpan.Zero);
            _stream = stream;
            _ioProgressTimeout = ioProgressTimeout;
            _leaveInnerStreamOpen = leaveInnerStreamOpen;
        }

        /// <summary>
        /// Reads from the inner stream under the no-progress timeout, optionally suspended for backpressure.
        /// </summary>
        /// <param name="buffer">Destination buffer.</param>
        /// <param name="cancellationToken">Caller cancellation linked into the timeout source.</param>
        /// <returns>Octets read from the stream.</returns>
        /// <exception cref="TimeoutException">No progress within <see cref="_ioProgressTimeout"/>.</exception>
        public async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            var timeoutStarted = Stopwatch.GetTimestamp();
            CancellationTokenSource timeoutCts;
            lock (_readTimeoutGate)
            {
                timeoutCts = RentIoTimeout(ref _readTimeout, ref _readTimeoutCaller, cancellationToken);
                if (_suspendReadProgress != 0)
                {
                    timeoutCts.CancelAfter(Timeout.InfiniteTimeSpan);
                }
            }

            NoteIoTimeoutTicks(Stopwatch.GetTimestamp() - timeoutStarted);
            try
            {
                var threadId = ThreadCpuTimes.CurrentThreadId;
                var cpu = ThreadCpuTimes.Capture();
                var streamStarted = Stopwatch.GetTimestamp();
                var read = await _stream.ReadAsync(buffer, timeoutCts.Token).ConfigureAwait(false);
                var elapsed = Stopwatch.GetTimestamp() - streamStarted;
                NoteStreamReadTicks(elapsed);
                NoteReadTlsThreadCost(threadId, cpu.Kernel, cpu.User, elapsed);
                return read;
            }
            catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"Storage NNTP transport read exceeded no-progress timeout of {_ioProgressTimeout}.");
            }
        }

        /// <summary>Writes to the inner stream under the no-progress timeout.</summary>
        /// <param name="buffer">Octets to write; empty returns zero without I/O.</param>
        /// <param name="cancellationToken">Caller cancellation linked into the timeout source.</param>
        /// <returns>Number of octets written (<paramref name="buffer"/> length).</returns>
        /// <exception cref="TimeoutException">No progress within <see cref="_ioProgressTimeout"/>.</exception>
        public async ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            if (buffer.IsEmpty)
            {
                return 0;
            }

            CancellationTokenSource timeoutCts;
            lock (_writeTimeoutGate)
            {
                timeoutCts = RentIoTimeout(ref _writeTimeout, ref _writeTimeoutCaller, cancellationToken);
            }
            try
            {
                var threadId = ThreadCpuTimes.CurrentThreadId;
                var cpu = ThreadCpuTimes.Capture();
                var started = Stopwatch.GetTimestamp();
                await _stream.WriteAsync(buffer, timeoutCts.Token).ConfigureAwait(false);
                NoteWriteTlsThreadCost(threadId, cpu.Kernel, cpu.User, Stopwatch.GetTimestamp() - started);
                return buffer.Length;
            }
            catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"Storage NNTP transport write exceeded no-progress timeout of {_ioProgressTimeout}.");
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            CancellationTokenSource? readTimeout;
            CancellationTokenSource? writeTimeout;
            lock (_readTimeoutGate)
            {
                readTimeout = _readTimeout;
                _readTimeout = null;
            }

            lock (_writeTimeoutGate)
            {
                writeTimeout = _writeTimeout;
                _writeTimeout = null;
            }

            readTimeout?.Dispose();
            writeTimeout?.Dispose();
            if (!_leaveInnerStreamOpen)
            {
                await _stream.DisposeAsync().ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Suspends or resumes the outstanding read no-progress timer (for example during TAKETHIS capacity waits).
        /// </summary>
        /// <param name="suspended"><see langword="true"/> to disarm the read timer; <see langword="false"/> to re-arm it.</param>
        public void SetReadProgressSuspended(bool suspended)
        {
            lock (_readTimeoutGate)
            {
                var next = suspended ? 1 : 0;
                if (_suspendReadProgress == next || Volatile.Read(ref _disposed) == 1)
                {
                    return;
                }

                _suspendReadProgress = next;
                var timeout = _readTimeout;
                if (timeout is null)
                {
                    return;
                }

                try
                {
                    timeout.CancelAfter(suspended ? Timeout.InfiniteTimeSpan : _ioProgressTimeout);
                }
                catch (ObjectDisposedException ex)
                {
                    // CancelAfter after Dispose races with SetReadProgressSuspended.
                    ExpectedException.Ignore(ex);
                }
            }
        }

        /// <summary>
        /// Reuses one timeout source for successive operations of the same direction.
        /// Caller holds the gate for that direction. Read and write never share a source.
        /// </summary>
        /// <param name="slot">Reusable CTS slot for this direction.</param>
        /// <param name="caller">Caller token previously associated with <paramref name="slot"/>.</param>
        /// <param name="cancellationToken">Current caller token.</param>
        /// <returns>Armed timeout source linked to <paramref name="cancellationToken"/>.</returns>
        private CancellationTokenSource RentIoTimeout(
            ref CancellationTokenSource? slot,
            ref CancellationToken caller,
            CancellationToken cancellationToken)
        {
            var timeout = slot;
            if (timeout is null || caller != cancellationToken || !timeout.TryReset())
            {
                timeout?.Dispose();
                timeout = cancellationToken.CanBeCanceled
                    ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
                    : new CancellationTokenSource();
                slot = timeout;
                caller = cancellationToken;
            }

            timeout.CancelAfter(_ioProgressTimeout);
            return timeout;
        }
    }
}
