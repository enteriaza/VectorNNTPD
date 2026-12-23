using System.Diagnostics;
using System.Runtime.InteropServices;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>Per-worker sequential read pacing and optional background thread priority.</summary>
    /// <remarks>
    /// Soft byte-rate budget is per worker (not a measured pool throughput). Used only by
    /// read-only discrepancy detection; does not mutate storage.
    /// </remarks>
    internal sealed class StorageReconciliationThrottle : IDisposable
    {
        /// <summary>Bound reconciliation options (rate and pause knobs).</summary>
        private readonly StorageReconciliationOptions _options;

        /// <summary>Elapsed window for soft rate accounting.</summary>
        private readonly Stopwatch _window = Stopwatch.StartNew();

        /// <summary>Bytes accounted in the current pacing window.</summary>
        private long _bytesInWindow;

        /// <summary>1 when OS background priority has been armed for this thread.</summary>
        private int _backgroundPriorityArmed;

        /// <summary>Creates a throttle for one worker.</summary>
        /// <param name="options">Reconciliation options.</param>
        public StorageReconciliationThrottle(StorageReconciliationOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            _options = options;
        }

        /// <summary>Bytes accounted in the current pacing window (per-worker; tests).</summary>
        /// <value>Accumulated bytes since the last window restart.</value>
        public long BytesInWindow => Volatile.Read(ref _bytesInWindow);

        /// <summary>Configured per-worker budget mirrored for diagnostics.</summary>
        /// <value><see cref="StorageReconciliationOptions.MaxBytesPerSecond"/>.</value>
        public long MaxBytesPerSecond => _options.MaxBytesPerSecond;

        /// <summary>Arms OS background priority for the current thread when configured and supported.</summary>
        public void EnterBackgroundPriority()
        {
            if (!_options.UseBackgroundThreadPriority || Volatile.Read(ref _backgroundPriorityArmed) == 1)
            {
                return;
            }

            try
            {
                Thread.CurrentThread.Priority = ThreadPriority.BelowNormal;
                if (OperatingSystem.IsWindows())
                {
                    // THREAD_MODE_BACKGROUND_BEGIN = 0x00010000
                    _ = SetThreadPriority(GetCurrentThread(), 0x00010000);
                }

                Volatile.Write(ref _backgroundPriorityArmed, 1);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort; foreground correctness must not depend on priority.
            }
        }

        /// <summary>Accounts <paramref name="bytes"/> and delays to honour <see cref="StorageReconciliationOptions.MaxBytesPerSecond"/>.</summary>
        /// <param name="bytes">Bytes just read (negative treated as zero).</param>
        /// <param name="cancellationToken">Cancels pacing delays.</param>
        public async ValueTask PaceAsync(long bytes, CancellationToken cancellationToken)
        {
            if (bytes < 0)
            {
                bytes = 0;
            }

            Interlocked.Add(ref _bytesInWindow, bytes);

            var max = _options.MaxBytesPerSecond;
            if (max > 0)
            {
                var elapsed = _window.Elapsed;
                if (elapsed < TimeSpan.FromMilliseconds(50))
                {
                    elapsed = TimeSpan.FromMilliseconds(50);
                }

                var allowed = max * elapsed.TotalSeconds;
                var used = Volatile.Read(ref _bytesInWindow);
                if (used > allowed)
                {
                    var over = used - allowed;
                    var delaySeconds = over / max;
                    var delay = TimeSpan.FromSeconds(Math.Clamp(delaySeconds, 0.001, 5.0));
                    await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                }

                if (_window.Elapsed >= TimeSpan.FromSeconds(1))
                {
                    _window.Restart();
                    Interlocked.Exchange(ref _bytesInWindow, 0);
                }
            }

            var pause = _options.PauseBetweenFiles;
            if (pause > TimeSpan.Zero)
            {
                await Task.Delay(pause, cancellationToken).ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _backgroundPriorityArmed, 0) == 1 && OperatingSystem.IsWindows())
            {
                try
                {
                    // THREAD_MODE_BACKGROUND_END = 0x00020000
                    _ = SetThreadPriority(GetCurrentThread(), 0x00020000);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            try
            {
                Thread.CurrentThread.Priority = ThreadPriority.Normal;
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }

        /// <summary>Windows: returns a handle to the calling thread.</summary>
        /// <returns>Pseudo-handle for the current thread.</returns>
        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern IntPtr GetCurrentThread();

        /// <summary>Windows: sets thread priority / background mode flags.</summary>
        /// <param name="hThread">Thread handle.</param>
        /// <param name="nPriority">Priority or mode constant.</param>
        /// <returns>Non-zero on success.</returns>
        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern int SetThreadPriority(IntPtr hThread, int nPriority);
    }
}
