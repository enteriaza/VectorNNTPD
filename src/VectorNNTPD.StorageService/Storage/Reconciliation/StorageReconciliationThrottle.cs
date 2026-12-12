using System.Diagnostics;
using System.Runtime.InteropServices;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>Per-worker sequential read pacing and optional background thread priority.</summary>
    internal sealed class StorageReconciliationThrottle : IDisposable
    {
        private readonly StorageReconciliationOptions _options;
        private readonly Stopwatch _window = Stopwatch.StartNew();
        private long _bytesInWindow;
        private int _backgroundPriorityArmed;

        public StorageReconciliationThrottle(StorageReconciliationOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            _options = options;
        }

        /// <summary>Bytes accounted in the current pacing window (per-worker; tests).</summary>
        public long BytesInWindow => Volatile.Read(ref _bytesInWindow);

        /// <summary>Configured per-worker budget mirrored for diagnostics.</summary>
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
            catch (Exception)
            {
                // Best-effort; foreground correctness must not depend on priority.
            }
        }

        /// <summary>Accounts <paramref name="bytes"/> and delays to honour <see cref="StorageReconciliationOptions.MaxBytesPerSecond"/>.</summary>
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
                catch (Exception)
                {
                }
            }

            try
            {
                Thread.CurrentThread.Priority = ThreadPriority.Normal;
            }
            catch (Exception)
            {
            }
        }

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern IntPtr GetCurrentThread();

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern int SetThreadPriority(IntPtr hThread, int nPriority);
    }
}
