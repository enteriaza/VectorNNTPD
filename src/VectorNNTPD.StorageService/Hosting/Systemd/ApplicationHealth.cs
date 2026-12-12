using VectorNNTPD.Common.Core;

namespace VectorNNTPD.StorageService.Hosting.Systemd
{
    /// <summary>
    /// Application health used for systemd watchdog decisions.
    /// </summary>
    /// <remarks>
    /// Health requires both Common lifecycle steady-state and a served TLS certificate that is currently
    /// within its validity window. Certificate observations come from Common ACME via
    /// <c>IAcmeCertificateObservation</c>; each <see cref="IsHealthyForWatchdog"/> read re-checks recorded
    /// not-before/not-after against the injected clock so expiry fails closed without waiting for the next
    /// ACME renewal interval. On-disk PFX presence is not consulted.
    /// <para>
    /// The lifecycle is held as <see cref="Lazy{T}"/> so ACME observation can resolve this type while the
    /// application-service graph (which includes ACME) is still being constructed.
    /// </para>
    /// </remarks>
    public sealed class ApplicationHealth : IApplicationHealth
    {
        /// <summary>Application lifecycle whose Running / shutdown / unexpected-termination state drives health.</summary>
        private readonly Lazy<ApplicationLifecycle> _lifecycle;

        /// <summary>Clock used to evaluate recorded certificate validity against current time.</summary>
        private readonly TimeProvider _time;

        /// <summary>
        /// Non-zero while no usable served certificate has been observed, or after
        /// <see cref="MarkCertificateUnavailable"/>. Cleared by <see cref="MarkCertificateAvailable"/>.
        /// Starts unavailable so an unobserved certificate cannot report healthy.
        /// </summary>
        private int _certificateUnavailable = 1;

        /// <summary>
        /// UTC ticks of the served certificate's not-after when keep-alives were last cleared.
        /// Zero means no expiry bound (after unavailable, or before the first usable observation).
        /// </summary>
        private long _certificateNotAfterUtcTicks;

        /// <summary>
        /// UTC ticks of the served certificate's not-before when keep-alives were last cleared.
        /// Zero means no not-before bound.
        /// </summary>
        private long _certificateNotBeforeUtcTicks;

        /// <summary>
        /// Creates a health view over <paramref name="lifecycle"/> that evaluates certificate validity with
        /// <paramref name="time"/>.
        /// </summary>
        /// <param name="lifecycle">Supervised application lifecycle.</param>
        /// <param name="time">
        /// Clock for not-before/not-after checks. Null uses <see cref="TimeProvider.System"/>.
        /// Production registers <see cref="TimeProvider.System"/>; tests may inject a manual clock.
        /// </param>
        public ApplicationHealth(ApplicationLifecycle lifecycle, TimeProvider? time = null)
            : this(new Lazy<ApplicationLifecycle>(() => lifecycle), time)
        {
            ArgumentNullException.ThrowIfNull(lifecycle);
        }

        /// <summary>
        /// Creates a health view that resolves the lifecycle lazily (production DI; breaks the ACME observation cycle).
        /// </summary>
        /// <param name="lifecycle">Lazy lifecycle. Evaluated on the first health read.</param>
        /// <param name="time">Clock for certificate validity. Null uses <see cref="TimeProvider.System"/>.</param>
        public ApplicationHealth(Lazy<ApplicationLifecycle> lifecycle, TimeProvider? time = null)
        {
            ArgumentNullException.ThrowIfNull(lifecycle);
            _lifecycle = lifecycle;
            _time = time ?? TimeProvider.System;
        }

        /// <inheritdoc />
        public bool IsHealthyForWatchdog
        {
            get
            {
                var lifecycle = _lifecycle.Value;
                return lifecycle is { State: ApplicationState.Running, UnexpectedTermination.IsCompleted: false, ShutdownRequested: false }
                    && Volatile.Read(ref _certificateUnavailable) == 0
                    && CertificateIsCurrentlyValid();
            }
        }

        /// <summary>Stops watchdog keep-alives until <see cref="MarkCertificateAvailable"/>.</summary>
        /// <remarks>
        /// Reversible. Does not change lifecycle state. Sets the unavailable flag before clearing recorded
        /// validity bounds so a concurrent <see cref="IsHealthyForWatchdog"/> read cannot observe a cleared
        /// expiry bound while still available.
        /// </remarks>
        internal void MarkCertificateUnavailable()
        {
            Interlocked.Exchange(ref _certificateUnavailable, 1);
            Volatile.Write(ref _certificateNotAfterUtcTicks, 0);
            Volatile.Write(ref _certificateNotBeforeUtcTicks, 0);
        }

        /// <summary>Allows watchdog keep-alives again after a usable served certificate is published.</summary>
        /// <param name="notAfter">
        /// Exclusive UTC end of validity for the published material. Null leaves no expiry bound on this flag
        /// (callers that only exercise lifecycle health in tests). Production certificate observations always
        /// pass the material not-after so keep-alives stop when the clock reaches expiry without a new observation.
        /// </param>
        /// <param name="notBefore">
        /// Inclusive UTC start of validity. Null leaves no not-before bound. Production observations pass the
        /// material not-before so keep-alives stay blocked before the certificate is valid.
        /// </param>
        /// <remarks>
        /// Writes validity bounds before clearing the unavailable flag so a concurrent health read cannot
        /// observe available without the replacement bounds.
        /// </remarks>
        internal void MarkCertificateAvailable(DateTimeOffset? notAfter = null, DateTimeOffset? notBefore = null)
        {
            Volatile.Write(ref _certificateNotAfterUtcTicks, notAfter?.UtcTicks ?? 0);
            Volatile.Write(ref _certificateNotBeforeUtcTicks, notBefore?.UtcTicks ?? 0);
            Interlocked.Exchange(ref _certificateUnavailable, 0);
        }

        /// <summary>
        /// True when no validity bounds were recorded, or the clock is inside the recorded not-before/not-after window.
        /// At <c>now &gt;= NotAfter</c> or <c>now &lt; NotBefore</c> returns false.
        /// </summary>
        private bool CertificateIsCurrentlyValid()
        {
            var nowTicks = _time.GetUtcNow().UtcTicks;
            var notBeforeTicks = Volatile.Read(ref _certificateNotBeforeUtcTicks);
            if (notBeforeTicks != 0 && nowTicks < notBeforeTicks)
            {
                return false;
            }

            var notAfterTicks = Volatile.Read(ref _certificateNotAfterUtcTicks);
            if (notAfterTicks == 0)
            {
                return true;
            }

            return nowTicks < notAfterTicks;
        }
    }
}
