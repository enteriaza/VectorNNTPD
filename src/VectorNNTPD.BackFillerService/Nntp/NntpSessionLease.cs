using System.Diagnostics;
using VectorNNTPD.BackFillerService.Diagnostics;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;

namespace VectorNNTPD.BackFillerService.Nntp
{
    /// <summary>
    /// Exclusive ownership of one pooled NNTP session. Dispose releases or retires exactly once.
    /// </summary>
    internal sealed class NntpSessionLease : IAsyncDisposable
    {
        /// <summary>Pool that receives the session when this lease is disposed.</summary>
        private readonly NntpSessionPool _pool;

        /// <summary>Canonical backbone label for lease-hold metrics.</summary>
        private readonly string _backbone;

        /// <summary><see cref="Stopwatch.GetTimestamp"/> when this lease was issued.</summary>
        private readonly long _acquiredTimestamp;

        /// <summary>Leased session. The first <see cref="DisposeAsync"/> clears it.</summary>
        private NntpProviderSession? _session;

        /// <summary>Set by <see cref="Retire"/> and read when the session is returned.</summary>
        private bool _retire;

        /// <summary>
        /// <see cref="Stopwatch.GetTimestamp"/> after <c>DownloadArticleAsync</c> returns on this lease,
        /// or 0 when download never completed.
        /// </summary>
        private long _downloadCompletedTimestamp;

        /// <summary>Binds <paramref name="session"/> to <paramref name="pool"/> until dispose.</summary>
        /// <param name="pool">Pool that accepts the session on dispose.</param>
        /// <param name="session">Session exclusively owned by this lease until dispose.</param>
        /// <param name="backbone">Canonical backbone for Prometheus lease-hold series.</param>
        internal NntpSessionLease(NntpSessionPool pool, NntpProviderSession session, string backbone)
        {
            _pool = pool;
            _session = session;
            _backbone = backbone;
            _acquiredTimestamp = Stopwatch.GetTimestamp();
        }

        /// <summary>Exclusive pooled session valid until the first <see cref="DisposeAsync"/>.</summary>
        /// <exception cref="ObjectDisposedException">The lease has been disposed.</exception>
        internal NntpProviderSession Session =>
            _session ?? throw new ObjectDisposedException(nameof(NntpSessionLease));

        /// <summary><see cref="Stopwatch.GetTimestamp"/> when this lease was issued.</summary>
        internal long AcquiredTimestamp => _acquiredTimestamp;

        /// <summary>Marks the session to be retired instead of returned to the idle pool.</summary>
        internal void Retire()
        {
            _retire = true;
        }

        /// <summary>
        /// Records that ARTICLE download returned (any retrieval kind) so dispose can observe the release tail.
        /// </summary>
        internal void MarkDownloadCompleted()
        {
            _downloadCompletedTimestamp = Stopwatch.GetTimestamp();
        }

        /// <summary>
        /// Returns the leased session to its pool once. A later call does nothing.
        /// </summary>
        /// <returns>
        /// The pool return, or a completed task when this lease was already disposed.
        /// </returns>
        /// <remarks>
        /// Observes exactly one <c>backfiller_nntp_session_lease_seconds</c> sample for this issued lease.
        /// When <see cref="MarkDownloadCompleted"/> ran, also observes the release-tail histogram once.
        /// The return requests retirement when <see cref="Retire"/> was called or
        /// <see cref="NntpProviderSession.IsReusable"/> is false. Otherwise the session is eligible
        /// to rejoin the idle pool. <see cref="_retire"/> is a plain write read by this method;
        /// callers set it before dispose on the same lease flow.
        /// </remarks>
        public async ValueTask DisposeAsync()
        {
            var session = Interlocked.Exchange(ref _session, null);
            if (session is null)
            {
                return;
            }

            var metrics = BackFillerPrometheusMetrics.Current;
            metrics.ObserveSessionLeaseSeconds(
                _backbone,
                Stopwatch.GetElapsedTime(_acquiredTimestamp).TotalSeconds);
            ArticleWorkStageProfiler.Installed?.Record(ArticleWorkStageId.SessionLeaseHeld, _acquiredTimestamp);

            var downloadCompleted = _downloadCompletedTimestamp;
            if (downloadCompleted != 0)
            {
                metrics.ObserveSessionLeaseReleaseTailSeconds(
                    _backbone,
                    Stopwatch.GetElapsedTime(downloadCompleted).TotalSeconds);
                ArticleWorkStageProfiler.Installed?.Record(
                    ArticleWorkStageId.SessionLeaseReleaseTail,
                    downloadCompleted);
            }

            await _pool.ReturnAsync(session, _retire || !session.IsReusable).ConfigureAwait(false);
        }
    }
}
