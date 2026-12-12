using System.ComponentModel.DataAnnotations;

namespace VectorNNTPD.TransitService.Configuration
{
    /// <summary>
    /// Connection pool limits and timeouts for retrieving Article Work Success articles from
    /// BackFiller TLS NNTP cache listeners (<c>Nntpd:BackFillerNntp</c>).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Each pooled connection carries at most one <c>ARTICLE</c> transaction at a time; there is no
    /// pipelining. Concurrency comes from the number of connections, bounded per endpoint
    /// (<see cref="MaxConnectionsPerEndpoint"/>) and per process (<see cref="MaxConnectionsPerProcess"/>).
    /// </para>
    /// <para>
    /// The BackFiller listener closes a session after 60 s (its default) without an <c>ARTICLE</c>
    /// command and does not let any other command refresh that deadline. <see cref="IdleTimeoutSeconds"/>
    /// should therefore stay below the listener's idle timeout so the Reader retires idle
    /// connections first.
    /// </para>
    /// </remarks>
    public sealed class BackFillerNntpOptions
    {
        /// <summary>Default maximum connections to one BackFiller endpoint.</summary>
        public const int DefaultMaxConnectionsPerEndpoint = 32;

        /// <summary>Default maximum BackFiller cache connections in this process.</summary>
        public const int DefaultMaxConnectionsPerProcess = 256;

        /// <summary>Default maximum retrievals admitted per endpoint (in flight plus waiting).</summary>
        public const int DefaultMaxPendingPerEndpoint = 64;

        /// <summary>Default idle retirement in seconds. Below the BackFiller listener default of 60 s.</summary>
        public const int DefaultIdleTimeoutSeconds = 45;

        /// <summary>Default TCP connect timeout in seconds.</summary>
        public const int DefaultConnectTimeoutSeconds = 15;

        /// <summary>Default TLS handshake timeout in seconds.</summary>
        public const int DefaultTlsHandshakeTimeoutSeconds = 15;

        /// <summary>Default per-read and per-write no-progress timeout in seconds during one <c>ARTICLE</c> transaction.</summary>
        public const int DefaultArticleIoTimeoutSeconds = 60;

        /// <summary>Default process-wide limit on concurrent TCP+TLS+greeting establishments.</summary>
        public const int DefaultMaxConcurrentEstablishments = 8;

        /// <summary>Gets or sets the maximum connections to one <c>(fqdn, listenerPort)</c> endpoint.</summary>
        /// <remarks>Valid range is <c>1–1024</c>. Must not exceed <see cref="MaxConnectionsPerProcess"/>.</remarks>
        [Range(1, 1024)]
        public int MaxConnectionsPerEndpoint { get; set; } = DefaultMaxConnectionsPerEndpoint;

        /// <summary>Gets or sets the maximum BackFiller cache connections across every endpoint.</summary>
        /// <remarks>
        /// Valid range is <c>1–4096</c>. Includes connections that are still being established.
        /// When the limit is reached, an idle connection to another endpoint may be retired to make room.
        /// </remarks>
        [Range(1, 4096)]
        public int MaxConnectionsPerProcess { get; set; } = DefaultMaxConnectionsPerProcess;

        /// <summary>Gets or sets the maximum retrievals admitted for one endpoint, counting in-flight and waiting.</summary>
        /// <remarks>
        /// Valid range is <c>1–65536</c>. Must be at least <see cref="MaxConnectionsPerEndpoint"/>.
        /// A retrieval beyond this bound fails immediately as a temporary failure instead of queueing.
        /// </remarks>
        [Range(1, 65536)]
        public int MaxPendingPerEndpoint { get; set; } = DefaultMaxPendingPerEndpoint;

        /// <summary>Gets or sets the number of connections kept open per endpoint while idle.</summary>
        /// <remarks>
        /// Only <c>0</c> is accepted. Connections are opened on demand after an Article Work Success.
        /// The BackFiller listener's idle deadline is refreshed only by <c>ARTICLE</c>, so the Reader
        /// cannot keep an unused connection alive without fetching.
        /// </remarks>
        [Range(0, 0)]
        public int MinWarmConnectionsPerEndpoint { get; set; }

        /// <summary>Gets or sets how long an unused pooled connection is kept before it is closed.</summary>
        /// <remarks>Valid range is <c>1–3600</c> seconds. Default is <see cref="DefaultIdleTimeoutSeconds"/>.</remarks>
        [Range(1, 3600)]
        public int IdleTimeoutSeconds { get; set; } = DefaultIdleTimeoutSeconds;

        /// <summary>Gets or sets the TCP connect timeout.</summary>
        /// <remarks>
        /// Valid range is <c>1–300</c> seconds. Bounds TCP connect and establishment-gate waits.
        /// It does not bound how long an admitted retrieval waits for a pooled hand-off when the endpoint is at
        /// <see cref="MaxConnectionsPerEndpoint"/>; that wait uses the caller's cancellation token (the absolute
        /// Article Work retrieval deadline after Found).
        /// </remarks>
        [Range(1, 300)]
        public int ConnectTimeoutSeconds { get; set; } = DefaultConnectTimeoutSeconds;

        /// <summary>Gets or sets the TLS handshake timeout.</summary>
        /// <remarks>Valid range is <c>1–300</c> seconds. The greeting read shares this budget.</remarks>
        [Range(1, 300)]
        public int TlsHandshakeTimeoutSeconds { get; set; } = DefaultTlsHandshakeTimeoutSeconds;

        /// <summary>Gets or sets the no-progress timeout for each read or write of one <c>ARTICLE</c> transaction.</summary>
        /// <remarks>Valid range is <c>1–3600</c> seconds. A timeout retires the connection.</remarks>
        [Range(1, 3600)]
        public int ArticleIoTimeoutSeconds { get; set; } = DefaultArticleIoTimeoutSeconds;

        /// <summary>Gets or sets the process-wide limit on concurrent connection establishments.</summary>
        /// <remarks>Valid range is <c>1–256</c>. Prevents connect storms when many endpoints scale up at once.</remarks>
        [Range(1, 256)]
        public int MaxConcurrentEstablishments { get; set; } = DefaultMaxConcurrentEstablishments;
    }
}
