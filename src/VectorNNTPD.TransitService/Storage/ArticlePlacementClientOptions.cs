namespace VectorNNTPD.TransitService.Storage
{
    /// <summary>Timeouts for the TLS NNTP <c>TAKETHIS</c> placement client.</summary>
    internal sealed class ArticlePlacementClientOptions
    {
        /// <summary>TCP connect timeout.</summary>
        public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(15);

        /// <summary>TLS handshake timeout (SNI equals the target FQDN).</summary>
        public TimeSpan TlsHandshakeTimeout { get; init; } = TimeSpan.FromSeconds(15);

        /// <summary>Per-read / per-write I/O timeout while a connection is active.</summary>
        public TimeSpan IoTimeout { get; init; } = TimeSpan.FromMinutes(5);
    }
}
