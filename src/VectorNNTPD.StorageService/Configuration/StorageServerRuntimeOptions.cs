using System.Net;

namespace VectorNNTPD.StorageService.Configuration
{

    /// <summary>
    /// Immutable validated runtime snapshot consumed by application services.
    /// </summary>
    /// <remarks>
    /// Produced once after successful validation and <c>nntpsharedconfig</c> publication.
    /// Services must not re-read <see cref="Microsoft.Extensions.Configuration.IConfiguration"/>
    /// for these values. Never log a complete instance: it may contain certificate-directory
    /// material paths used alongside ACME secrets held separately on Common options.
    /// </remarks>
    /// <param name="ServerId">Validated StorageServer identifier in <c>1–255</c>.</param>
    /// <param name="DnsSuffix">Canonical DNS suffix from shared configuration.</param>
    /// <param name="Fqdn">Generated <c>cache{ServerId:00}.{DnsSuffix}</c> host name.</param>
    /// <param name="BindAddressTokens">Trimmed bind-address tokens (wildcards and/or literal IPs).</param>
    /// <param name="CanonicalBindAddresses">Parsed non-wildcard IP addresses from <paramref name="BindAddressTokens"/>.</param>
    /// <param name="BindPort">Cleartext port from options (default 0); never listened on by Storage.</param>
    /// <param name="BindPortTls">TLS listener port in <c>1–65535</c>.</param>
    /// <param name="LogDir">Absolute file-log directory resolved against the application base.</param>
    /// <param name="CertificateDirectory">Absolute ACME/TLS state directory resolved against the application base.</param>
    /// <param name="GracefulShutdownTimeout">Application and host shutdown budget.</param>
    /// <param name="StartupTimeout">Optional supervised-service startup deadline; <see langword="null"/> means unbounded.</param>
    /// <param name="StopHostOnUnexpectedServiceTermination">
    /// Snapshot of the bindable flag; Storage always stops the host after unexpected termination.
    /// </param>
    /// <param name="Listener">Validated listener resource-safety bounds as time spans and byte limits.</param>
    /// <param name="CertificateDomainNames">ACME certificate identity names for the Storage FQDN (no news hostname).</param>
    public sealed record StorageServerRuntimeOptions(
        int ServerId,
        string DnsSuffix,
        string Fqdn,
        IReadOnlyList<string> BindAddressTokens,
        IReadOnlyList<IPAddress> CanonicalBindAddresses,
        int BindPort,
        int BindPortTls,
        string LogDir,
        string CertificateDirectory,
        TimeSpan GracefulShutdownTimeout,
        TimeSpan? StartupTimeout,
        bool StopHostOnUnexpectedServiceTermination,
        StorageServerListenerRuntimeOptions Listener,
        IReadOnlyList<string> CertificateDomainNames);

    /// <summary>Validated listener resource-safety bounds for the TLS NNTP feed.</summary>
    /// <param name="ParserAccumulationMaxBytes">Maximum incomplete inbound protocol bytes per connection.</param>
    /// <param name="TlsHandshakeTimeout">Deadline for completing the TLS handshake.</param>
    /// <param name="IoProgressTimeout">Per-operation no-progress I/O timeout (suspended during queue backpressure waits).</param>
    /// <param name="MaxActiveConnections">Maximum concurrently active accepted connections.</param>
    /// <param name="ArticleReceiveTimeout">Overall deadline to receive one TAKETHIS article through the multiline terminator.</param>
    /// <param name="MaxArticleBytes">Configured <c>nntpsharedconfig.maxartsize</c> destuffed article ceiling.</param>
    public sealed record StorageServerListenerRuntimeOptions(
        int ParserAccumulationMaxBytes,
        TimeSpan TlsHandshakeTimeout,
        TimeSpan IoProgressTimeout,
        int MaxActiveConnections,
        TimeSpan ArticleReceiveTimeout,
        int MaxArticleBytes = VectorNNTPD.Common.Articles.ArticleResourceLimits.MaxArticleBytes);
}
