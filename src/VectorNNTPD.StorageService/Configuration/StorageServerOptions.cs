using System.ComponentModel.DataAnnotations;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Configuration;

using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.StorageService.Configuration
{

    /// <summary>
    /// Bindable StorageServer configuration under section <see cref="SectionName"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Property names are PascalCase. Generated <see cref="Fqdn"/> cannot be bound.
    /// Never log a complete instance: Cloudflare and ACME PKCS#12 secrets overlay from
    /// root <c>VECTOR__*</c> keys via <see cref="StorageServerAcmeCloudflareOptionsAdapter"/>.
    /// </para>
    /// <para>
    /// StorageServer is TLS-only. <see cref="BindPort"/> exists for shared option shape
    /// (default <c>0</c> = unused) and is never listened on. The listener port is
    /// <see cref="BindPortTls"/> only. The FQDN is
    /// <c>cache{ServerId:00}.{DnsSuffix}</c>.
    /// <see cref="DnsSuffix"/>, <see cref="CloudFlareZoneId"/>, <see cref="AcmeDirectoryUrl"/>,
    /// and <see cref="AcmeRenewalThresholdDays"/> are published from <c>nntpsharedconfig</c>
    /// and are not read from this JSON section.
    /// </para>
    /// </remarks>
    public sealed class StorageServerOptions : IApplicationLifecycleOptions
    {
        /// <summary>JSON / options section name bound by the host.</summary>
        public const string SectionName = "StorageServer";

        /// <summary>Canonical VectorNNTP environment-variable prefix.</summary>
        public const string EnvironmentVariablePrefix = VectorEnvironment.Prefix;

        /// <summary>Fixed FQDN host-label prefix. Not configuration.</summary>
        public const string ApplicationPrefix = "cache";

        /// <summary>Historical DNS suffix example. The live suffix comes from <c>nntpsharedconfig</c>.</summary>
        public const string DefaultDnsSuffix = "usenet.ninja";

        /// <summary>Default application log directory.</summary>
        public const string DefaultLogDir = "/logs";

        /// <summary>Default relative certificate directory.</summary>
        public const string DefaultCertificateDirectory = "certs";

        /// <summary>Default database directory name under <see cref="AppContext.BaseDirectory"/>.</summary>
        public const string DefaultDbDir = "Db";

        /// <summary>Default Let's Encrypt staging ACME directory URL.</summary>
        public const string DefaultAcmeDirectoryUrl = AcmeCloudflareOptions.DefaultAcmeDirectoryUrl;

        /// <summary>Default relative ACME state directory.</summary>
        public const string DefaultAcmeStateDir = AcmeCloudflareOptions.DefaultAcmeStateDir;

        /// <summary>Default certificate renewal lead time in days.</summary>
        public const int DefaultAcmeRenewalThresholdDays = AcmeCloudflareOptions.DefaultAcmeRenewalThresholdDays;

        /// <summary>Default number of <c>cache.requests</c> consumer workers on the per-instance queue.</summary>
        public const int DefaultCacheRequestsWorkerCount = 1;

        /// <summary>Minimum accepted <see cref="CacheRequestsWorkerCount"/>.</summary>
        public const int MinimumCacheRequestsWorkerCount = 1;

        /// <summary>Maximum accepted <see cref="CacheRequestsWorkerCount"/>.</summary>
        public const int MaximumCacheRequestsWorkerCount = 64;

        /// <summary>
        /// Gets or sets the StorageServer server identifier.
        /// </summary>
        /// <remarks>
        /// Required. No default. Must be explicitly configured as an integer in
        /// <c>1–255</c> via <c>StorageServer:ServerId</c>. Typed as <see cref="Nullable{T}"/>
        /// so a missing value remains distinguishable from an explicit <c>0</c>.
        /// </remarks>
        [Required]
        [Range(ServerIdRules.MinimumInclusive, ServerIdRules.MaximumInclusive)]
        public int? ServerId { get; set; }

        /// <summary>
        /// Gets or sets the DNS suffix used to generate <see cref="Fqdn"/>.
        /// </summary>
        /// <remarks>Published from <c>nntpsharedconfig.dnssuffix</c>. Empty until that snapshot is applied.</remarks>
        public string DnsSuffix { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the Cloudflare zone identifier.
        /// </summary>
        /// <remarks>Published from <c>nntpsharedconfig.cloudflarezoneid</c>. Empty until that snapshot is applied.</remarks>
        public string CloudFlareZoneId { get; set; } = string.Empty;

        /// <summary>
        /// Gets the generated FQDN <c>cache{ServerId:00}.{DnsSuffix}</c>.
        /// </summary>
        public string Fqdn =>
            ServerId is { } serverId
            && ServerIdRules.IsInRange(serverId)
            && !string.IsNullOrWhiteSpace(DnsSuffix)
                ? ApplicationFqdn.Build(ApplicationPrefix, serverId, DnsSuffix)
                : string.Empty;

        /// <summary>
        /// Gets or sets listener bind addresses.
        /// </summary>
        /// <remarks>
        /// Optional. Omitted or empty means all interfaces (IPv4 and IPv6 any-address).
        /// Explicit addresses must be locally assigned. Wildcards: <c>*</c>, <c>0.0.0.0</c>, <c>::</c>.
        /// </remarks>
        public string[]? BindAddress { get; set; }

        /// <summary>
        /// Gets or sets the cleartext TCP port.
        /// </summary>
        /// <remarks>
        /// Default <c>0</c> (unused). StorageServer never binds a cleartext listener.
        /// Range when set: 0–65535. Kept for shared configuration shape only.
        /// </remarks>
        [Range(0, 65535)]
        public int BindPort { get; set; }

        /// <summary>
        /// Gets or sets the TLS TCP port used by the NNTP feed listener.
        /// </summary>
        /// <remarks>
        /// Required. Range 1–65535. StorageServer is TLS-only; there is no cleartext fallback.
        /// Nullable so missing is distinct from 0.
        /// </remarks>
        public int? BindPortTls { get; set; }

        /// <summary>
        /// Gets or sets the ACME directory URL.
        /// </summary>
        /// <remarks>Published from <c>nntpsharedconfig.acmedirectoryurl</c>. Empty until that snapshot is applied.</remarks>
        public string AcmeDirectoryUrl { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets how many days before expiry a certificate is due for renewal.
        /// </summary>
        /// <remarks>Published from <c>nntpsharedconfig.acmerenewalthresholddays</c>. Zero until that snapshot is applied.</remarks>
        public int AcmeRenewalThresholdDays { get; set; }

        /// <summary>
        /// Gets or sets the ACME account and certificate state directory.
        /// </summary>
        public string AcmeStateDir { get; set; } = DefaultAcmeStateDir;

        /// <summary>
        /// Gets or sets logging targets under <c>StorageServer:Logging</c>.
        /// </summary>
        /// <remarks>
        /// This is the only Storage logging configuration surface. A <c>Serilog</c> section is not read.
        /// File logs use <see cref="HostFileLoggingTargetOptions.LogDir"/>.
        /// </remarks>
        public HostLoggingOptions Logging { get; set; } = new();

        /// <summary>
        /// Gets the resolved file-log directory from <see cref="Logging"/> for runtime snapshots.
        /// </summary>
        /// <remarks>
        /// Prefer <c>StorageServer:Logging:File:LogDir</c>. When the nested directory is blank, falls back to
        /// <see cref="DefaultLogDir"/> only for snapshot construction; validation requires a directory when file logging is enabled.
        /// </remarks>
        public string LogDir
        {
            get
            {
                var file = Logging?.File;
                return string.IsNullOrWhiteSpace(file?.LogDir) ? DefaultLogDir : file!.LogDir;
            }
            set
            {
                Logging ??= new HostLoggingOptions();
                Logging.File ??= new HostFileLoggingTargetOptions();
                Logging.File.LogDir = value;
            }
        }

        /// <summary>
        /// Gets or sets the directory used for ACME and TLS certificate artifacts.
        /// </summary>
        public string CertificateDirectory { get; set; } = DefaultCertificateDirectory;

        /// <summary>
        /// Directory for StorageService SQLite databases (<c>ArticlesDB.sqlite</c> and
        /// <c>StorageMetadataDB.sqlite</c>). Relative paths resolve against
        /// <see cref="AppContext.BaseDirectory"/>; absolute paths are used as supplied.
        /// </summary>
        /// <value>Default <see cref="DefaultDbDir"/>.</value>
        [Required]
        public string DbDir { get; set; } = DefaultDbDir;

        /// <summary>
        /// Gets or sets the application display name used by lifecycle messages.
        /// </summary>
        /// <remarks>
        /// Defaults to <see cref="ApplicationJsonConfiguration.EntryAssemblyName"/>.
        /// Log file names, the Serilog application property, the Windows service name,
        /// and the RabbitMQ connection prefix use the entry assembly name directly.
        /// </remarks>
        [Required(AllowEmptyStrings = false)]
        public string ApplicationName { get; set; } = ApplicationJsonConfiguration.EntryAssemblyName;

        /// <inheritdoc />
        public TimeSpan GracefulShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

        /// <inheritdoc />
        public TimeSpan? StartupTimeout { get; set; }

        /// <inheritdoc />
        /// <remarks>
        /// Retained for configuration compatibility. Storage always stops the Generic Host after an
        /// unexpected supervised-service termination; setting this property to <see langword="false"/> has no effect.
        /// </remarks>
        public bool StopHostOnUnexpectedServiceTermination { get; set; } = true;

        /// <summary>
        /// Gets or sets how many concurrent <c>cache.requests</c> consumer workers share the
        /// per-instance FQDN queue.
        /// </summary>
        /// <remarks>
        /// Default <see cref="DefaultCacheRequestsWorkerCount"/>. Range
        /// <see cref="MinimumCacheRequestsWorkerCount"/>–<see cref="MaximumCacheRequestsWorkerCount"/>.
        /// Workers share one per-instance <c>cache.{fqdn}</c> queue; each owns an independent consume
        /// channel. Prefetch comes from shared <c>RabbitMQ:ConsumerPrefetchCount</c>. Each worker
        /// performs RAM presence lookup and publishes mandatory <c>cache.requests</c> RPC replies.
        /// </remarks>
        [Range(MinimumCacheRequestsWorkerCount, MaximumCacheRequestsWorkerCount)]
        public int CacheRequestsWorkerCount { get; set; } = DefaultCacheRequestsWorkerCount;

        /// <summary>
        /// Gets or sets Listener resource-safety bounds.
        /// </summary>
        public StorageServerListenerOptions Listener { get; set; } = new();

        /// <summary>
        /// Gets or sets Linux systemd notify/watchdog options.
        /// </summary>
        [Required]
        public StorageServerSystemdOptions Systemd { get; set; } = new();

        /// <summary>
        /// Returns whether a bind-address token is a wildcard.
        /// </summary>
        /// <param name="entry">Configured token.</param>
        /// <returns><see langword="true"/> for all-interface wildcards.</returns>
        public static bool IsBindAddressWildcard(string entry) =>
            AcmeCloudflareOptions.IsBindAddressWildcard(entry);
    }

    /// <summary>Listener resource-safety bounds.</summary>
    public sealed class StorageServerListenerOptions
    {
        /// <summary>Maximum incomplete inbound protocol bytes per connection.</summary>
        public int ParserAccumulationMaxBytes { get; set; } = 262144;

        /// <summary>TLS handshake timeout in seconds.</summary>
        public int TlsHandshakeTimeoutSeconds { get; set; } = 30;

        /// <summary>
        /// Per-operation I/O no-progress timeout in seconds.
        /// A STORE waiting for queue capacity is not inactivity: the read timer is suspended
        /// until that wait ends, then armed again so a stall after WINDOW still times out.
        /// </summary>
        public int IoProgressTimeoutSeconds { get; set; } = 60;

        /// <summary>
        /// Overall deadline in seconds for receiving one TAKETHIS article (headers and body through
        /// the multiline terminator). Unlike <see cref="IoProgressTimeoutSeconds"/>, this does not
        /// reset when the peer drips another byte. Default is 300 seconds.
        /// </summary>
        public int ArticleReceiveTimeoutSeconds { get; set; } = 300;

        /// <summary>Maximum concurrently active accepted connections.</summary>
        public int MaxActiveConnections { get; set; } = 1024;
    }

    /// <summary>
    /// Optional systemd-specific hosting behaviour for Linux deployments.
    /// </summary>
    public sealed class StorageServerSystemdOptions
    {
        /// <summary>
        /// Gets or sets a value indicating whether watchdog keep-alives may be sent when systemd
        /// has configured <c>WatchdogSec=</c> for this process.
        /// </summary>
        public bool EnableWatchdog { get; set; } = true;

        /// <summary>
        /// Gets or sets a value indicating whether lifecycle <c>STATUS=</c> notifications are sent
        /// when systemd notify is enabled.
        /// </summary>
        public bool ReportLifecycleStatus { get; set; } = true;

        /// <summary>
        /// Gets or sets a value indicating whether the application sends an explicit <c>READY=1</c>
        /// when the application lifecycle reaches <see cref="ApplicationState.Running"/>.
        /// </summary>
        public bool NotifyReadyOnApplicationRunning { get; set; } = true;

        /// <summary>
        /// Gets or sets a value indicating whether the application sends an explicit <c>STOPPING=1</c>
        /// when graceful shutdown begins at the application lifecycle boundary.
        /// </summary>
        public bool NotifyStoppingOnApplicationShutdown { get; set; } = true;

        /// <summary>
        /// Gets or sets the fraction of the systemd watchdog deadline used as the heartbeat interval.
        /// </summary>
        [Range(0.05, 0.9)]
        public double WatchdogIntervalFraction { get; set; } = 0.5;
    }
}
