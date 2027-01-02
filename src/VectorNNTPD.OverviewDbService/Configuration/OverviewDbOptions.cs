using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Configuration
{
    /// <summary>Host configuration for the local OverviewDB store.</summary>
    public sealed class OverviewDbOptions : IApplicationLifecycleOptions
    {
        /// <summary>Configuration section name.</summary>
        public const string SectionName = "OverviewDb";

        /// <summary>Root directory for partition logs and sidecars.</summary>
        public string DataDirectory { get; set; } = "overviewdb";

        /// <summary>
        /// Required OverviewDB server identity. Missing remains distinguishable from zero.
        /// </summary>
        public int? ServerId { get; set; }

        /// <summary>
        /// Membership RPC endpoint recorded in the placement catalogue.
        /// Format is <c>host:port</c>. IPv6 hosts must be bracketed.
        /// Wildcard addresses are rejected. A non-loopback bind requires
        /// <see cref="MembershipAllowedSources"/>.
        /// </summary>
        public string QueryEndpoint { get; set; } = string.Empty;

        /// <summary>
        /// Source IP addresses permitted to open a membership RPC connection.
        /// Loopback sources are always accepted. A non-loopback <see cref="QueryEndpoint"/>
        /// requires at least one address. The listener is plain TCP and is intended for a
        /// trusted private network behind this allow-list and a matching firewall.
        /// </summary>
        public string[] MembershipAllowedSources { get; set; } = [];

        /// <summary>
        /// Address the sibling locator listener binds. Loopback is valid for a single-host lab.
        /// A wildcard bind is permitted. Multi-host deployments use a private interface or wildcard.
        /// </summary>
        public string LocatorListenAddress { get; set; } = string.Empty;

        /// <summary>TCP port the sibling locator listener binds. Default is 11991.</summary>
        public int LocatorListenPort { get; set; } = 11991;

        /// <summary>
        /// Address other OverviewDB servers use to reach this host. Recorded in the catalogue.
        /// Must be a unicast address or hostname. Loopback must not be advertised to remote hosts.
        /// </summary>
        public string LocatorAdvertisedAddress { get; set; } = string.Empty;

        /// <summary>Advertised locator TCP port. Default is 11991.</summary>
        public int LocatorAdvertisedPort { get; set; } = 11991;

        /// <summary>
        /// Source IP addresses permitted to open a locator listener connection.
        /// Loopback sources are always accepted. A non-loopback listen or advertised address
        /// requires at least one address. Allowlisting is network admission only.
        /// </summary>
        public string[] LocatorAllowedSources { get; set; } = [];

        /// <summary>Default contiguous article-number grant size for newly created newsgroups.</summary>
        public ulong GrantSize { get; set; } = Placement.OverviewDbPlacementLimits.DefaultGrantSize;

        /// <summary>Maximum log records grouped before a durable flush.</summary>
        public int MaxPendingRecords { get; set; } = 20_000;

        /// <summary>Commit-group wait in milliseconds.</summary>
        public int CommitIntervalMs { get; set; } = 5;

        /// <summary>Maximum log segment size in bytes.</summary>
        public long MaxSegmentBytes { get; set; } = 256L * 1024 * 1024;

        /// <summary>Maximum admitted unfinished ingestion batches.</summary>
        public int MaxPendingBatches { get; set; } = 64;

        /// <summary>Maximum admitted unfinished encoded batch bytes.</summary>
        public int MaxPendingBytes { get; set; } = 64 * 1024 * 1024;

        /// <summary>
        /// Gets or sets logging targets under <c>OverviewDb:Logging</c>.
        /// </summary>
        public HostLoggingOptions Logging { get; set; } = new();

        /// <summary>
        /// Gets or sets the application display name used in lifecycle logs.
        /// </summary>
        /// <remarks>
        /// Defaults to <see cref="ApplicationJsonConfiguration.EntryAssemblyName"/>.
        /// </remarks>
        public string ApplicationName { get; set; } = ApplicationJsonConfiguration.EntryAssemblyName;

        /// <inheritdoc />
        public TimeSpan GracefulShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

        /// <inheritdoc />
        public TimeSpan? StartupTimeout { get; set; }

        /// <inheritdoc />
        /// <remarks>
        /// Retained for configuration compatibility with other VectorNNTP hosts. OverviewDB always stops
        /// the Generic Host after an unexpected supervised-service termination.
        /// </remarks>
        public bool StopHostOnUnexpectedServiceTermination { get; set; } = true;
    }
}
