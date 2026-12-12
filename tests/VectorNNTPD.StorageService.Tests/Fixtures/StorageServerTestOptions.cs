using System.Net;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Tests.TestDoubles;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.StorageService.Tests.Fixtures
{
    /// <summary>
    /// Shared valid StorageServer / StorageSpool / ACME fixtures for host and options tests.
    /// </summary>
    internal static class StorageServerTestOptions
    {
        /// <summary>Placeholder Cloudflare API token used only in in-memory ACME fixtures.</summary>
        internal const string SecretToken = "super-secret-cloudflare-token-xyz";

        /// <summary>Placeholder ACME certificate password used only in in-memory ACME fixtures.</summary>
        internal const string SecretPfx = "super-secret-pfx-password-xyz";

        /// <summary>
        /// Builds a minimal valid <see cref="StorageServerOptions"/> snapshot for unit tests.
        /// </summary>
        /// <returns>Options with ServerId 1, loopback bind, TLS 1191, and test DnsSuffix.</returns>
        internal static StorageServerOptions CreateValid()
        {
            return new StorageServerOptions
            {
                ServerId = 1,
                DnsSuffix = "usenet.ninja",
                CloudFlareZoneId = "0123456789abcdef0123456789abcdef",
                BindAddress = ["127.0.0.1"],
                BindPort = 0,
                BindPortTls = 1191,
                AcmeDirectoryUrl = StorageServerOptions.DefaultAcmeDirectoryUrl,
                AcmeRenewalThresholdDays = StorageServerOptions.DefaultAcmeRenewalThresholdDays,
                AcmeStateDir = "certs/",
                LogDir = "/logs",
                CertificateDirectory = "certs",
                ApplicationName = "VectorNNTPD.StorageService",
                GracefulShutdownTimeout = TimeSpan.FromSeconds(30),
            };
        }

        /// <summary>
        /// Builds in-memory configuration pairs sufficient to compose a Storage host with temp spool paths.
        /// </summary>
        /// <returns>Key/value map for <see cref="ConfigurationBuilder.AddInMemoryCollection"/>.</returns>
        /// <remarks>
        /// Creates unique temp directories for logs, ACME state, hot spool, JBOD, inventory, and index.
        /// <c>StorageIndex:Enabled</c> defaults to false; SQLite durability tests enable it explicitly.
        /// </remarks>
        internal static Dictionary<string, string?> CreateValidConfigurationPairs()
        {
            var logDir = Path.Join(Path.GetTempPath(), "vectornntp-storageserver-testhost-logs", Guid.NewGuid().ToString("N"));
            var acmeDir = Path.Join(Path.GetTempPath(), "vectornntp-storageserver-testhost-acme", Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(logDir);
            Directory.CreateDirectory(acmeDir);

            var hotDir = Path.Join(Path.GetTempPath(), "vectornntp-storageserver-testhost-hot", Guid.NewGuid().ToString("N"));
            var jbodDir = Path.Join(Path.GetTempPath(), "vectornntp-storageserver-testhost-jbod", Guid.NewGuid().ToString("N"));
            var inventoryDir = Path.Join(Path.GetTempPath(), "vectornntp-storageserver-testhost-inventory", Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(hotDir);
            Directory.CreateDirectory(jbodDir);
            Directory.CreateDirectory(inventoryDir);

            return new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
            {
                ["StorageServer:ServerId"] = "1",
                ["StorageServer:LogDir"] = logDir,
                ["StorageServer:BindAddress:0"] = "*",
                ["StorageServer:BindPort"] = "0",
                ["StorageServer:BindPortTls"] = "1191",
                ["StorageServer:AcmeStateDir"] = acmeDir,
                ["StorageServer:CertificateDirectory"] = acmeDir,
                ["StorageServer:GracefulShutdownTimeout"] = "00:00:30",
                ["StorageSpool:Hot:Directory"] = hotDir,
                ["StorageSpool:Hot:MaxBytes"] = "1099511627776",
                ["StorageSpool:Hot:ArticleStore:FlushToDiskOnPublish"] = "false",
                ["StorageSpool:Jbod:0:Path"] = jbodDir,
                ["StorageSpool:InventoryDirectory"] = inventoryDir,
                ["StorageSpool:MonitorInterval"] = "00:00:05",
                // Host composition tests default to a disabled index; SQLite durability tests enable
                // explicitly with an isolated temp directory.
                ["StorageIndex:Enabled"] = "false",
                ["StorageIndex:Directory"] = Path.Join(Path.GetTempPath(), "vectornntp-storageserver-testhost-index", Guid.NewGuid().ToString("N")),
                ["StorageIndex:FileName"] = "articles.db",
                ["ConnectionStrings:NntpDB"] = FakeNntpDbConnectionFactory.ConnectionString,
                ["RabbitMQ:Hosts:0"] = "127.0.0.1",
                ["RabbitMQ:Port"] = "5672",
                ["RabbitMQ:VirtualHost"] = "/",
                ["RabbitMQ:EnableSsl"] = "false",
            };
        }

        /// <summary>
        /// Builds an <see cref="IConfiguration"/> from <see cref="CreateValidConfigurationPairs"/> with optional overlays.
        /// </summary>
        /// <param name="overlays">Optional key replacements applied after the baseline pairs.</param>
        /// <returns>In-memory configuration root.</returns>
        internal static IConfiguration CreateValidConfiguration(IReadOnlyDictionary<string, string?>? overlays = null)
        {
            var pairs = CreateValidConfigurationPairs();
            if (overlays is not null)
            {
                foreach (var (key, value) in overlays)
                {
                    pairs[key] = value;
                }
            }

            return new ConfigurationBuilder()
                .AddInMemoryCollection(pairs)
                .Build();
        }

        /// <summary>
        /// Builds ACME/Cloudflare options projected from Storage identity fixtures, including test secrets.
        /// </summary>
        /// <param name="options">Optional Storage options; defaults to <see cref="CreateValid"/>.</param>
        /// <returns>ACME options with TLS bind, FQDN, and fixture Cloudflare credentials.</returns>
        internal static AcmeCloudflareOptions CreateValidAcme(StorageServerOptions? options = null)
        {
            var identity = options ?? CreateValid();
            return new AcmeCloudflareOptions
            {
                BindAddress = identity.BindAddress is { Length: > 0 } ? identity.BindAddress : ["127.0.0.1"],
                BindPort = identity.BindPort,
                BindPortTls = identity.BindPortTls ?? 1191,
                Fqdn = identity.Fqdn,
                IncludeNewsHostnameInCertificate = false,
                AcmeDirectoryUrl = identity.AcmeDirectoryUrl,
                AcmeEmail = "security@usenet.ninja",
                AcmeRenewalThresholdDays = identity.AcmeRenewalThresholdDays,
                AcmeCertificatePassword = SecretPfx,
                AcmeStateDir = string.IsNullOrWhiteSpace(identity.AcmeStateDir) ? identity.CertificateDirectory : identity.AcmeStateDir,
                CloudFlareApiKey = SecretToken,
                CloudFlareZoneId = identity.CloudFlareZoneId,
                DnsSuffix = identity.DnsSuffix,
            };
        }

        /// <summary>
        /// Reserves an ephemeral TCP port on loopback for listener tests.
        /// </summary>
        /// <returns>Unused local TCP port number.</returns>
        internal static int GetFreeTcpPort()
        {
            using var socket = new System.Net.Sockets.Socket(
                System.Net.Sockets.AddressFamily.InterNetwork,
                System.Net.Sockets.SocketType.Stream,
                System.Net.Sockets.ProtocolType.Tcp);
            socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            return ((IPEndPoint)socket.LocalEndPoint!).Port;
        }

        /// <summary>
        /// Replaces the production physical-disk resolver so mandatory migration startup
        /// validation succeeds against temporary JBOD paths in host tests.
        /// </summary>
        /// <param name="services">DI collection after <c>AddStorageServerHosting</c>.</param>
        internal static void UseTestJbodPhysicalDiskIdentity(IServiceCollection services)
        {
            ArgumentNullException.ThrowIfNull(services);
            for (var i = services.Count - 1; i >= 0; i--)
            {
                if (services[i].ServiceType == typeof(IJbodPhysicalDiskIdentityResolver))
                {
                    services.RemoveAt(i);
                }
            }

            services.AddSingleton<IJbodPhysicalDiskIdentityResolver, UniquePathJbodPhysicalDiskIdentityResolver>();
        }
    }

    /// <summary>
    /// Test double that either accepts every address or none for NIC assignment checks.
    /// </summary>
    /// <param name="assignAll">When true, every address is treated as locally assigned.</param>
    internal sealed class FakeLocalIpAddressAssignee(bool assignAll) : ILocalIpAddressAssignee
    {
        /// <inheritdoc />
        public bool IsLocallyAssigned(IPAddress address)
        {
            ArgumentNullException.ThrowIfNull(address);
            return assignAll;
        }

        /// <summary>
        /// Returns a fixed IPv4/IPv6 pair when assigning all, otherwise an empty list.
        /// </summary>
        /// <returns>Assigned unicast addresses for wildcard expansion tests.</returns>
        public IReadOnlyList<IPAddress> GetAssignedUnicastAddresses() =>
            assignAll ? [IPAddress.Parse("198.18.0.10"), IPAddress.Parse("2001:db8::10")] : [];
    }

    /// <summary>
    /// Test double that treats only the supplied addresses as locally assigned.
    /// </summary>
    /// <param name="assigned">Addresses considered present on a NIC.</param>
    internal sealed class AssignedLocalIpAddressAssignee(params IPAddress[] assigned) : ILocalIpAddressAssignee
    {
        /// <summary>Set of addresses treated as locally assigned.</summary>
        private readonly HashSet<IPAddress> _assigned = [.. assigned];

        /// <inheritdoc />
        public bool IsLocallyAssigned(IPAddress address)
        {
            ArgumentNullException.ThrowIfNull(address);
            return _assigned.Contains(address);
        }

        /// <summary>
        /// Returns a snapshot of the configured assigned addresses.
        /// </summary>
        /// <returns>Copy of the assigned address set.</returns>
        public IReadOnlyList<IPAddress> GetAssignedUnicastAddresses() => _assigned.ToArray();
    }
}
