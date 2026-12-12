using Microsoft.Extensions.Configuration;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.StorageService.Configuration
{

    /// <summary>
    /// Copies StorageServer-owned bind settings and the ACME state directory onto Common
    /// <see cref="AcmeCloudflareOptions"/>.
    /// </summary>
    /// <remarks>
    /// Directory URL, renewal days, zone id, DNS suffix, account email, certificate password,
    /// and the Cloudflare API key are published from <c>nntpsharedconfig</c> and are not copied
    /// here. <see cref="AcmeCloudflareOptions.IncludeNewsHostnameInCertificate"/> is always
    /// <see langword="false"/>. Cleartext <see cref="AcmeCloudflareOptions.BindPort"/>
    /// is copied from <see cref="StorageServerOptions.BindPort"/> (default 0) and is
    /// never listened on by StorageServer.
    /// </remarks>
    public static class StorageServerAcmeCloudflareOptionsAdapter
    {
        /// <summary>
        /// Applies bind settings, the ACME state directory, and an optional root Cloudflare operation
        /// timeout onto <paramref name="destination"/>. Shared database fields are left for
        /// <c>nntpsharedconfig</c>.
        /// </summary>
        /// <param name="destination">Common ACME/Cloudflare options instance being configured.</param>
        /// <param name="source">Bound StorageServer options supplying bind and state-directory values.</param>
        /// <param name="configuration">
        /// Root configuration; only <see cref="AcmeCloudflareOptions.CloudFlareOperationTimeout"/>
        /// is read when present and parseable as a <see cref="TimeSpan"/>.
        /// </param>
        public static void Apply(
            AcmeCloudflareOptions destination,
            StorageServerOptions source,
            IConfiguration configuration)
        {
            ArgumentNullException.ThrowIfNull(destination);
            ArgumentNullException.ThrowIfNull(source);
            ArgumentNullException.ThrowIfNull(configuration);

            destination.BindAddress = source.BindAddress is { Length: > 0 } ? source.BindAddress : [];
            destination.BindPort = source.BindPort;
            destination.BindPortTls = source.BindPortTls ?? 0;
            destination.AcmeStateDir = ResolveAcmeStateDir(source);
            destination.IncludeNewsHostnameInCertificate = false;

            var timeout = configuration[nameof(AcmeCloudflareOptions.CloudFlareOperationTimeout)];
            if (!string.IsNullOrWhiteSpace(timeout) && TimeSpan.TryParse(timeout, out var parsed))
            {
                destination.CloudFlareOperationTimeout = parsed;
            }
        }

        /// <summary>
        /// Selects the ACME state directory: trimmed <see cref="StorageServerOptions.AcmeStateDir"/>,
        /// else trimmed <see cref="StorageServerOptions.CertificateDirectory"/>, else the Common default.
        /// </summary>
        /// <param name="source">Bound StorageServer options.</param>
        /// <returns>Non-empty ACME state directory path (may be relative).</returns>
        private static string ResolveAcmeStateDir(StorageServerOptions source)
        {
            if (!string.IsNullOrWhiteSpace(source.AcmeStateDir))
            {
                return source.AcmeStateDir.Trim();
            }

            return string.IsNullOrWhiteSpace(source.CertificateDirectory)
                ? AcmeCloudflareOptions.DefaultAcmeStateDir
                : source.CertificateDirectory.Trim();
        }
    }
}
