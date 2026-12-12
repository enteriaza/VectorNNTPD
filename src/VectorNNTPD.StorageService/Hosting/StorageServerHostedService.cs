using System.Diagnostics;
using System.Net;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Networking;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Logging;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Networking.Listeners;

namespace VectorNNTPD.StorageService.Hosting
{

    /// <summary>
    /// Integrates <see cref="ApplicationLifecycle"/> with the .NET Generic Host.
    /// </summary>
    /// <remarks>
    /// <see cref="StartAsync"/> starts supervised application services and reaches
    /// <see cref="ApplicationState.Running"/> before the background wait loop begins.
    /// Unexpected supervised-service termination stops the Generic Host via
    /// <see cref="StorageServerHostShutdown"/>.
    /// </remarks>
    public sealed class StorageServerHostedService : BackgroundService
    {
        /// <summary>Common application lifecycle started and awaited by this hosted service.</summary>
        private readonly ApplicationLifecycle _lifecycle;

        /// <summary>One-shot shutdown and unexpected-termination host stop coordinator.</summary>
        private readonly StorageServerHostShutdown _hostShutdown;

        /// <summary>Bound StorageServer options (application name and diagnostics).</summary>
        private readonly IOptions<StorageServerOptions> _options;

        /// <summary>ACME/Cloudflare options used for bind-address and TLS endpoint diagnostics.</summary>
        private readonly IOptions<AcmeCloudflareOptions> _acmeOptions;

        /// <summary>Resolves Cloudflare DNS publication addresses from bind configuration.</summary>
        private readonly IBindAddressResolver _bindAddressResolver;

        /// <summary>Hosted-service logger.</summary>
        private readonly ILogger<StorageServerHostedService> _logger;

        /// <summary>
        /// Creates the Generic Host bridge over the Common application lifecycle.
        /// </summary>
        /// <param name="lifecycle">Application lifecycle to start, wait on, and stop.</param>
        /// <param name="hostShutdown">Shutdown coordinator shared with unexpected-termination handling.</param>
        /// <param name="options">StorageServer options.</param>
        /// <param name="acmeOptions">ACME/Cloudflare bind options for startup diagnostics.</param>
        /// <param name="bindAddressResolver">Resolver for Cloudflare A/AAAA publication addresses.</param>
        /// <param name="logger">Hosted-service logger.</param>
        public StorageServerHostedService(
            ApplicationLifecycle lifecycle,
            StorageServerHostShutdown hostShutdown,
            IOptions<StorageServerOptions> options,
            IOptions<AcmeCloudflareOptions> acmeOptions,
            IBindAddressResolver bindAddressResolver,
            ILogger<StorageServerHostedService> logger)
        {
            ArgumentNullException.ThrowIfNull(lifecycle);
            ArgumentNullException.ThrowIfNull(hostShutdown);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(acmeOptions);
            ArgumentNullException.ThrowIfNull(bindAddressResolver);
            ArgumentNullException.ThrowIfNull(logger);

            _lifecycle = lifecycle;
            _hostShutdown = hostShutdown;
            _options = options;
            _acmeOptions = acmeOptions;
            _bindAddressResolver = bindAddressResolver;
            _logger = logger;
        }

        /// <summary>
        /// Logs bind/TLS/DNS diagnostics, starts the application lifecycle to Running, then starts the background wait loop.
        /// </summary>
        /// <param name="cancellationToken">Cancels lifecycle start.</param>
        public override async Task StartAsync(CancellationToken cancellationToken)
        {
            var sw = Stopwatch.StartNew();
            HostingLogMessages.HostStartingApplication(_logger, _options.Value.ApplicationName);
            LogBindAddressDiagnostics();

            await _lifecycle.StartAsync(cancellationToken).ConfigureAwait(false);

            HostingLogMessages.ApplicationEnteredRunning(_logger, sw.ElapsedMilliseconds);

            await base.StartAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Emits structured diagnostics for configured bind tokens, planned TLS endpoints, and resolved Cloudflare addresses.
        /// </summary>
        private void LogBindAddressDiagnostics()
        {
            var acme = _acmeOptions.Value;
            var tokens = acme.BindAddress is { Length: > 0 } ? acme.BindAddress : ["*"];
            var addresses = tokens
                .Where(static token => !string.IsNullOrWhiteSpace(token)
                    && !AcmeCloudflareOptions.IsBindAddressWildcard(token)
                    && IPAddress.TryParse(token.Trim(), out _))
                .Select(static token => IPAddress.Parse(token.Trim()))
                .ToList();

            var ipv4Configured = string.Join(
                ", ",
                addresses
                    .Where(static a => a.AddressFamily == System.Net.Sockets.AddressFamily.InterNetwork)
                    .Select(IpAddressEligibility.ToDnsContent));
            var ipv6Configured = string.Join(
                ", ",
                addresses
                    .Where(static a => a.AddressFamily == System.Net.Sockets.AddressFamily.InterNetworkV6)
                    .Select(IpAddressEligibility.ToDnsContent));
            HostingLogMessages.BindAddressesConfigured(
                _logger,
                string.Join(", ", tokens),
                string.IsNullOrEmpty(ipv4Configured) ? "(none)" : ipv4Configured,
                string.IsNullOrEmpty(ipv6Configured) ? "(none)" : ipv6Configured);

            var bindings = ListenEndpointPlanner.Plan(tokens, acme.BindPortTls);
            var endpoints = string.Join(
                ", ",
                bindings.Select(static b => FormatEndpoint(b.Address, b.Port)));
            HostingLogMessages.TlsListenerEndpointsPlanned(
                _logger,
                string.IsNullOrEmpty(endpoints) ? "(none)" : endpoints);

            var resolved = _bindAddressResolver.Resolve(_acmeOptions.Value);
            var aRecords = string.Join(", ", resolved.IPv4.Select(IpAddressEligibility.ToDnsContent));
            var aaaaRecords = string.Join(", ", resolved.IPv6.Select(IpAddressEligibility.ToDnsContent));
            HostingLogMessages.CloudflareDnsAddressesResolved(
                _logger,
                string.IsNullOrEmpty(aRecords) ? "(none)" : aRecords,
                string.IsNullOrEmpty(aaaaRecords) ? "(none)" : aaaaRecords);
        }

        /// <summary>Formats a listen endpoint for diagnostics (<c>[ipv6]:port</c> or <c>ipv4:port</c>).</summary>
        /// <param name="address">Listen address.</param>
        /// <param name="port">Listen port.</param>
        /// <returns>Human-readable endpoint string.</returns>
        private static string FormatEndpoint(IPAddress address, int port)
        {
            if (address.AddressFamily == System.Net.Sockets.AddressFamily.InterNetworkV6)
            {
                return $"[{IpAddressEligibility.ToDnsContent(address)}]:{port}";
            }

            return $"{IpAddressEligibility.ToDnsContent(address)}:{port}";
        }

        /// <summary>
        /// Waits on the application lifecycle until cancellation, unexpected termination, or clean stop.
        /// </summary>
        /// <param name="stoppingToken">Host stopping token.</param>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            try
            {
                await _lifecycle.WaitAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                HostingLogMessages.HostedServiceExecutionCanceled(_logger);
            }
            catch (InvalidOperationException ex)
            {
                HostingLogMessages.UnexpectedApplicationServiceTermination(_logger, ex);
                _hostShutdown.NotifyUnexpectedTermination();
            }
        }

        /// <summary>
        /// Requests one-shot application shutdown, then stops the background service base type.
        /// </summary>
        /// <param name="cancellationToken">Cancels shutdown wait.</param>
        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            HostingLogMessages.HostStoppingApplication(_logger, _options.Value.ApplicationName);

            try
            {
                await _hostShutdown.RequestShutdownAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                await base.StopAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
