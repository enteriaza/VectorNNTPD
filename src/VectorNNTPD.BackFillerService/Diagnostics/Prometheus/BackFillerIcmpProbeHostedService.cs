using System.Collections.Concurrent;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.Common.Core;

namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>
    /// Independent ICMP echo probes for configured provider hosts. Never acquires NNTP leases.
    /// </summary>
    /// <remarks>
    /// Starts with the process. Each cycle sends <see cref="BackFillerIcmpProbeOptions.EchoCount"/> echoes
    /// per catalog host and publishes the mean successful RTT. Production probes resolve the host to an
    /// address first, ping that address, and log the resolved target once per host per cycle. A failed or
    /// unsupported echo does not stop the service. When every echo in a burst fails, probe success is 0 and
    /// the previous RTT is left unchanged. Cycles do not overlap. Shutdown cancellation abandons the
    /// in-flight burst without publishing a partial average.
    /// </remarks>
    internal sealed class BackFillerIcmpProbeHostedService : BackgroundService
    {
        private readonly IOptionsMonitor<BackFillerIcmpProbeOptions> _options;
        private readonly IBackFillerProviderCatalog _catalog;
        private readonly IBackFillerPrometheusMetrics _metrics;
        private readonly ILogger<BackFillerIcmpProbeHostedService> _logger;
        private readonly TimeProvider _time;
        private readonly Func<string, int, CancellationToken, Task<IcmpProbeResult>>? _probeAsync;
        private readonly ConcurrentDictionary<string, string> _lastResolvedAddress =
            new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Creates the ICMP probe hosted service for DI.</summary>
        /// <param name="options">Live ICMP probe options.</param>
        /// <param name="catalog">Provider catalog supplying Host targets.</param>
        /// <param name="metrics">Prometheus recorder.</param>
        /// <param name="logger">Lifecycle logger.</param>
        /// <param name="time">Clock for intervals; defaults to <see cref="TimeProvider.System"/> when unresolved.</param>
        public BackFillerIcmpProbeHostedService(
            IOptionsMonitor<BackFillerIcmpProbeOptions> options,
            IBackFillerProviderCatalog catalog,
            IBackFillerPrometheusMetrics metrics,
            ILogger<BackFillerIcmpProbeHostedService> logger,
            TimeProvider? time = null)
            : this(options, catalog, metrics, logger, time, probeAsync: null)
        {
        }

        /// <summary>Creates the ICMP probe hosted service with an injectable probe (tests).</summary>
        /// <param name="options">Live ICMP probe options.</param>
        /// <param name="catalog">Provider catalog supplying Host targets.</param>
        /// <param name="metrics">Prometheus recorder.</param>
        /// <param name="logger">Lifecycle logger.</param>
        /// <param name="time">Clock for intervals; defaults to <see cref="TimeProvider.System"/>.</param>
        /// <param name="probeAsync">Optional probe delegate for tests. Null uses resolve-then-ping.</param>
        internal BackFillerIcmpProbeHostedService(
            IOptionsMonitor<BackFillerIcmpProbeOptions> options,
            IBackFillerProviderCatalog catalog,
            IBackFillerPrometheusMetrics metrics,
            ILogger<BackFillerIcmpProbeHostedService> logger,
            TimeProvider? time,
            Func<string, int, CancellationToken, Task<IcmpProbeResult>>? probeAsync)
        {
            _options = options ?? throw new ArgumentNullException(nameof(options));
            _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
            _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _time = time ?? TimeProvider.System;
            // Null means production resolve-once then ping-by-address. Tests inject a host-level probe.
            _probeAsync = probeAsync;
        }

        /// <inheritdoc />
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var options = _options.CurrentValue;
            PrometheusExporterLogMessages.IcmpProbeStarted(
                _logger,
                options.IntervalSeconds,
                options.TimeoutMilliseconds,
                BackFillerIcmpProbeOptions.EchoCount);

            try
            {
                await RunGuardedCycleAsync(stoppingToken).ConfigureAwait(false);
                var intervalSeconds = Math.Clamp(
                    options.IntervalSeconds,
                    BackFillerIcmpProbeOptions.MinimumIntervalSeconds,
                    BackFillerIcmpProbeOptions.MaximumIntervalSeconds);
                using var timer = new PeriodicTimer(TimeSpan.FromSeconds(intervalSeconds), _time);
                while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
                {
                    await RunGuardedCycleAsync(stoppingToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Cancellation is the expected outcome of this wait.
            }
        }

        /// <summary>Runs one cycle and keeps the hosted service alive when a cycle faults.</summary>
        private async Task RunGuardedCycleAsync(CancellationToken cancellationToken)
        {
            try
            {
                await RunProbeCycleAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                PrometheusExporterLogMessages.IcmpProbeFailed(_logger, "cycle", "catalog", "-", ex.GetType().Name);
            }
        }

        /// <summary>Runs one sequential probe cycle over catalog providers.</summary>
        internal async Task RunProbeCycleAsync(CancellationToken cancellationToken)
        {
            var options = _options.CurrentValue;
            var timeoutMs = options.TimeoutMilliseconds;
            var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            foreach (var provider in _catalog.Providers)
            {
                cancellationToken.ThrowIfCancellationRequested();
                seen.Add(provider.Backbone);
                await ProbeProviderAsync(provider, timeoutMs, cancellationToken).ConfigureAwait(false);
            }

            using var loopEnumerator19 = (BackFillerRabbitMqTopology.ProviderBackbones).GetEnumerator();
            while (loopEnumerator19.MoveNext())
            {
                var backbone = loopEnumerator19.Current;
                if (!seen.Contains(backbone))
                {
                    _metrics.SetIcmpProbeSuccess(backbone, success: false);
                }
            }
        }

        private async Task ProbeProviderAsync(
            BackFillerProviderDefinition provider,
            int timeoutMs,
            CancellationToken cancellationToken)
        {
            if (string.IsNullOrWhiteSpace(provider.Host))
            {
                _metrics.SetIcmpProbeSuccess(provider.Backbone, success: false);
                return;
            }

            double sum = 0;
            var successes = 0;
            string? failureType = null;
            string? resolvedAddress = null;
            string? addressFamily = null;

            IPAddress? target = null;
            if (_probeAsync is null)
            {
                try
                {
                    var addresses = await Dns
                        .GetHostAddressesAsync(provider.Host, cancellationToken)
                        .ConfigureAwait(false);
                    target = SelectProbeAddress(addresses);
                    if (target is null)
                    {
                        failureType = nameof(SocketException);
                    }
                    else
                    {
                        resolvedAddress = target.ToString();
                        addressFamily = target.AddressFamily == AddressFamily.InterNetwork ? "IPv4" : "IPv6";
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    failureType = ex.GetType().Name;
                }
            }

            for (var echo = 0; echo < BackFillerIcmpProbeOptions.EchoCount; echo++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    IcmpProbeResult result;
                    if (_probeAsync is { } customProbe)
                    {
                        result = await customProbe(provider.Host, timeoutMs, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    else if (target is null)
                    {
                        break;
                    }
                    else
                    {
                        result = await PingAddressAsync(target, timeoutMs, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    if (!string.IsNullOrWhiteSpace(result.ResolvedAddress))
                    {
                        resolvedAddress = result.ResolvedAddress;
                        addressFamily = result.AddressFamily;
                    }

                    if (result.Success)
                    {
                        sum += result.RoundtripTimeMilliseconds;
                        successes++;
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    failureType = ex.GetType().Name;
                }
            }

            var addressForLog = string.IsNullOrWhiteSpace(resolvedAddress) ? "-" : resolvedAddress;
            var familyForLog = string.IsNullOrWhiteSpace(addressFamily) ? "-" : addressFamily;
            ObserveResolvedAddress(provider.Backbone, provider.Host, addressForLog);

            if (successes > 0)
            {
                var mean = sum / successes;
                _metrics.SetIcmpRttMilliseconds(provider.Backbone, mean);
                _metrics.SetIcmpProbeSuccess(provider.Backbone, success: true);
                PrometheusExporterLogMessages.IcmpProbeResult(
                    _logger,
                    provider.Backbone,
                    provider.Host,
                    addressForLog,
                    familyForLog,
                    successes,
                    BackFillerIcmpProbeOptions.EchoCount,
                    mean);
                return;
            }

            _metrics.SetIcmpProbeSuccess(provider.Backbone, success: false);
            PrometheusExporterLogMessages.IcmpProbeResult(
                _logger,
                provider.Backbone,
                provider.Host,
                addressForLog,
                familyForLog,
                successes: 0,
                BackFillerIcmpProbeOptions.EchoCount,
                rttMilliseconds: 0);
            if (failureType is not null)
            {
                PrometheusExporterLogMessages.IcmpProbeFailed(
                    _logger,
                    provider.Backbone,
                    provider.Host,
                    addressForLog,
                    failureType);
            }
        }

        /// <summary>
        /// Records the resolved probe address and logs when it changes for a backbone.
        /// </summary>
        private void ObserveResolvedAddress(string backbone, string host, string address)
        {
            if (address is "-")
            {
                return;
            }

            if (IsSuspiciousProbeAddress(address))
            {
                PrometheusExporterLogMessages.IcmpProbeSuspiciousAddress(_logger, backbone, host, address);
            }

            if (_lastResolvedAddress.TryGetValue(backbone, out var previous)
                && !string.Equals(previous, address, StringComparison.OrdinalIgnoreCase))
            {
                PrometheusExporterLogMessages.IcmpProbeTargetChanged(
                    _logger,
                    backbone,
                    host,
                    previous,
                    address);
            }

            _lastResolvedAddress[backbone] = address;
        }

        /// <summary>
        /// Sends one ICMP echo to an already-resolved address. RTT is <see cref="PingReply.RoundtripTime"/> only.
        /// </summary>
        private static async Task<IcmpProbeResult> PingAddressAsync(
            IPAddress target,
            int timeoutMilliseconds,
            CancellationToken cancellationToken)
        {
            using var ping = new Ping();
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            linked.CancelAfter(timeoutMilliseconds);
            var buffer = new byte[32];
            var reply = await ping
                .SendPingAsync(
                    target,
                    TimeSpan.FromMilliseconds(timeoutMilliseconds),
                    buffer,
                    options: null,
                    cancellationToken: linked.Token)
                .ConfigureAwait(false);
            var family = target.AddressFamily == AddressFamily.InterNetwork ? "IPv4" : "IPv6";
            if (reply.Status == IPStatus.Success)
            {
                return new IcmpProbeResult(
                    Success: true,
                    RoundtripTimeMilliseconds: reply.RoundtripTime,
                    ResolvedAddress: target.ToString(),
                    AddressFamily: family);
            }

            return new IcmpProbeResult(
                Success: false,
                RoundtripTimeMilliseconds: 0,
                ResolvedAddress: target.ToString(),
                AddressFamily: family);
        }

        /// <summary>
        /// Prefers IPv4 when present so dual-stack hosts yield a stable probe family; otherwise the first address.
        /// </summary>
        internal static IPAddress? SelectProbeAddress(IReadOnlyList<IPAddress> addresses)
        {
            if (addresses.Count == 0)
            {
                return null;
            }

            for (var i = 0; i < addresses.Count; i++)
            {
                if (addresses[i].AddressFamily == AddressFamily.InterNetwork)
                {
                    return addresses[i];
                }
            }

            return addresses[0];
        }

        /// <summary>
        /// True for loopback, link-local, and RFC 2544 / common fake-IP proxy ranges that are not real provider edges.
        /// </summary>
        internal static bool IsSuspiciousProbeAddress(string addressText)
        {
            if (!IPAddress.TryParse(addressText, out var address))
            {
                return false;
            }

            if (IPAddress.IsLoopback(address) || address.IsIPv6LinkLocal || address.IsIPv6SiteLocal)
            {
                return true;
            }

            if (address.AddressFamily == AddressFamily.InterNetwork)
            {
                var bytes = address.GetAddressBytes();
                // 198.18.0.0/15 — RFC 2544 benchmarking and Clash/V2Ray-style fake-IP DNS.
                if (bytes[0] == 198 && bytes[1] is 18 or 19)
                {
                    return true;
                }

                // 169.254.0.0/16 link-local.
                if (bytes[0] == 169 && bytes[1] == 254)
                {
                    return true;
                }
            }

            return false;
        }

        /// <summary>Result of one ICMP echo attempt.</summary>
        /// <param name="Success">Whether the echo completed successfully.</param>
        /// <param name="RoundtripTimeMilliseconds">RTT from <see cref="PingReply.RoundtripTime"/> when successful.</param>
        /// <param name="ResolvedAddress">Resolved IP that was pinged, when known.</param>
        /// <param name="AddressFamily">IPv4 or IPv6 when <paramref name="ResolvedAddress"/> is set.</param>
        internal readonly record struct IcmpProbeResult(
            bool Success,
            double RoundtripTimeMilliseconds,
            string? ResolvedAddress = null,
            string? AddressFamily = null);
    }
}
