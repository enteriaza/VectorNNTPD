using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.ArticleWork.SilentConsumerMonitor
{
    /// <summary>
    /// Background silent-consumer monitor hosted inside BackFillerService.
    /// Failures are logged and never propagate into article processing.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Observational only: never calls <c>RetireForRecoveryAsync</c> or changes ACK/NACK.
    /// Event 5328 recovery remains owned by Article Work reconcile.
    /// </para>
    /// <para>
    /// Each cycle stamps a local start time, projects live sessions, runs
    /// <see cref="SilentConsumerMonitorEngine.ObserveInstance"/>, prunes shared targets removed from the
    /// catalog, then (when Management is ready) fans out bounded parallel queue polls under a cycle
    /// deadline of <see cref="SilentConsumerMonitorDefaults.ManagementCycleBudgetSeconds"/>. Shared
    /// observation is applied on the loop thread after the fan-out settles so the engine stays
    /// single-threaded. The delay until the next cycle is <see cref="SilentConsumerMonitorDefaults.PollIntervalSeconds"/>
    /// minus elapsed time from the local start, so Management HTTP (per-request clamp up to 60s) cannot
    /// stretch instance cadence beyond one poll interval plus the bounded Management budget.
    /// </para>
    /// <para>
    /// Virtual host, Management base URL, and credentials come from live <see cref="RabbitMqOptions"/>
    /// (credentials refreshed from <c>nntpsharedconfig</c>). Queue targets come from the MySQL-backed
    /// provider catalog each cycle.
    /// </para>
    /// </remarks>
    internal sealed class SilentConsumerMonitorHostedService : BackgroundService
    {
        /// <summary>In-process observation engine (instance + shared evaluation and diagnostics).</summary>
        private readonly SilentConsumerMonitorEngine _engine;

        /// <summary>HTTP Management client used for shared-queue polls.</summary>
        private readonly IManagementQueueClient _management;

        /// <summary>Live Article Work consumer sessions projected each cycle.</summary>
        private readonly ArticleWorkConsumerService _consumers;

        /// <summary>Usable NNTP capacity used for expected-active targets and desired session counts.</summary>
        private readonly IBackboneUsableCapacityProvider _capacity;

        /// <summary>MySQL-backed provider catalog used to resolve queue targets each cycle.</summary>
        private readonly IBackFillerProviderCatalog _catalog;

        /// <summary>Public enable switch under <c>BackFiller:SilentConsumerMonitor</c>.</summary>
        private readonly IOptions<SilentConsumerMonitorOptions> _options;

        /// <summary>Live RabbitMQ options (vhost, Management BaseUrl, credentials).</summary>
        private readonly IOptions<RabbitMqOptions> _rabbitMq;

        /// <summary>Runtime options; <see cref="BackFillerRuntimeOptions.Fqdn"/> stamps diagnostic instance id.</summary>
        private readonly BackFillerRuntimeOptions _runtime;

        /// <summary>Hosted-service logger for Events 9100+.</summary>
        private readonly ILogger<SilentConsumerMonitorHostedService> _logger;

        /// <summary>Clock used for poll-interval and Management cycle-budget delays.</summary>
        private readonly TimeProvider _time;

        /// <summary>True after Event 9123 until Management becomes ready again (emit once per outage).</summary>
        private bool _loggedManagementUnavailable;

        /// <summary>
        /// Creates the background silent-consumer monitor hosted inside BackFillerService.
        /// </summary>
        /// <param name="engine">Observation engine that owns in-memory state machines and sample history.</param>
        /// <param name="management">Management HTTP client for shared-queue polls.</param>
        /// <param name="consumers">Article Work consumer service whose sessions are projected each cycle.</param>
        /// <param name="capacity">Usable backbone capacity for expected-active and desired-session counting.</param>
        /// <param name="catalog">Provider catalog supplying backbone/MaxSessions for queue targets.</param>
        /// <param name="options">Enable switch; when disabled the loop logs start and returns.</param>
        /// <param name="rabbitMq">Live RabbitMQ options for vhost/Management readiness and credentials.</param>
        /// <param name="runtime">Runtime options providing the FQDN stamped on diagnostics.</param>
        /// <param name="logger">Structured logger.</param>
        /// <param name="time">Time provider for cycle delay and Management budget.</param>
        /// <exception cref="ArgumentNullException">Thrown when any constructor argument is null.</exception>
        public SilentConsumerMonitorHostedService(
            SilentConsumerMonitorEngine engine,
            IManagementQueueClient management,
            ArticleWorkConsumerService consumers,
            IBackboneUsableCapacityProvider capacity,
            IBackFillerProviderCatalog catalog,
            IOptions<SilentConsumerMonitorOptions> options,
            IOptions<RabbitMqOptions> rabbitMq,
            BackFillerRuntimeOptions runtime,
            ILogger<SilentConsumerMonitorHostedService> logger,
            TimeProvider time)
        {
            ArgumentNullException.ThrowIfNull(engine);
            ArgumentNullException.ThrowIfNull(management);
            ArgumentNullException.ThrowIfNull(consumers);
            ArgumentNullException.ThrowIfNull(capacity);
            ArgumentNullException.ThrowIfNull(catalog);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(time);
            _engine = engine;
            _management = management;
            _consumers = consumers;
            _capacity = capacity;
            _catalog = catalog;
            _options = options;
            _rabbitMq = rabbitMq;
            _runtime = runtime;
            _logger = logger;
            _time = time;
        }

        /// <summary>
        /// Runs the monitor loop until cancelled or disabled: local observe on a fixed cadence, then
        /// bounded Management fan-out under a cycle deadline, then delay the remainder of the poll interval.
        /// </summary>
        /// <param name="stoppingToken">Host shutdown token; cancels delay and in-flight polls.</param>
        /// <returns>A task that completes when the loop exits (disabled, cancelled, or host stop).</returns>
        /// <remarks>
        /// Non-fatal cycle exceptions are logged as Management-degraded and do not stop the host.
        /// Fatal exceptions are not caught here.
        /// </remarks>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            if (!_options.Value.Enabled)
            {
                SilentConsumerMonitorLogMessages.Starting(_logger, _runtime.Fqdn, enabled: false, queueCount: 0);
                return;
            }

            var startedLogged = false;
            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    var cycleStarted = _time.GetTimestamp();
                    try
                    {
                        var targets = SilentConsumerMonitorTargets.Resolve(_catalog, _capacity);
                        if (!startedLogged)
                        {
                            SilentConsumerMonitorLogMessages.Starting(
                                _logger,
                                _runtime.Fqdn,
                                enabled: true,
                                queueCount: targets.Count);
                            startedLogged = true;
                        }

                        var observations = ProjectSessions();
                        var desired = CountDesiredSessions();
                        _ = _engine.ObserveInstance(observations, desired);
                        _engine.PruneQueues(targets.Select(static t => t.QueueName).ToArray());

                        if (!TryGetManagementReady(out var virtualHost, out var unavailableReason))
                        {
                            if (!_loggedManagementUnavailable)
                            {
                                SilentConsumerMonitorLogMessages.ManagementUnavailable(
                                    _logger,
                                    _runtime.Fqdn,
                                    unavailableReason);
                                _loggedManagementUnavailable = true;
                            }
                        }
                        else
                        {
                            if (_loggedManagementUnavailable)
                            {
                                _loggedManagementUnavailable = false;
                                SilentConsumerMonitorLogMessages.ManagementRecovered(_logger, _runtime.Fqdn);
                            }

                            await PollManagementQueuesAsync(virtualHost, targets, stoppingToken)
                                .ConfigureAwait(false);
                        }
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        SilentConsumerMonitorLogMessages.ManagementDegraded(
                            _logger,
                            _runtime.Fqdn,
                            consecutiveFailures: 1,
                            reason: "cycle:" + ex.GetType().Name);
                    }

                    try
                    {
                        await DelayUntilNextLocalCycleAsync(cycleStarted, stoppingToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                }
            }
            finally
            {
                SilentConsumerMonitorLogMessages.Stopped(_logger, _runtime.Fqdn);
            }
        }

        /// <summary>
        /// Fans out Management polls with a degree limit and a TimeProvider-backed cycle budget, then
        /// ingests completed (non-cancelled) results on this thread.
        /// </summary>
        /// <param name="virtualHost">Virtual host for Management URIs.</param>
        /// <param name="targets">Catalog queue targets for this cycle.</param>
        /// <param name="stoppingToken">Host shutdown token linked into the cycle CTS.</param>
        private async Task PollManagementQueuesAsync(
            string virtualHost,
            IReadOnlyList<SilentConsumerMonitorQueueTarget> targets,
            CancellationToken stoppingToken)
        {
            if (targets.Count == 0)
            {
                return;
            }

            var budget = TimeSpan.FromSeconds(SilentConsumerMonitorDefaults.ManagementCycleBudgetSeconds);
            using var cycleCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            var cycleToken = cycleCts.Token;
            var completed = new ConcurrentBag<(string QueueName, ManagementPollResult Poll, bool ExpectedActive)>();

            var pollTask = Parallel.ForEachAsync(
                targets,
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = SilentConsumerMonitorDefaults.ManagementPollDegreeOfParallelism,
                    CancellationToken = cycleToken,
                },
                async (target, ct) =>
                {
                    try
                    {
                        var poll = await _management
                            .GetQueueAsync(virtualHost, target.QueueName, ct)
                            .ConfigureAwait(false);
                        if (poll.Kind == ManagementPollKind.Cancelled)
                        {
                            // Cycle deadline / shutdown: do not append Unknown samples for unfinished polls.
                            return;
                        }

                        completed.Add((target.QueueName, poll, target.ExpectedActive));
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        // Parallel.ForEachAsync / caller cancel — skip ingest.
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        SilentConsumerMonitorLogMessages.ManagementPollFailed(
                            _logger,
                            _runtime.Fqdn,
                            target.QueueName,
                            "Exception",
                            ex.GetType().Name);
                    }
                });

            var budgetTask = Task.Delay(budget, _time, cycleToken);
            var winner = await Task.WhenAny(pollTask, budgetTask).ConfigureAwait(false);
            var budgetElapsedBeforeFanOutCompleted = winner == budgetTask && !pollTask.IsCompleted;
            if (budgetElapsedBeforeFanOutCompleted)
            {
                await cycleCts.CancelAsync().ConfigureAwait(false);
                try
                {
                    await pollTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected when the parallel fan-out observes the cancelled cycle token.
                }
            }
            else
            {
                try
                {
                    await pollTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (OperationCanceledException)
                {
                    // Cycle token cancelled without host stop (should be rare after WhenAny).
                }
            }

            // Emit 9124 only when the budget cancelled work that had not yet produced an ingestible
            // result. If every target already completed (fan-out task still settling) a TimeProvider
            // Advance that completes the budget Delay must not look like a Management deadline miss.
            if (budgetElapsedBeforeFanOutCompleted && completed.Count < targets.Count)
            {
                SilentConsumerMonitorLogMessages.ManagementCycleDeadlineExceeded(
                    _logger,
                    _runtime.Fqdn,
                    completed.Count,
                    targets.Count,
                    SilentConsumerMonitorDefaults.ManagementCycleBudgetSeconds);
            }

            foreach (var item in completed)
            {
                _ = _engine.ObserveSharedQueue(item.QueueName, item.Poll, item.ExpectedActive);
                if (item.Poll.Kind == ManagementPollKind.Success
                    && item.Poll.Snapshot is { } snap
                    && snap.HasRequiredGauges)
                {
                    var backbone = TryBackboneFromQueueName(item.QueueName);
                    BackFillerPrometheusMetrics.Current.SetBrokerQueueGauges(
                        backbone,
                        snap.MessagesReady ?? 0,
                        snap.MessagesUnacknowledged ?? 0,
                        snap.Consumers ?? 0,
                        snap.DeliverGetRate,
                        snap.AckRate);
                }
            }
        }

        /// <summary>Maps <c>backfiller.{backbone}</c> queue names onto the backbone label.</summary>
        /// <param name="queueName">Management queue name.</param>
        /// <returns>Canonical or raw backbone token; <c>unknown</c> when the prefix is absent.</returns>
        private static string TryBackboneFromQueueName(string queueName)
        {
            const string prefix = "backfiller.";
            if (string.IsNullOrWhiteSpace(queueName)
                || !queueName.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            {
                return "unknown";
            }

            return queueName[prefix.Length..];
        }

        /// <summary>
        /// Delays until <see cref="SilentConsumerMonitorDefaults.PollIntervalSeconds"/> have elapsed
        /// since <paramref name="cycleStarted"/> on <see cref="_time"/>, or returns immediately when
        /// the cycle already consumed the interval (for example after a full Management budget).
        /// </summary>
        /// <param name="cycleStarted">Timestamp from <see cref="TimeProvider.GetTimestamp"/> at cycle start.</param>
        /// <param name="stoppingToken">Host shutdown token.</param>
        private async Task DelayUntilNextLocalCycleAsync(long cycleStarted, CancellationToken stoppingToken)
        {
            var interval = TimeSpan.FromSeconds(SilentConsumerMonitorDefaults.PollIntervalSeconds);
            var elapsed = _time.GetElapsedTime(cycleStarted);
            var remaining = interval - elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                return;
            }

            await Task.Delay(remaining, _time, stoppingToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Returns whether live <see cref="RabbitMqOptions"/> can support a Management poll this cycle.
        /// Does not perform HTTP; a false result skips shared evaluation (instance monitoring already ran).
        /// </summary>
        /// <param name="virtualHost">
        /// Virtual host to poll (trimmed; defaults to <c>/</c> when options VirtualHost is blank).
        /// </param>
        /// <param name="reason">Non-secret unavailability reason when returning false; empty on success.</param>
        /// <returns>
        /// <see langword="true"/> when Management BaseUrl is configured and Username/Password are present
        /// (Password may be empty string once projected; null Password is treated as not ready).
        /// </returns>
        private bool TryGetManagementReady(out string virtualHost, out string reason)
        {
            var rabbit = _rabbitMq.Value;
            virtualHost = string.IsNullOrWhiteSpace(rabbit.VirtualHost) ? "/" : rabbit.VirtualHost.Trim();
            var baseUrl = rabbit.Management?.BaseUrl;
            if (string.IsNullOrWhiteSpace(baseUrl))
            {
                reason = "RabbitMQ:Management:BaseUrl is not configured.";
                return false;
            }

            if (string.IsNullOrWhiteSpace(rabbit.Username) || rabbit.Password is null)
            {
                reason = "RabbitMQ credentials are not available yet (awaiting nntpsharedconfig projection).";
                return false;
            }

            reason = string.Empty;
            return true;
        }

        /// <summary>
        /// Projects tracked consumer sessions with the same stall threshold reconcile uses (Event 5328).
        /// </summary>
        /// <returns>Immutable session projections for the current cycle.</returns>
        private List<SilentConsumerSessionObservation> ProjectSessions()
        {
            var sessions = _consumers.Sessions;
            var projected = new List<SilentConsumerSessionObservation>(sessions.Count);
            foreach (var session in sessions)
            {
                projected.Add(
                    SilentConsumerSessionObservation.FromSession(
                        session,
                        ArticleWorkConsumerService.ProcessingStallThreshold));
            }

            return projected;
        }

        /// <summary>
        /// Mirrors <c>ArticleWorkConsumerService.BuildDesiredSessions</c> slot counting:
        /// MaxSessions for each provider with usable NNTP capacity.
        /// </summary>
        /// <returns>Sum of MaxSessions across providers that currently have usable backbone capacity.</returns>
        private int CountDesiredSessions()
        {
            var total = 0;
            foreach (var provider in _catalog.Providers)
            {
                if (provider.MaxSessions <= 0)
                {
                    continue;
                }

                if (!_capacity.HasUsableCapacityForBackbone(provider.Backbone))
                {
                    continue;
                }

                total += provider.MaxSessions;
            }

            return total;
        }
    }
}
