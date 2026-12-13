using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.RabbitMq;

namespace VectorNNTPD.StorageService.Storage
{

    /// <summary>
    /// Publishes StorageServer capacity advertisements to <c>cache.broadcast</c> once per second.
    /// </summary>
    /// <remarks>
    /// Declares the durable fanout exchange so StorageServer can start before NNTPD.
    /// Uses the shared <see cref="RabbitMqService"/> connection; does not own TCP lifecycle.
    /// Heartbeat publication must not block clean shutdown.
    /// The periodic advertisement is the readiness signal. It starts only after this service starts,
    /// which is after the NNTP feed listener is accepting. Each advertisement carries wire fields
    /// version, serverId, fqdn, totalBytes, usedBytes, availableBytes, timestamp, and listenerPort
    /// (<see cref="StorageServerAdvertisement"/>; capacity from <see cref="IStorageCapacityReader"/>,
    /// typically the Healthy-JBOD aggregate). Publish uses <c>mandatory: false</c> (fanout).
    /// Stop publishes one transient Draining announcement after the loop has stopped and before the
    /// channel is disposed. A failed Draining publication is logged and does not block shutdown past
    /// <see cref="LifecycleAnnouncementTimeout"/>.
    /// </remarks>
    public sealed class StorageServerAdvertisementPublisherService : IApplicationService
    {
        /// <summary>
        /// Bound for one lifecycle publication. Shutdown continues when this elapses.
        /// </summary>
        private static readonly TimeSpan LifecycleAnnouncementTimeout = TimeSpan.FromSeconds(2);

        /// <summary>Shared RabbitMQ connectivity; does not own the TCP connection lifetime.</summary>
        private readonly IRabbitMqService _rabbitMq;
        /// <summary>Host runtime-options source; null when constructed with a fixed test snapshot.</summary>
        private readonly StorageServerRuntimeOptionsSource? _runtimeSource;
        /// <summary>Published runtime snapshot (FQDN, listener port) used in advertisement bodies.</summary>
        private StorageServerRuntimeOptions? _runtime;
        /// <summary>Supplies the Healthy-JBOD capacity aggregate embedded in each heartbeat.</summary>
        private readonly IStorageCapacityReader _capacityReader;
        /// <summary>Clock used for advertisement timestamps and the one-second publish cadence.</summary>
        private readonly TimeProvider _timeProvider;
        /// <summary>Bound for each <c>PublishConfirmedAsync</c> wait.</summary>
        private readonly TimeSpan _publishConfirmTimeout;
        /// <summary>Structured logger for publish, Draining, and channel lifecycle events.</summary>
        private readonly ILogger<StorageServerAdvertisementPublisherService> _logger;
        /// <summary>Serializes capacity and Draining publishes on the shared confirm channel.</summary>
        private readonly SemaphoreSlim _publishGate = new(1, 1);
        /// <summary>Linked CTS cancelled on stop; ends the heartbeat loop.</summary>
        private CancellationTokenSource? _shutdownCts;
        /// <summary>Background one-second advertisement loop; null when stopped.</summary>
        private Task? _loop;
        /// <summary>Confirm publish channel for <c>cache.broadcast</c>; null when idle or disposed.</summary>
        private IRabbitMqPublishChannel? _channel;
        /// <summary>0 = not started / stopped; 1 = started.</summary>
        private int _started;
        /// <summary>1 stops further capacity advertisements after shutdown begins.</summary>
        private int _stopAdvertisements;
        /// <summary>1 after a successful start armed lifecycle Draining on stop.</summary>
        private int _lifecycleArmed;
        /// <summary>1 after Draining was published or attempted once.</summary>
        private int _drainingPublished;
        /// <summary>Last peer-visible UTC tick emitted by <see cref="NextTimestamp"/>.</summary>
        private long _lastTimestampTicks;

        /// <summary>Initializes a new advertisement publisher for tests that already have a runtime snapshot.</summary>
        /// <param name="rabbitMq">Shared RabbitMQ connectivity service.</param>
        /// <param name="runtime">Already-published StorageServer runtime options.</param>
        /// <param name="capacityReader">Source of advertised byte totals.</param>
        /// <param name="logger">Structured publisher logger.</param>
        /// <param name="timeProvider">Optional clock; defaults to <see cref="TimeProvider.System"/>.</param>
        /// <param name="publishConfirmTimeout">
        /// Optional confirm wait override; defaults to 10s when omitted (tests).
        /// </param>
        internal StorageServerAdvertisementPublisherService(
            IRabbitMqService rabbitMq,
            StorageServerRuntimeOptions runtime,
            IStorageCapacityReader capacityReader,
            ILogger<StorageServerAdvertisementPublisherService> logger,
            TimeProvider? timeProvider = null,
            TimeSpan? publishConfirmTimeout = null)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(capacityReader);
            ArgumentNullException.ThrowIfNull(logger);
            _rabbitMq = rabbitMq;
            _runtime = runtime;
            _capacityReader = capacityReader;
            _logger = logger;
            _timeProvider = timeProvider ?? TimeProvider.System;
            _publishConfirmTimeout = publishConfirmTimeout is { } configured && configured > TimeSpan.Zero
                ? configured
                : TimeSpan.FromSeconds(10);
        }

        /// <summary>
        /// Initializes the host publisher. Runtime options are read when <see cref="StartAsync"/> runs,
        /// after <c>nntpsharedconfig</c> has been published.
        /// </summary>
        /// <param name="rabbitMq">Shared RabbitMQ connectivity service.</param>
        /// <param name="runtimeSource">Source of the validated StorageServer runtime snapshot.</param>
        /// <param name="capacityReader">Source of advertised byte totals.</param>
        /// <param name="rabbitMqOptions">Bound RabbitMQ options supplying publish-confirm timeout.</param>
        /// <param name="logger">Structured publisher logger.</param>
        /// <param name="timeProvider">Optional clock; defaults to <see cref="TimeProvider.System"/>.</param>
        public StorageServerAdvertisementPublisherService(
            IRabbitMqService rabbitMq,
            StorageServerRuntimeOptionsSource runtimeSource,
            IStorageCapacityReader capacityReader,
            IOptions<RabbitMqOptions> rabbitMqOptions,
            ILogger<StorageServerAdvertisementPublisherService> logger,
            TimeProvider? timeProvider = null)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(runtimeSource);
            ArgumentNullException.ThrowIfNull(capacityReader);
            ArgumentNullException.ThrowIfNull(rabbitMqOptions);
            ArgumentNullException.ThrowIfNull(logger);
            _rabbitMq = rabbitMq;
            _runtimeSource = runtimeSource;
            _capacityReader = capacityReader;
            _logger = logger;
            _timeProvider = timeProvider ?? TimeProvider.System;
            _publishConfirmTimeout = StoragePublishConfirm.ResolveConfirmTimeout(rabbitMqOptions.Value);
        }

        /// <summary>Gets the published runtime snapshot; throws when start has not published it.</summary>
        /// <exception cref="InvalidOperationException">Thrown when runtime options are not yet available.</exception>
        private StorageServerRuntimeOptions Runtime =>
            _runtime ?? throw new InvalidOperationException("StorageServer runtime options have not been published.");

        /// <inheritdoc />
        public string Name => "StorageServerAdvertisementPublisher";

        /// <inheritdoc />
        public Task? Execution => _loop;

        /// <summary>Gets how many advertisements were published successfully (tests).</summary>
        /// <value>Monotonic count of confirmed capacity publications.</value>
        internal long PublishedCount => Volatile.Read(ref _publishedCount);

        /// <summary>Backing counter for <see cref="PublishedCount"/>.</summary>
        private long _publishedCount;

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            Volatile.Write(ref _stopAdvertisements, 0);
            Interlocked.Exchange(ref _drainingPublished, 0);

            try
            {
                _runtime ??= _runtimeSource?.Current
                    ?? throw new InvalidOperationException("StorageServer runtime options have not been published.");

                _shutdownCts = new CancellationTokenSource();
                await EnsureExchangeAsync(cancellationToken).ConfigureAwait(false);
                await EnsurePublishChannelAsync(cancellationToken).ConfigureAwait(false);
                Volatile.Write(ref _lifecycleArmed, 1);
                _loop = RunPublishLoopAsync(_shutdownCts.Token);
                StorageServerAdvertisementLogMessages.Started(_logger, CacheFleetTopology.BroadcastExchangeName);
            }
            catch
            {
                await StopCoreAsync().ConfigureAwait(false);
                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken) => StopCoreAsync();

        /// <summary>Publishes one advertisement immediately (tests).</summary>
        /// <param name="cancellationToken">Cancels the publication wait.</param>
        /// <returns>A task that completes when the confirmed publish finishes or is skipped.</returns>
        internal Task PublishOnceAsync(CancellationToken cancellationToken) =>
            PublishAdvertisementAsync(cancellationToken);

        /// <summary>
        /// Publishes capacity advertisements on <see cref="CacheFleetTopology.AdvertisementInterval"/> until cancelled.
        /// </summary>
        /// <param name="cancellationToken">Shutdown token that ends the loop.</param>
        private async Task RunPublishLoopAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    try
                    {
                        await PublishAdvertisementAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        StorageServerAdvertisementLogMessages.PublishFailed(_logger, ex);
                    }

                    try
                    {
                        await Task.Delay(CacheFleetTopology.AdvertisementInterval, _timeProvider, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }
                }
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>
        /// Publishes one capacity advertisement with Reader contract byte fields and listener port.
        /// </summary>
        /// <param name="cancellationToken">Cancels gate wait or confirmed publish.</param>
        private async Task PublishAdvertisementAsync(CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref _stopAdvertisements) == 1)
            {
                return;
            }

            var capacity = _capacityReader.Read();
            var advertisement = new StorageServerAdvertisement(
                StorageServerAdvertisementWireProtocol.CurrentVersion,
                Runtime.ServerId,
                Runtime.Fqdn,
                capacity.TotalBytes,
                capacity.UsedBytes,
                capacity.AvailableBytes,
                NextTimestamp(),
                Runtime.BindPortTls);

            var body = StorageServerAdvertisementWireProtocol.SerializeV1(advertisement);
            await _publishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var channel = await EnsurePublishChannelAsync(cancellationToken).ConfigureAwait(false);
                await StoragePublishConfirm.PublishConfirmedAsync(
                        channel,
                        new RabbitMqConfirmedPublication(
                            CacheFleetTopology.BroadcastExchangeName,
                            // Fanout ignores the key. The common publisher rejects empty keys;
                            // the exchange name matches the other durable fanout publications.
                            RoutingKey: CacheFleetTopology.BroadcastExchangeName,
                            MessageId: Guid.NewGuid().ToString("D"),
                            AppId: Runtime.Fqdn,
                            CorrelationId: null,
                            ContentType: StorageServerAdvertisementWireProtocol.JsonContentType,
                            RequestIdHeader: null,
                            ExpirationMilliseconds: CacheFleetTopology.AdvertisementExpirationMilliseconds,
                            Persistent: false,
                            Mandatory: false,
                            Body: body),
                        _publishConfirmTimeout,
                        cancellationToken)
                    .ConfigureAwait(false);
                Interlocked.Increment(ref _publishedCount);
            }
            finally
            {
                _publishGate.Release();
            }
        }

        /// <summary>Declares the durable <c>cache.broadcast</c> fanout exchange.</summary>
        /// <param name="cancellationToken">Cancels topology channel creation or declare.</param>
        /// <exception cref="InvalidOperationException">Thrown when the RabbitMQ connection is not ready.</exception>
        private async Task EnsureExchangeAsync(CancellationToken cancellationToken)
        {
            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ connection is not ready for cache broadcast declaration.");
            }

            await using var channel = await handle.Connection
                .CreateTopologyChannelAsync(cancellationToken)
                .ConfigureAwait(false);
            await channel.ExchangeDeclareAsync(
                    CacheFleetTopology.BroadcastExchangeName,
                    CacheFleetTopology.BroadcastExchangeType,
                    durable: true,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>Returns an open confirm publish channel, creating one on the current connection if needed.</summary>
        /// <param name="cancellationToken">Cancels channel creation.</param>
        /// <returns>Open publish channel owned by this service.</returns>
        /// <exception cref="InvalidOperationException">Thrown when the RabbitMQ connection is not ready.</exception>
        private async Task<IRabbitMqPublishChannel> EnsurePublishChannelAsync(CancellationToken cancellationToken)
        {
            var existing = _channel;
            if (existing is { IsOpen: true })
            {
                return existing;
            }

            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ connection is not ready for StorageServer advertisement publish.");
            }

            var channel = await handle.Connection
                .CreatePublishChannelAsync(handle.Generation, cancellationToken)
                .ConfigureAwait(false);
            var previous = Interlocked.Exchange(ref _channel, channel);
            if (previous is not null)
            {
                await previous.DisposeAsync().ConfigureAwait(false);
            }

            return channel;
        }

        /// <summary>
        /// Publishes at most one Draining announcement under <see cref="LifecycleAnnouncementTimeout"/>.
        /// </summary>
        private async Task PublishDrainingAsync()
        {
            if (Volatile.Read(ref _lifecycleArmed) == 0
                || Interlocked.Exchange(ref _drainingPublished, 1) == 1)
            {
                return;
            }

            using var timeout = new CancellationTokenSource(LifecycleAnnouncementTimeout);
            try
            {
                await PublishDrainingAnnouncementAsync(timeout.Token).ConfigureAwait(false);
                StorageServerAdvertisementLogMessages.LifecycleDrainingPublished(
                    _logger,
                    Runtime.Fqdn,
                    Runtime.ServerId);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                StorageServerAdvertisementLogMessages.LifecycleAnnouncementFailed(
                    _logger,
                    ex,
                    nameof(StorageServerLifecycleState.Draining));
            }
        }

        /// <summary>Publishes a Draining lifecycle announcement on <c>cache.broadcast</c>.</summary>
        /// <param name="cancellationToken">Cancels gate wait or confirmed publish (bounded by stop).</param>
        private async Task PublishDrainingAnnouncementAsync(CancellationToken cancellationToken)
        {
            var announcement = new StorageServerLifecycleAnnouncement(
                StorageServerLifecycleWireProtocol.CurrentVersion,
                Runtime.ServerId,
                Runtime.Fqdn,
                StorageServerLifecycleState.Draining,
                NextTimestamp(),
                Runtime.BindPortTls);
            var body = StorageServerLifecycleWireProtocol.SerializeV1(announcement);
            await _publishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var channel = await EnsurePublishChannelAsync(cancellationToken).ConfigureAwait(false);
                await StoragePublishConfirm.PublishConfirmedAsync(
                        channel,
                        new RabbitMqConfirmedPublication(
                            CacheFleetTopology.BroadcastExchangeName,
                            RoutingKey: CacheFleetTopology.BroadcastExchangeName,
                            MessageId: Guid.NewGuid().ToString("D"),
                            AppId: Runtime.Fqdn,
                            CorrelationId: null,
                            ContentType: StorageServerAdvertisementWireProtocol.JsonContentType,
                            RequestIdHeader: null,
                            ExpirationMilliseconds: CacheFleetTopology.AdvertisementExpirationMilliseconds,
                            Persistent: false,
                            Mandatory: false,
                            Body: body),
                        _publishConfirmTimeout,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                _publishGate.Release();
            }
        }

        /// <summary>
        /// Returns a UTC timestamp strictly after the previous publication from this process.
        /// Peers use it to order this process's advertisements and its Draining announcement.
        /// It is not a process identity.
        /// </summary>
        private DateTimeOffset NextTimestamp()
        {
            var nowTicks = _timeProvider.GetUtcNow().ToUniversalTime().UtcTicks;
            var last = Volatile.Read(ref _lastTimestampTicks);
            var ticks = nowTicks > last ? nowTicks : last + 1;
            Volatile.Write(ref _lastTimestampTicks, ticks);
            return new DateTimeOffset(ticks, TimeSpan.Zero);
        }

        /// <summary>
        /// Stops capacity advertisements, awaits the loop, publishes Draining, then disposes the channel.
        /// </summary>
        private async Task StopCoreAsync()
        {
            Volatile.Write(ref _stopAdvertisements, 1);
            if (_shutdownCts is not null)
            {
                await _shutdownCts.CancelAsync().ConfigureAwait(false);
            }

            var loop = Interlocked.Exchange(ref _loop, null);
            if (loop is not null)
            {
                try
                {
                    await loop.ConfigureAwait(false);
                }
                catch (OperationCanceledException ex)
                {
                    ExpectedException.Ignore(ex);
                }
            }

            await PublishDrainingAsync().ConfigureAwait(false);

            var channel = Interlocked.Exchange(ref _channel, null);
            if (channel is not null)
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }

            _shutdownCts?.Dispose();
            _shutdownCts = null;
            Interlocked.Exchange(ref _started, 0);
            StorageServerAdvertisementLogMessages.Stopped(_logger);
        }
    }
}
