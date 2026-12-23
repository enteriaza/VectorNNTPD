using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Cloudflare;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Hosting;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Logging;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Volumes;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.StorageService.Tests.Hosting
{

    /// <summary>
    /// Proves the advertisement publisher follows the NNTP listener in
    /// <see cref="ApplicationServiceManager"/> registration order.
    /// </summary>
    public sealed class StorageServerFleetLifecycleOrderTests
    {
        [Fact]
        /// <summary>
        /// While the listener start is held, the advertisement publisher has not started or published.
        /// </summary>
        public async Task AdvertisementPublisher_DoesNotStartBeforeNntpListener()
        {
            await using var session = await FleetSession.StartHeldAtListenerAsync();
            Assert.NotEqual(StorageNntpListenerState.Running, session.Listener.State);
            Assert.Equal(0, session.Publisher.PublishedCount);
            Assert.Null(session.Publisher.Execution);
            Assert.DoesNotContain(
                session.Connection.PublishChannels.SelectMany(static channel => channel.Publications),
                static publication => IsDraining(publication));
        }

        [Fact]
        /// <summary>
        /// After full start, the publisher emits advertisements and not draining announcements.
        /// </summary>
        public async Task AdvertisementPublisher_StartsAfterNntpListener()
        {
            await using var session = await FleetSession.StartAsync();
            Assert.Equal(StorageNntpListenerState.Running, session.Listener.State);
            await WaitForAsync(() => session.Publisher.PublishedCount >= 1, TimeSpan.FromSeconds(5));
            var publications = session.Connection.PublishChannels.SelectMany(static channel => channel.Publications).ToArray();
            Assert.Contains(publications, static publication => IsAdvertisement(publication));
            Assert.DoesNotContain(publications, static publication => IsDraining(publication));
        }

        [Fact]
        /// <summary>
        /// On shutdown, the publisher stop completes before the listener stop begins and publication freezes.
        /// </summary>
        public async Task AdvertisementPublisher_StopsBeforeNntpListener()
        {
            await using var session = await FleetSession.StartAsync(traceStops: true);
            await WaitForAsync(() => session.Publisher.PublishedCount >= 1, TimeSpan.FromSeconds(5));
            await session.StopAsync();
            var publisherEnd = session.StopEvents.IndexOf("end:StorageServerAdvertisementPublisher");
            var listenerBegin = session.StopEvents.IndexOf("begin:StorageNntpListener");
            Assert.True(publisherEnd >= 0);
            Assert.True(listenerBegin > publisherEnd);
            Assert.Equal(session.PublishedCountWhenListenerStopBegan, session.Publisher.PublishedCount);
            Assert.Equal(1, session.DrainingCountWhenListenerStopBegan);
        }

        [Fact]
        /// <summary>
        /// Listener bind failure during startup prevents advertisement publisher start.
        /// </summary>
        public async Task StartupFailure_DoesNotAdvertise()
        {
            var port = GetFreePort();
            using var occupied = new TcpListener(IPAddress.IPv6Any, port);
            occupied.Server.DualMode = true;
            occupied.Start();
            await using var session = await FleetSession.CreateAsync(port);
            var failure = await Record.ExceptionAsync(() => session.Manager.StartAsync(CancellationToken.None));
            Assert.NotNull(failure);
            Assert.Equal(0, session.Publisher.PublishedCount);
            Assert.Null(session.Publisher.Execution);
            Assert.NotEqual(StorageNntpListenerState.Running, session.Listener.State);
            Assert.DoesNotContain(
                session.Connection.PublishChannels.SelectMany(static channel => channel.Publications),
                static publication => IsDraining(publication));
        }

        [Fact]
        /// <summary>
        /// After stop, the publisher execution loop completes and Execution is cleared.
        /// </summary>
        public async Task Shutdown_DoesNotLeaveAdvertisementLoop()
        {
            await using var session = await FleetSession.StartAsync();
            await WaitForAsync(() => session.Publisher.Execution is not null, TimeSpan.FromSeconds(5));
            var loop = session.Publisher.Execution;
            Assert.NotNull(loop);
            await session.StopAsync();
            Assert.True(loop.IsCompleted);
            Assert.Null(session.Publisher.Execution);
        }

        /// <summary>
        /// Polls a condition until true or timeout.
        /// </summary>
        /// <param name="condition">Condition to satisfy.</param>
        /// <param name="timeout">Maximum wait.</param>
        /// <exception cref="TimeoutException">Thrown when the condition is not met in time.</exception>
        private static async Task WaitForAsync(Func<bool> condition, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!condition())
            {
                if (DateTime.UtcNow > deadline)
                {
                    throw new TimeoutException("Condition was not met before timeout.");
                }

                await Task.Delay(10);
            }
        }

        /// <summary>
        /// Returns whether a publication body parses as a capacity advertisement.
        /// </summary>
        /// <param name="publication">Confirmed RabbitMQ publication.</param>
        /// <returns>True when the body is advertisement V1.</returns>
        private static bool IsAdvertisement(RabbitMqConfirmedPublication publication) =>
            StorageServerAdvertisementWireProtocol.TryParseV1(publication.Body.Span, out var advertisement, out _)
            && advertisement is not null;

        /// <summary>
        /// Returns whether a publication body is a draining lifecycle announcement.
        /// </summary>
        /// <param name="publication">Confirmed RabbitMQ publication.</param>
        /// <returns>True when the announcement state is Draining.</returns>
        private static bool IsDraining(RabbitMqConfirmedPublication publication) =>
            StorageServerLifecycleWireProtocol.TryParseV1(publication.Body.Span, out var announcement, out _, out _)
            && announcement!.State == StorageServerLifecycleState.Draining;

        /// <summary>
        /// Reserves an ephemeral loopback TCP port.
        /// </summary>
        /// <returns>Unused local TCP port.</returns>
        private static int GetFreePort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }

        /// <summary>
        /// Owns a Storage host/manager session for advertisement-vs-listener lifecycle assertions.
        /// </summary>
        private sealed class FleetSession : IAsyncDisposable
        {
            /// <summary>Recording RabbitMQ factory used by the session host.</summary>
            private readonly RecordingStorageServerRabbitMqConnectionFactory _factory;
            /// <summary>Signals HoldListener to continue starting the real listener.</summary>
            private readonly TaskCompletionSource<bool> _releaseListener =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>True when startup is held at the listener gate.</summary>
            private readonly bool _held;
            /// <summary>True after StopAsync has run.</summary>
            private bool _stopped;

            /// <summary>
            /// Creates a session over an already-built host and resolved listener/publisher services.
            /// </summary>
            /// <param name="host">Built Storage host.</param>
            /// <param name="listener">NNTP listener service.</param>
            /// <param name="publisher">Advertisement publisher service.</param>
            /// <param name="factory">Recording RabbitMQ factory.</param>
            /// <param name="held">Whether listener start is held.</param>
            private FleetSession(
                IHost host,
                StorageNntpListenerService listener,
                StorageServerAdvertisementPublisherService publisher,
                RecordingStorageServerRabbitMqConnectionFactory factory,
                bool held)
            {
                AppHost = host;
                Listener = listener;
                Publisher = publisher;
                _factory = factory;
                _held = held;
            }

            /// <summary>Underlying Generic Host.</summary>
            public IHost AppHost { get; }

            /// <summary>Application service manager driving ordered start/stop.</summary>
            public ApplicationServiceManager Manager { get; private set; } = null!;

            /// <summary>NNTP listener under observation.</summary>
            public StorageNntpListenerService Listener { get; }

            /// <summary>Advertisement publisher under observation.</summary>
            public StorageServerAdvertisementPublisherService Publisher { get; }

            /// <summary>Last recording connection created by the factory.</summary>
            public RecordingStorageServerRabbitMqConnection Connection =>
                _factory.LastConnection
                ?? throw new InvalidOperationException("RabbitMQ connection was not created.");

            /// <summary>Ordered begin/end stop trace events when stop tracing is enabled.</summary>
            public List<string> StopEvents { get; } = [];

            /// <summary>Publisher PublishedCount captured when listener stop began.</summary>
            public long PublishedCountWhenListenerStopBegan { get; private set; }

            /// <summary>Draining publication count captured when listener stop began.</summary>
            public int DrainingCountWhenListenerStopBegan { get; private set; }

            /// <summary>Signaled when HoldListener enters StartAsync before releasing the real start.</summary>
            public TaskCompletionSource ListenerEntered { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>In-flight Manager.StartAsync when held at the listener.</summary>
            private Task Starting { get; set; } = Task.CompletedTask;

            /// <summary>Starts a session held after entering listener StartAsync but before bind completes.</summary>
            /// <returns>Held fleet session.</returns>
            public static Task<FleetSession> StartHeldAtListenerAsync() =>
                StartAsync(holdListener: true, traceStops: false);

            /// <summary>
            /// Creates and optionally starts a fleet session.
            /// </summary>
            /// <param name="holdListener">When true, holds at listener start.</param>
            /// <param name="traceStops">When true, wraps services to record stop order.</param>
            /// <returns>Fleet session.</returns>
            public static async Task<FleetSession> StartAsync(bool holdListener = false, bool traceStops = false)
            {
                var session = await CreateAsync(GetFreePort(), holdListener, traceStops);
                if (!holdListener)
                {
                    await session.Manager.StartAsync(CancellationToken.None);
                    return session;
                }

                session.Starting = session.Manager.StartAsync(CancellationToken.None);
                await session.ListenerEntered.Task.WaitAsync(TimeSpan.FromSeconds(30));
                return session;
            }

            /// <summary>Creates an unstarted session bound to the given TLS port.</summary>
            /// <param name="port">BindPortTls value.</param>
            /// <returns>Unstarted fleet session.</returns>
            public static Task<FleetSession> CreateAsync(int port) =>
                CreateAsync(port, holdListener: false, traceStops: false);

            /// <summary>Releases a held listener if needed, then stops the manager once.</summary>
            public async Task StopAsync()
            {
                if (_stopped)
                {
                    return;
                }

                _stopped = true;
                if (_held)
                {
                    _releaseListener.TrySetResult(true);
                    try
                    {
                        await Starting.WaitAsync(TimeSpan.FromSeconds(30));
                    }
                    // codeql[cs/catch-of-all-exceptions] Best-effort test cleanup must tolerate any filesystem or disposal failure.
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        _ = ex.GetType(); // observed: expected during test teardown/cleanup
                        // A startup failure is reported by the caller. Shutdown still runs below.
                    }
                }

                await Manager.StopAsync(CancellationToken.None);
            }

            /// <summary>Stops the session and disposes the host.</summary>
            public async ValueTask DisposeAsync()
            {
                try
                {
                    await StopAsync();
                }
                finally
                {
                    AppHost.Dispose();
                }
            }

            /// <summary>
            /// Builds the host, asserts production order, and wraps listener/stop tracing as requested.
            /// </summary>
            /// <param name="port">TLS bind port.</param>
            /// <param name="holdListener">Whether to wrap the listener with HoldListener.</param>
            /// <param name="traceStops">Whether to wrap services with StopTrace.</param>
            /// <returns>Configured fleet session.</returns>
            private static Task<FleetSession> CreateAsync(int port, bool holdListener, bool traceStops)
            {
                var factory = new RecordingStorageServerRabbitMqConnectionFactory();
                var host = CreateHost(port, factory);
                var ordered = host.Services.GetServices<IApplicationService>().ToArray();
                AssertProductionOrder(ordered);
                var listener = host.Services.GetRequiredService<StorageNntpListenerService>();
                var publisher = host.Services.GetRequiredService<StorageServerAdvertisementPublisherService>();
                var session = new FleetSession(host, listener, publisher, factory, holdListener);
                var services = ordered.Select(service => service switch
                {
                    StorageNntpListenerService when holdListener => new HoldListener(
                        listener,
                        session.ListenerEntered,
                        session._releaseListener),
                    StorageNntpListenerService when traceStops => new StopTrace(
                        service,
                        session.StopEvents,
                        () =>
                        {
                            session.PublishedCountWhenListenerStopBegan = publisher.PublishedCount;
                            session.DrainingCountWhenListenerStopBegan = session.Connection.PublishChannels
                                .SelectMany(static channel => channel.Publications)
                                .Count(static publication => IsDraining(publication));
                        }),
                    _ when traceStops => new StopTrace(service, session.StopEvents, onStopBegin: null),
                    _ => service,
                }).ToArray();

                session.Manager = new ApplicationServiceManager(
                    services,
                    host.Services.GetRequiredService<IApplicationLifecycleOptions>(),
                    NullLogger<ApplicationServiceManager>.Instance);
                return Task.FromResult(session);
            }

            /// <summary>Asserts the 14-service production registration order for Storage hosting.</summary>
            /// <param name="ordered">Resolved IApplicationService sequence.</param>
            private static void AssertProductionOrder(IApplicationService[] ordered)
            {
                Assert.Equal(14, ordered.Length);
                Assert.IsType<NntpDbService>(ordered[0]);
                Assert.IsType<VectorNNTPD.StorageService.NntpDb.StorageServerSharedConfigurationService>(ordered[1]);
                Assert.IsType<CloudflareDnsReconciliationApplicationService>(ordered[2]);
                Assert.IsType<RabbitMqService>(ordered[3]);
                Assert.IsType<StorageCacheRequestsConsumerService>(ordered[4]);
                Assert.IsType<StorageVolumeHealthMonitorService>(ordered[5]);
                Assert.IsType<SmartMonitoringService>(ordered[6]);
                Assert.IsType<StorageCapacityMonitorService>(ordered[7]);
                Assert.IsType<VectorNNTPD.StorageService.Storage.Hot.HotArticleDatastoreService>(ordered[8]);
                Assert.IsType<VectorNNTPD.StorageService.Storage.Hot.HotSegmentMigrationService>(ordered[9]);
                Assert.IsType<VectorNNTPD.StorageService.Storage.Reconciliation.StorageReconciliationCoordinatorService>(ordered[10]);
                Assert.IsType<ImmediateAcmeReadyApplicationService>(ordered[11]);
                Assert.IsType<StorageNntpListenerService>(ordered[12]);
                Assert.IsType<StorageServerAdvertisementPublisherService>(ordered[13]);
            }

            /// <summary>Builds a Storage host with fakes suitable for fleet lifecycle tests.</summary>
            /// <param name="port">TLS bind port.</param>
            /// <param name="factory">Recording RabbitMQ connection factory.</param>
            /// <returns>Built host.</returns>
            private static IHost CreateHost(int port, RecordingStorageServerRabbitMqConnectionFactory factory)
            {
                var builder = Host.CreateApplicationBuilder([]);
                var pairs = StorageServerTestOptions.CreateValidConfigurationPairs();
                pairs["StorageServer:BindPortTls"] = port.ToString();
                builder.Configuration.AddInMemoryCollection(pairs);
                builder.Services.AddSingleton<ILocalIpAddressAssignee>(new FakeLocalIpAddressAssignee(assignAll: true));
                builder.Services.AddSingleton<ICloudflareDnsReconciler>(new NoOpCloudflareDnsReconciler());
                builder.ConfigureStorageServerLogging();
                builder.ConfigureStorageServerPlatformHosting();
                builder.AddStorageServerHosting();
                StorageServerTestOptions.UseTestJbodPhysicalDiskIdentity(builder.Services);
                builder.Services.AddSingleton<INntpDbConnectionFactory, FakeNntpDbConnectionFactory>();
                builder.Services.AddSingleton<IRabbitMqConnectionFactory>(factory);
                ReplaceAcme(builder.Services);
                return builder.Build();
            }

            /// <summary>Replaces ACME application service with ImmediateAcmeReadyApplicationService.</summary>
            /// <param name="services">Service collection after hosting registration.</param>
            private static void ReplaceAcme(IServiceCollection services)
            {
                for (var i = 0; i < services.Count; i++)
                {
                    if (services[i].ServiceType == typeof(IApplicationService)
                        && services[i].ImplementationType == typeof(VectorNNTPD.StorageService.Acme.AcmeCertificateApplicationService))
                    {
                        services[i] = ServiceDescriptor.Singleton<IApplicationService, ImmediateAcmeReadyApplicationService>();
                    }
                }
            }
        }

        /// <summary>
        /// Decorator that signals entry then waits for release before starting the real listener.
        /// </summary>
        private sealed class HoldListener : IApplicationService
        {
            /// <summary>Real NNTP listener being held.</summary>
            private readonly StorageNntpListenerService _inner;
            /// <summary>Signaled when StartAsync is entered.</summary>
            private readonly TaskCompletionSource _entered;
            /// <summary>Released by the session to continue listener start.</summary>
            private readonly TaskCompletionSource<bool> _release;

            /// <summary>Creates a hold decorator around the listener.</summary>
            /// <param name="inner">Real listener.</param>
            /// <param name="entered">Signaled on StartAsync entry.</param>
            /// <param name="release">Gate released before inner start.</param>
            public HoldListener(
                StorageNntpListenerService inner,
                TaskCompletionSource entered,
                TaskCompletionSource<bool> release)
            {
                _inner = inner;
                _entered = entered;
                _release = release;
            }

            /// <inheritdoc />
            public string Name => _inner.Name;

            /// <inheritdoc />
            public Task? Execution => _inner.Execution;

            /// <inheritdoc />
            public async Task StartAsync(CancellationToken cancellationToken)
            {
                _entered.TrySetResult();
                await _release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                await _inner.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            /// <inheritdoc />
            public Task StopAsync(CancellationToken cancellationToken) => _inner.StopAsync(cancellationToken);
        }

        /// <summary>
        /// Decorator that records begin/end stop events and optional pre-stop snapshots.
        /// </summary>
        private sealed class StopTrace : IApplicationService
        {
            /// <summary>Wrapped application service.</summary>
            private readonly IApplicationService _inner;
            /// <summary>Shared stop-event log.</summary>
            private readonly List<string> _events;
            /// <summary>Optional callback invoked at the start of StopAsync.</summary>
            private readonly Action? _onStopBegin;

            /// <summary>Creates a stop-tracing decorator.</summary>
            /// <param name="inner">Service to wrap.</param>
            /// <param name="events">Shared event list.</param>
            /// <param name="onStopBegin">Optional pre-stop callback.</param>
            public StopTrace(IApplicationService inner, List<string> events, Action? onStopBegin)
            {
                _inner = inner;
                _events = events;
                _onStopBegin = onStopBegin;
            }

            /// <inheritdoc />
            public string Name => _inner.Name;

            /// <inheritdoc />
            public Task? Execution => _inner.Execution;

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken) => _inner.StartAsync(cancellationToken);

            /// <inheritdoc />
            public async Task StopAsync(CancellationToken cancellationToken)
            {
                _onStopBegin?.Invoke();
                _events.Add("begin:" + Name);
                await _inner.StopAsync(cancellationToken).ConfigureAwait(false);
                _events.Add("end:" + Name);
            }
        }
    }
}
