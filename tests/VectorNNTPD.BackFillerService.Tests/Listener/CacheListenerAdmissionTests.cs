using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Hosting;
using VectorNNTPD.BackFillerService.Listener;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Retention;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Networking.Certificates;

namespace VectorNNTPD.BackFillerService.Tests.Listener
{
    /// <summary>
    /// Cache listener admission over real loopback sockets: the cap under concurrent connects, rejected connections
    /// holding no slot, exactly-once slot release on every termination path, the session idle timeout through TLS,
    /// and independence of the TLS handshake budget from the idle deadline.
    /// </summary>
    /// <remarks>
    /// The session idle clock is a <see cref="ManualTimeProvider"/>. The handshake timeout uses real time, as in production.
    /// Waits poll observable listener state with a generous upper bound and do not assert on elapsed time.
    /// </remarks>
    public sealed class CacheListenerAdmissionTests
    {
        /// <summary>Upper bound for a polled condition. A guard against hangs, not a timing input.</summary>
        private static readonly TimeSpan Guard = TimeSpan.FromSeconds(15);

        /// <summary>Event id of <see cref="CacheListenerLogMessages.ConnectionTimedOut"/>.</summary>
        private const int TimedOutEventId = 5407;

        /// <summary>Event id of <see cref="CacheListenerLogMessages.CapacityRejected"/>.</summary>
        private const int CapacityRejectedEventId = 5409;

        /// <summary>
        /// Forty simultaneous connects against a cap of four admit exactly four. The other thirty-six are rejected,
        /// take no slot, and produce one rate-limited Warning. After the held clients leave, the full cap is available again.
        /// </summary>
        [Fact]
        public async Task Concurrent_connects_never_exceed_the_cap_and_rejections_take_no_slot()
        {
            const int cap = 4;
            const int attempts = 40;
            await using var context = await Context.StartAsync(cap);
            var clients = await Task.WhenAll(Enumerable.Range(0, attempts).Select(_ => ConnectTcpAsync(context.Port)));
            try
            {
                await WaitUntilAsync(() =>
                    context.Service.ConnectionWarnings.Observed(CacheListenerConnectionWarning.CapacityRejected) == attempts - cap);
                Assert.Equal(cap, context.Service.ActiveConnections);
                Assert.Single(context.Logger.Entries, static entry => entry.EventId.Id == CapacityRejectedEventId);
                Assert.Equal(
                    attempts - cap - 1,
                    context.Service.ConnectionWarnings.Suppressed(CacheListenerConnectionWarning.CapacityRejected));
            }
            finally
            {
                foreach (var client in clients)
                {
                    VectorNNTPD.Common.Core.DisposalHelpers.Release(client);
                }
            }

            await WaitUntilAsync(() => context.Service.ActiveConnections == 0);

            var again = await Task.WhenAll(Enumerable.Range(0, cap + 1).Select(_ => ConnectTcpAsync(context.Port)));
            try
            {
                await WaitUntilAsync(() =>
                    context.Service.ConnectionWarnings.Observed(CacheListenerConnectionWarning.CapacityRejected) == attempts - cap + 1);
                Assert.Equal(cap, context.Service.ActiveConnections);
            }
            finally
            {
                foreach (var client in again)
                {
                    VectorNNTPD.Common.Core.DisposalHelpers.Release(client);
                }
            }
        }

        /// <summary>
        /// Normal QUIT, idle timeout, handshake failure, and a transport reset each release their slot once. With a cap of
        /// two, exactly two later connections are admitted, which a double release would break. Disposal then releases
        /// a live TLS session and a connection still in its handshake.
        /// </summary>
        [Fact]
        public async Task Slots_are_released_exactly_once_on_every_termination_path()
        {
            const int cap = 2;
            await using var context = await Context.StartAsync(cap);

            await using (var quit = await ConnectTlsAsync(context.Port))
            {
                await ReadGreetingAsync(quit.Stream);
                await quit.Stream.WriteAsync("QUIT\r\n"u8.ToArray());
                var closing = new byte["205 Connection closing\r\n"u8.Length];
                await quit.Stream.ReadExactlyAsync(closing);
                await WaitUntilAsync(() => context.Service.ActiveConnections == 0);
            }

            await using (var idle = await ConnectTlsAsync(context.Port))
            {
                await ReadGreetingAsync(idle.Stream);
                Assert.Equal(1, context.Service.ActiveConnections);
                context.Clock.Advance(TimeSpan.FromSeconds(60));
                await WaitUntilAsync(() => context.Service.ActiveConnections == 0);
                Assert.True(HasTimeout(context.Logger, "idle"));
            }

            using (var garbage = await ConnectTcpAsync(context.Port))
            {
                await garbage.GetStream().WriteAsync("GET / HTTP/1.0\r\n\r\n"u8.ToArray());
                await WaitUntilAsync(() => context.Service.ActiveConnections == 0);
            }

            var reset = await ConnectTlsAsync(context.Port);
            await ReadGreetingAsync(reset.Stream);
            reset.Tcp.Client.LingerState = new LingerOption(true, 0);
            reset.Tcp.Client.Close();
            await WaitUntilAsync(() => context.Service.ActiveConnections == 0);
            await reset.DisposeAsync();

            await using var live = await ConnectTlsAsync(context.Port);
            await ReadGreetingAsync(live.Stream);
            using var held = await ConnectTcpAsync(context.Port);
            await WaitUntilAsync(() => context.Service.ActiveConnections == cap);
            using var rejected = await ConnectTcpAsync(context.Port);
            await WaitUntilAsync(() =>
                context.Service.ConnectionWarnings.Observed(CacheListenerConnectionWarning.CapacityRejected) == 1);
            Assert.Equal(cap, context.Service.ActiveConnections);

            await context.Service.DisposeAsync();
            Assert.Equal(0, context.Service.ActiveConnections);
        }

        /// <summary>
        /// Through real TLS, an idle session is closed by the session clock and logged with stage <c>idle</c>.
        /// A silent socket that never sends a ClientHello is closed by the real-time handshake budget with stage
        /// <c>tls-handshake</c>, while the established session, already older than that budget, stays open until its own
        /// idle deadline.
        /// </summary>
        [Fact]
        public async Task Tls_handshake_budget_and_idle_timeout_are_independent()
        {
            await using var context = await Context.StartAsync(
                cap: 8,
                handshakeTimeout: TimeSpan.FromMilliseconds(500));

            await using var session = await ConnectTlsAsync(context.Port);
            await ReadGreetingAsync(session.Stream);
            using var silent = await ConnectTcpAsync(context.Port);
            await WaitUntilAsync(() => context.Service.ActiveConnections == 1
                && HasTimeout(context.Logger, "tls-handshake"));
            Assert.False(HasTimeout(context.Logger, "idle"));

            context.Clock.Advance(TimeSpan.FromSeconds(60) - TimeSpan.FromTicks(1));
            Assert.Equal(1, context.Service.ActiveConnections);
            context.Clock.Advance(TimeSpan.FromTicks(1));
            await WaitUntilAsync(() => context.Service.ActiveConnections == 0 && HasTimeout(context.Logger, "idle"));
        }

        /// <summary>DATE through real TLS is 500 and the session stays open for a following command.</summary>
        [Fact]
        public async Task Date_over_tls_is_unknown_and_the_session_stays_open()
        {
            await using var context = await Context.StartAsync(cap: 2);
            await using var client = await ConnectTlsAsync(context.Port);
            await ReadGreetingAsync(client.Stream);
            await client.Stream.WriteAsync("DATE\r\nARTICLE <missing@example.test>\r\n"u8.ToArray());

            var expected = "500 Unknown command\r\n430 No Such Article Found\r\n"u8.ToArray();
            var actual = new byte[expected.Length];
            await client.Stream.ReadExactlyAsync(actual);
            Assert.Equal(expected, actual);
            Assert.Equal(1, context.Service.ActiveConnections);
        }

        /// <summary>Reports whether a ConnectionTimedOut Warning with <paramref name="stage"/> was logged.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="stage">Expected <c>stage=</c> value.</param>
        /// <returns><see langword="true"/> when such an entry exists.</returns>
        private static bool HasTimeout(CollectingLogger<CacheListenerService> logger, string stage) =>
            logger.Entries.Any(entry => entry.EventId.Id == TimedOutEventId
                && entry.Message.Contains("stage=" + stage + " ", StringComparison.Ordinal));

        /// <summary>Polls <paramref name="predicate"/> until it holds or <see cref="Guard"/> elapses.</summary>
        /// <param name="predicate">Observable listener condition.</param>
        /// <returns>A task that completes when the condition holds.</returns>
        private static Task WaitUntilAsync(Func<bool> predicate) => ArticleWorkTestDeliveries.WaitUntilAsync(predicate, Guard);

        /// <summary>Opens a plain TCP connection that sends nothing, so the listener waits in its TLS handshake.</summary>
        /// <param name="port">Listener port.</param>
        /// <returns>The connected client.</returns>
        private static async Task<TcpClient> ConnectTcpAsync(int port)
        {
            var tcp = new TcpClient();
            await tcp.ConnectAsync(IPAddress.Loopback, port);
            return tcp;
        }

        /// <summary>Opens a TLS client that accepts the test certificate.</summary>
        /// <param name="port">Listener port.</param>
        /// <returns>The authenticated client.</returns>
        private static async Task<TlsClient> ConnectTlsAsync(int port)
        {
            var tcp = await ConnectTcpAsync(port);
            var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false, static (_, _, _, _) => true);
            await ssl.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
            {
                TargetHost = "localhost",
                EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
            });
            return new TlsClient(tcp, ssl);
        }

        /// <summary>Reads and checks the 201 greeting.</summary>
        /// <param name="stream">Authenticated client stream.</param>
        /// <returns>A task that completes after the greeting.</returns>
        private static async Task ReadGreetingAsync(SslStream stream)
        {
            var expected = "201 NNTP Service Ready, posting prohibited\r\n"u8.ToArray();
            var greeting = new byte[expected.Length];
            await stream.ReadExactlyAsync(greeting);
            Assert.Equal(expected, greeting);
        }

        /// <summary>Allocates an ephemeral loopback port.</summary>
        /// <returns>A port that was free when checked.</returns>
        private static int GetFreePort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }

        /// <summary>TCP client and its TLS stream.</summary>
        /// <param name="tcp">Underlying TCP client.</param>
        /// <param name="stream">Authenticated stream over <paramref name="tcp"/>.</param>
        private sealed class TlsClient(TcpClient tcp, SslStream stream) : IAsyncDisposable
        {
            /// <summary>Gets the underlying TCP client.</summary>
            public TcpClient Tcp { get; } = tcp;

            /// <summary>Gets the authenticated stream.</summary>
            public SslStream Stream { get; } = stream;

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                try
                {
                    await Stream.DisposeAsync();
                }
                catch (IOException)
                {
                    // The test may already have reset the connection.
                }
                catch (ObjectDisposedException)
                {
                    // The test may already have closed the socket.
                }

                Tcp.Dispose();
            }
        }

        /// <summary>Started listener with a manual session clock and a collecting logger.</summary>
        private sealed class Context : IAsyncDisposable
        {
            /// <summary>Stores the started listener and its dependencies.</summary>
            /// <param name="service">Running listener.</param>
            /// <param name="authority">Retention authority used by the listener.</param>
            /// <param name="certificates">Published test certificate provider.</param>
            /// <param name="clock">Session and warning-limiter clock.</param>
            /// <param name="logger">Listener logger.</param>
            /// <param name="port">Bound TLS port.</param>
            private Context(
                CacheListenerService service,
                ArticleRetentionAuthority authority,
                TlsCertificateContextProvider certificates,
                ManualTimeProvider clock,
                CollectingLogger<CacheListenerService> logger,
                int port)
            {
                Service = service;
                Authority = authority;
                Certificates = certificates;
                Clock = clock;
                Logger = logger;
                Port = port;
            }

            /// <summary>Gets the running listener.</summary>
            public CacheListenerService Service { get; }

            /// <summary>Gets the retention authority.</summary>
            public ArticleRetentionAuthority Authority { get; }

            /// <summary>Gets the certificate provider.</summary>
            public TlsCertificateContextProvider Certificates { get; }

            /// <summary>Gets the session idle and warning-limiter clock.</summary>
            public ManualTimeProvider Clock { get; }

            /// <summary>Gets the listener logger.</summary>
            public CollectingLogger<CacheListenerService> Logger { get; }

            /// <summary>Gets the bound TLS port.</summary>
            public int Port { get; }

            /// <summary>Starts a loopback listener with the given cap and default idle timeout.</summary>
            /// <param name="cap">MaxActiveConnections.</param>
            /// <param name="handshakeTimeout">TLS handshake budget. Null keeps the configured default.</param>
            /// <returns>The started context.</returns>
            internal static async Task<Context> StartAsync(int cap, TimeSpan? handshakeTimeout = null)
            {
                var options = BackFillerTestOptions.CreateValid();
                options.BindPortTls = GetFreePort();
                options.BindAddress = ["127.0.0.1"];
                var runtime = BackFillerRuntimeOptionsFactory.Create(options, BackFillerTestOptions.CreateValidNntpDb());
                runtime = runtime with
                {
                    Listener = runtime.Listener with
                    {
                        MaxActiveConnections = cap,
                        TlsHandshakeTimeout = handshakeTimeout ?? runtime.Listener.TlsHandshakeTimeout,
                    },
                };

                var clock = new ManualTimeProvider(DateTimeOffset.Parse("2026-01-01T00:00:00Z"));
                var logger = new CollectingLogger<CacheListenerService>();
                var authority = ArticleRetentionAuthorityTests.Create(TimeProvider.System, 1024 * 1024);
                var certificates = TestListenerCertificates.CreatePublishedProvider();
                var readiness = new AcmeCertificateReadiness();
                readiness.MarkReady();
                var service = new CacheListenerService(
                    runtime,
                    certificates,
                    authority,
                    readiness,
                    new BackFillerStartupJournal(),
                    logger,
                    clock);
                await service.StartAsync(CancellationToken.None);
                return new Context(service, authority, certificates, clock, logger, runtime.BindPortTls);
            }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                await Service.DisposeAsync();
                await Authority.DisposeAsync();
                await Certificates.DisposeAsync();
            }
        }
    }
}
