using System.Collections.Concurrent;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Listener
{
    /// <summary>
    /// Lifecycle and admission regressions for <see cref="StorageNntpListenerService"/>: ACME/certificate
    /// readiness gates, clean start/stop, bind failure cleanup, certificate lease across rotation, peer
    /// disconnect admission release, and drain of unexpected faulted connection tasks.
    /// </summary>
    public sealed class StorageNntpListenerServiceTests
    {
        /// <summary>Safety bound for polling active-connection transitions.</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(10);

        /// <summary>
        /// Asserts StartAsync fails closed when ACME readiness is unset, leaving the listener Stopped with no endpoints.
        /// </summary>
        [Fact]
        public async Task Listener_refuses_start_without_acme_readiness()
        {
            var runtime = CreateRuntime(StorageServerTestOptions.GetFreeTcpPort());
            var readiness = new AcmeCertificateReadiness();
            await using var service = new StorageNntpListenerService(
                runtime,
                TestListenerCertificates.CreatePublishedProvider(),
                readiness,
                NullLogger<StorageNntpListenerService>.Instance);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => service.StartAsync(CancellationToken.None));
            Assert.Contains("ACME certificate is not ready", ex.Message, StringComparison.Ordinal);
            Assert.Equal(StorageNntpListenerState.Stopped, service.State);
            Assert.Empty(service.LocalEndPoints);
        }

        /// <summary>
        /// Asserts StartAsync fails when ACME is ready but no TLS certificate is published.
        /// </summary>
        [Fact]
        public async Task Listener_refuses_start_without_certificate()
        {
            var runtime = CreateRuntime(StorageServerTestOptions.GetFreeTcpPort());
            var readiness = new AcmeCertificateReadiness();
            readiness.MarkReady();
            await using var service = new StorageNntpListenerService(
                runtime,
                TestListenerCertificates.CreateUnavailableProvider(),
                readiness,
                NullLogger<StorageNntpListenerService>.Instance);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => service.StartAsync(CancellationToken.None));
            Assert.Contains("no TLS certificate", ex.Message, StringComparison.Ordinal);
            Assert.Equal(StorageNntpListenerState.Stopped, service.State);
        }

        /// <summary>
        /// Asserts a ready listener binds the configured TLS port, reaches Running, and Stop/Dispose leave Stopped.
        /// </summary>
        [Fact]
        public async Task Listener_starts_when_ready_and_shuts_down_cleanly()
        {
            var port = StorageServerTestOptions.GetFreeTcpPort();
            var runtime = CreateRuntime(port);
            var readiness = new AcmeCertificateReadiness();
            readiness.MarkReady();
            await using var service = new StorageNntpListenerService(
                runtime,
                TestListenerCertificates.CreatePublishedProvider(),
                readiness,
                NullLogger<StorageNntpListenerService>.Instance);

            await service.StartAsync(CancellationToken.None);
            Assert.Equal(StorageNntpListenerState.Running, service.State);
            Assert.All(service.LocalEndPoints, endpoint =>
            {
                var ip = Assert.IsType<IPEndPoint>(endpoint);
                Assert.Equal(port, ip.Port);
            });

            await service.StopAsync(CancellationToken.None);
            Assert.Equal(StorageNntpListenerState.Stopped, service.State);
            await service.DisposeAsync();
            Assert.Equal(StorageNntpListenerState.Stopped, service.State);
        }

        /// <summary>
        /// Asserts a bind collision fails StartAsync, leaves State Stopped, and publishes no local endpoints
        /// (partial sockets are disposed rather than left listening).
        /// </summary>
        [Fact]
        public async Task Bind_failure_disposes_the_partial_socket_and_leaves_the_listener_stopped()
        {
            var port = StorageServerTestOptions.GetFreeTcpPort();
            using var blocker = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            blocker.ExclusiveAddressUse = true;
            blocker.Bind(new IPEndPoint(IPAddress.Loopback, port));
            blocker.Listen(1);

            var runtime = CreateRuntime(port);
            var readiness = new AcmeCertificateReadiness();
            readiness.MarkReady();
            await using var service = new StorageNntpListenerService(
                runtime,
                TestListenerCertificates.CreatePublishedProvider(),
                readiness,
                NullLogger<StorageNntpListenerService>.Instance);

            var ex = await Assert.ThrowsAnyAsync<Exception>(() => service.StartAsync(CancellationToken.None));
            Assert.True(
                ex is SocketException or InvalidOperationException,
                "Expected bind failure or no-endpoints failure, got " + ex.GetType().Name);
            Assert.Equal(StorageNntpListenerState.Stopped, service.State);
            Assert.Empty(service.LocalEndPoints);
        }

        /// <summary>
        /// Asserts an established TLS session keeps the original certificate subject after ACME rotation,
        /// while a new connection observes the renewed certificate.
        /// </summary>
        [Fact]
        public async Task Existing_connection_keeps_certificate_lease_after_rotation()
        {
            var port = StorageServerTestOptions.GetFreeTcpPort();
            var runtime = CreateRuntime(port);
            var certificates = TestListenerCertificates.CreatePublishedProvider("cache-original.test");
            var readiness = new AcmeCertificateReadiness();
            readiness.MarkReady();
            await using var service = new StorageNntpListenerService(
                runtime,
                certificates,
                readiness,
                NullLogger<StorageNntpListenerService>.Instance);

            await service.StartAsync(CancellationToken.None);

            using var tcp = new TcpClient();
            await tcp.ConnectAsync(IPAddress.Loopback, port);
            await using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false);
            await ssl.AuthenticateAsClientAsync(
                new SslClientAuthenticationOptions
                {
                    TargetHost = "localhost",
                    EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                    RemoteCertificateValidationCallback = static (_, _, _, _) => true,
                },
                CancellationToken.None);

            Assert.Contains("cache-original.test", ssl.RemoteCertificate!.Subject, StringComparison.OrdinalIgnoreCase);

            using var renewed = TestListenerCertificates.CreateSelfSigned("cache-renewed.test");
            certificates.PublishFromPfx(renewed.Export(X509ContentType.Pfx, "test"), "test");

            Assert.Contains("cache-original.test", ssl.RemoteCertificate.Subject, StringComparison.OrdinalIgnoreCase);

            using var second = new TcpClient();
            await second.ConnectAsync(IPAddress.Loopback, port);
            await using var ssl2 = new SslStream(second.GetStream(), leaveInnerStreamOpen: false);
            await ssl2.AuthenticateAsClientAsync(
                new SslClientAuthenticationOptions
                {
                    TargetHost = "localhost",
                    EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                    RemoteCertificateValidationCallback = static (_, _, _, _) => true,
                },
                CancellationToken.None);
            Assert.Contains("cache-renewed.test", ssl2.RemoteCertificate!.Subject, StringComparison.OrdinalIgnoreCase);

            await service.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts peer RST releases admission (ActiveConnections returns to zero), logs peer disconnect
        /// rather than connection failed, and the listener still accepts a subsequent TLS client.
        /// </summary>
        [Fact]
        public async Task Peer_disconnect_releases_admission_and_keeps_the_listener_accepting()
        {
            var port = StorageServerTestOptions.GetFreeTcpPort();
            var runtime = CreateRuntime(port);
            var readiness = new AcmeCertificateReadiness();
            readiness.MarkReady();
            var logger = new CapturingListenerLogger();
            await using var service = new StorageNntpListenerService(
                runtime,
                TestListenerCertificates.CreatePublishedProvider(),
                readiness,
                logger);

            await service.StartAsync(CancellationToken.None);

            using (var tcp = new TcpClient())
            {
                await tcp.ConnectAsync(IPAddress.Loopback, port);
                await using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false);
                await ssl.AuthenticateAsClientAsync(
                    new SslClientAuthenticationOptions
                    {
                        TargetHost = "localhost",
                        EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                        RemoteCertificateValidationCallback = static (_, _, _, _) => true,
                    },
                    CancellationToken.None);

                await WaitUntilAsync(() => service.ActiveConnections == 1);
                tcp.Client.LingerState = new LingerOption(true, 0);
                tcp.Client.Close();
            }

            await WaitUntilAsync(() => service.ActiveConnections == 0);
            Assert.Contains("connection peer disconnect", logger.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("connection failed", logger.Text, StringComparison.Ordinal);

            using var second = new TcpClient();
            await second.ConnectAsync(IPAddress.Loopback, port);
            await using var ssl2 = new SslStream(second.GetStream(), leaveInnerStreamOpen: false);
            await ssl2.AuthenticateAsClientAsync(
                new SslClientAuthenticationOptions
                {
                    TargetHost = "localhost",
                    EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                    RemoteCertificateValidationCallback = static (_, _, _, _) => true,
                },
                CancellationToken.None);
            await WaitUntilAsync(() => service.ActiveConnections == 1);

            await service.StopAsync(CancellationToken.None);
            Assert.Equal(StorageNntpListenerState.Stopped, service.State);
            Assert.Equal(0, service.ActiveConnections);
        }

        /// <summary>
        /// Asserts StopAsync drains injected completed and faulted connection tasks, logs the unexpected
        /// fault, and still reaches Stopped.
        /// </summary>
        [Fact]
        public async Task Drain_logs_unexpected_faulted_connection_tasks_and_still_completes()
        {
            var port = StorageServerTestOptions.GetFreeTcpPort();
            var runtime = CreateRuntime(port);
            var readiness = new AcmeCertificateReadiness();
            readiness.MarkReady();
            var logger = new CapturingListenerLogger();
            await using var service = new StorageNntpListenerService(
                runtime,
                TestListenerCertificates.CreatePublishedProvider(),
                readiness,
                logger);

            await service.StartAsync(CancellationToken.None);

            var connections = GetConnectionMap(service);
            var completed = Task.CompletedTask;
            var faulted = Task.FromException(new InvalidOperationException("injected-drain-fault"));
            Assert.True(connections.TryAdd(completed, 0));
            Assert.True(connections.TryAdd(faulted, 0));

            await service.StopAsync(CancellationToken.None);

            Assert.Equal(StorageNntpListenerState.Stopped, service.State);
            Assert.Contains("unexpected task failure", logger.Text, StringComparison.Ordinal);
            Assert.Contains("injected-drain-fault", logger.Text, StringComparison.Ordinal);
        }

        /// <summary>Reflects the private connection-task map used during drain.</summary>
        /// <param name="service">Listener under test.</param>
        /// <returns>Live <c>_connections</c> dictionary.</returns>
        private static ConcurrentDictionary<Task, byte> GetConnectionMap(StorageNntpListenerService service)
        {
            var field = typeof(StorageNntpListenerService).GetField(
                "_connections",
                BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(field);
            var map = field.GetValue(service) as ConcurrentDictionary<Task, byte>;
            Assert.NotNull(map);
            return map;
        }

        /// <summary>Polls <paramref name="condition"/> until true or <see cref="Safety"/> elapses.</summary>
        /// <param name="condition">Predicate observed on the listener.</param>
        /// <exception cref="TimeoutException">Condition never became true within the safety bound.</exception>
        private static async Task WaitUntilAsync(Func<bool> condition)
        {
            var deadline = DateTime.UtcNow + Safety;
            while (!condition())
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("condition was not met within the safety bound");
                }

                await Task.Delay(10);
            }
        }

        /// <summary>Builds loopback runtime options for a free TLS port.</summary>
        /// <param name="tlsPort">Port bound by the listener under test.</param>
        /// <returns>Canonical <see cref="StorageServerRuntimeOptions"/> snapshot.</returns>
        private static StorageServerRuntimeOptions CreateRuntime(int tlsPort)
        {
            var identity = StorageServerTestOptions.CreateValid();
            identity.BindAddress = ["127.0.0.1"];
            identity.BindPortTls = tlsPort;
            var acme = StorageServerTestOptions.CreateValidAcme(identity);
            acme.BindAddress = ["127.0.0.1"];
            acme.BindPortTls = tlsPort;
            return StorageServerRuntimeOptionsFactory.Create(identity, acme);
        }

        /// <summary>Logger that captures formatted lines (and exceptions) for admission/drain assertions.</summary>
        private sealed class CapturingListenerLogger : ILogger<StorageNntpListenerService>
        {
            /// <summary>Thread-safe buffer of formatted log lines.</summary>
            private readonly List<string> _messages = [];

            /// <summary>Joined captured log text separated by newlines.</summary>
            public string Text
            {
                get
                {
                    lock (_messages)
                    {
                        return string.Join('\n', _messages);
                    }
                }
            }

            /// <inheritdoc />
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            /// <inheritdoc />
            public bool IsEnabled(LogLevel logLevel) => true;

            /// <summary>Appends the formatted message and optional exception text under the lock.</summary>
            /// <typeparam name="TState">Logger state type.</typeparam>
            /// <param name="logLevel">Severity (ignored; all levels are captured).</param>
            /// <param name="eventId">Event id (ignored for capture).</param>
            /// <param name="state">Formatter state.</param>
            /// <param name="exception">Optional exception appended after the message.</param>
            /// <param name="formatter">Message formatter.</param>
            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                lock (_messages)
                {
                    var line = formatter(state, exception);
                    if (exception is not null)
                    {
                        line = line + " " + exception;
                    }

                    _messages.Add(line);
                }
            }
        }
    }
}
