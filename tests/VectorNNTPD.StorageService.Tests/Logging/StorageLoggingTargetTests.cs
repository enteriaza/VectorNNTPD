using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Serilog;
using Serilog.Events;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Logging;
using VectorNNTPD.StorageService.Tests.Fixtures;

namespace VectorNNTPD.StorageService.Tests.Logging
{
    /// <summary>Optional Storage log targets (syslog / RabbitMQ enablement) against the shared host engine.</summary>
    [Collection(SerilogCollection.Name)]
    public sealed class StorageLoggingTargetTests
    {
        [Fact]
        /// <summary>
        /// Default HostLoggingOptions enable the file sink only (syslog/RabbitMQ off).
        /// </summary>
        public void DefaultBoundOptions_EnableFileOnly()
        {
            var logging = new HostLoggingOptions();
            Assert.Equal(HostLoggingOptions.DefaultLogLevel, logging.LogLevel);
            Assert.Equal(HostLoggingOptions.DefaultLogRetentionDays, logging.LogRetentionDays);
            Assert.False(logging.Json);
            Assert.True(logging.File.Enabled);
            Assert.Equal(HostFileLoggingTargetOptions.DefaultLogDir, logging.File.LogDir);
            Assert.False(logging.Syslog.Enabled);
            Assert.False(logging.RabbitMq.Enabled);
        }

        [Theory]
        [InlineData("Udp")]
        [InlineData("Tcp")]
        /// <summary>
        /// Enabled syslog target delivers a marker to a loopback UDP or TCP listener.
        /// </summary>
        /// <param name="protocol">Syslog transport protocol (<c>Udp</c> or <c>Tcp</c>).</param>
        public async Task SyslogTarget_SendsToLoopback(string protocol)
        {
            var logDir = NewLogDir();
            using var listener = protocol.Equals("Udp", StringComparison.OrdinalIgnoreCase)
                ? (IDisposable)new UdpClient(new IPEndPoint(IPAddress.Loopback, 0))
                : new TcpListener(IPAddress.Loopback, 0);
            int port;
            Task<string> receive;
            if (listener is UdpClient udp)
            {
                port = ((IPEndPoint)udp.Client.LocalEndPoint!).Port;
                receive = Task.Run(async () =>
                {
                    var result = await udp.ReceiveAsync();
                    return Encoding.UTF8.GetString(result.Buffer);
                });
            }
            else
            {
                var tcp = (TcpListener)listener;
                tcp.Start();
                port = ((IPEndPoint)tcp.LocalEndpoint).Port;
                receive = Task.Run(async () =>
                {
                    using var client = await tcp.AcceptTcpClientAsync();
                    using var stream = client.GetStream();
                    var buffer = new byte[4096];
                    var read = await stream.ReadAsync(buffer);
                    // TCP syslog may use octet-counting framing; assert a non-empty frame like BackFiller.
                    return read > 0 ? "tcp-frame-received" : string.Empty;
                });
            }

            try
            {
                var configuration = Configuration(logDir);
                configuration[$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:Syslog:Enabled"] = "true";
                configuration[$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:Syslog:Host"] = "127.0.0.1";
                configuration[$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:Syslog:Port"] =
                    port.ToString(System.Globalization.CultureInfo.InvariantCulture);
                configuration[$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:Syslog:Protocol"] = protocol;
                using var logger = Build(configuration);
                logger.Information("storage-syslog-marker");
                using var safety = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                var payload = await receive.WaitAsync(safety.Token);
                if (protocol.Equals("Udp", StringComparison.OrdinalIgnoreCase))
                {
                    Assert.Contains("storage-syslog-marker", payload, StringComparison.Ordinal);
                }
                else
                {
                    Assert.Equal("tcp-frame-received", payload);
                }
            }
            finally
            {
                Log.CloseAndFlush();
                TryDelete(logDir);
                if (listener is TcpListener tcpListener)
                {
                    tcpListener.Stop();
                }
            }
        }

        [Fact]
        /// <summary>
        /// Enabling the RabbitMQ log target without IRabbitMqService fails closed at configure time.
        /// </summary>
        public void RabbitMqTarget_RequiresRegisteredService()
        {
            var logDir = NewLogDir();
            try
            {
                var configuration = Configuration(logDir);
                configuration[$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:RabbitMQ:Enabled"] = "true";
                configuration[$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:RabbitMQ:Exchange"] = "logs";
                configuration[$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:RabbitMQ:RoutingKey"] = "storage";
                var ex = Assert.Throws<InvalidOperationException>(() =>
                {
                    using var logger = Build(configuration);
                });
                Assert.Contains("IRabbitMqService", ex.Message, StringComparison.Ordinal);
            }
            finally
            {
                TryDelete(logDir);
            }
        }

        [Fact]
        /// <summary>
        /// Output templates omit SourceContext unless the log-context switch includes it.
        /// </summary>
        public void OutputTemplate_OmitsSourceContext_UnlessLogContextSwitch()
        {
            Assert.DoesNotContain("SourceContext", HostFileLogging.OutputTemplate(includeSourceContext: false), StringComparison.Ordinal);
            Assert.Contains("SourceContext", HostFileLogging.OutputTemplate(includeSourceContext: true), StringComparison.Ordinal);
        }

        /// <summary>
        /// Builds a Storage-registered Serilog logger from configuration.
        /// </summary>
        /// <param name="configuration">Logging configuration root.</param>
        /// <param name="services">Optional service provider for RabbitMQ sink resolution.</param>
        /// <returns>Created Serilog logger (caller disposes).</returns>
        private static Serilog.Core.Logger Build(IConfiguration configuration, IServiceProvider? services = null)
        {
            var loggerConfiguration = new LoggerConfiguration();
            HostFileLogging.ConfigureLogger(
                loggerConfiguration,
                configuration,
                StorageServerLoggingExtensions.Registration,
                services: services);
            return loggerConfiguration.CreateLogger();
        }

        /// <summary>
        /// Creates an in-memory configuration with file logging pointed at <paramref name="logDir"/>.
        /// </summary>
        /// <param name="logDir">Directory for the file sink.</param>
        /// <returns>Mutable configuration manager.</returns>
        private static ConfigurationManager Configuration(string logDir)
        {
            var configuration = new ConfigurationManager();
            configuration.AddInMemoryCollection(
                new Dictionary<string, string?>
                {
                    [$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:File:Enabled"] = "true",
                    [$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:File:LogDir"] = logDir,
                    [$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:LogRetentionDays"] = "14",
                });
            return configuration;
        }

        /// <summary>
        /// Creates a unique temporary log directory.
        /// </summary>
        /// <returns>Absolute path of the new directory.</returns>
        private static string NewLogDir()
        {
            var path = Path.Join(Path.GetTempPath(), "vectornntpd-storage-log-target-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        /// <summary>
        /// Best-effort recursive delete of a temporary log directory.
        /// </summary>
        /// <param name="path">Directory to delete.</param>
        private static void TryDelete(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (IOException)
            {
                // Best-effort I/O cleanup; the failure does not change the outcome.
            }
        }
    }
}
