using System.Globalization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using Serilog.Formatting;
using Serilog.Formatting.Display;
using Serilog.Formatting.Json;
using VectorNNTPD.BackFillerService.Acme;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Hosting;
using VectorNNTPD.BackFillerService.Logging;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Hosting
{
    /// <summary>
    /// Regresses BF-SEC-04 on the BackFiller paths: a malformed <c>ConnectionStrings:NntpDB</c> fails startup with
    /// <see cref="NntpDbConfigurationException.MalformedMessage"/> and the supplied content never reaches formatted
    /// console, file, syslog, or JSON output, including the fatal host-failure log.
    /// </summary>
    public sealed class NntpDbConnectionStringSecretLeakTests
    {
        /// <summary>The finding's shape: the password delimiter turns its tail into an unknown key that MySqlConnector echoes.</summary>
        private const string MalformedWithPasswordFragment =
            "Server=127.0.0.1;Database=nntp;User ID=nntparticles;Password=ab;cd=ef";

        /// <summary>Distinctive variant whose echoed key is unambiguous in any output.</summary>
        private const string MalformedWithDistinctiveFragment =
            "Server=127.0.0.1;Database=nntp;User ID=nntparticles;Password=pw;Q7SECRETKEY=ef";

        /// <summary>Upper bound on the failing host start.</summary>
        private static readonly TimeSpan StartTimeout = TimeSpan.FromSeconds(30);

        /// <summary>Malformed strings and the fragment MySqlConnector would echo.</summary>
        /// <returns>Connection string and fragment.</returns>
        public static TheoryData<string, string> MalformedStrings() => new()
        {
            { MalformedWithPasswordFragment, "'cd'" },
            { MalformedWithDistinctiveFragment, "q7secretkey" },
            { "Server=127.0.0.1;Database=nntp;User ID=nntparticles;Password=pw;Port=Q7SECRETPORT", "Q7SECRETPORT" },
        };

        /// <summary>
        /// The runtime-options projection throws the sanitized configuration failure instead of the raw parser exception.
        /// </summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Echoed fragment.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public void Runtime_options_factory_throws_fixed_message(string connectionString, string fragment)
        {
            var ex = Assert.Throws<NntpDbConfigurationException>(() => BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                new NntpDbOptions { ConnectionString = connectionString }));

            Assert.Equal(NntpDbConfigurationException.MalformedMessage, ex.Message);
            Assert.IsType<ArgumentException>(ex.InnerException);
            Assert.Equal(typeof(ArgumentException).FullName, ex.ParserExceptionType);
            AssertNoLeak(ex.ToString(), fragment, connectionString);
        }

        /// <summary>A valid string projects the same server and database as before.</summary>
        [Fact]
        public void Runtime_options_factory_valid_string_is_unchanged()
        {
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());

            Assert.Equal("127.0.0.1", runtime.NntpDb.Server);
            Assert.Equal("nntp", runtime.NntpDb.Database);
        }

        /// <summary>
        /// The process boundary's fatal log, rendered with both production text templates and the JSON formatter,
        /// contains the fixed diagnostic and parser type and no fragment, for the exception and its usual carriers.
        /// The exit code stays <see cref="BackFillerProcessBoundary.FailureExitCode"/>.
        /// </summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Echoed fragment.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public void Fatal_host_failure_log_renders_no_fragment(string connectionString, string fragment)
        {
            var failure = Assert.Throws<NntpDbConfigurationException>(() => NntpDbConnectionString.Parse(connectionString));
            Exception[] escaped =
            [
                failure,
                new InvalidOperationException("Host start failed.", failure),
                new AggregateException(failure),
            ];

            foreach (var exception in escaped)
            {
                var output = new RenderingSink();
                using (var logger = output.CreateLogger())
                {
                    var code = BackFillerProcessBoundary.ObserveHostFailure(
                        exception,
                        failed => logger.Fatal(failed, "{Application} host terminated unexpectedly", "VectorNNTPD.BackFillerService"));
                    Assert.Equal(BackFillerProcessBoundary.FailureExitCode, code);
                }

                var rendered = output.ToString();
                Assert.Contains(NntpDbConfigurationException.MalformedMessage, rendered, StringComparison.Ordinal);
                Assert.Contains("System.ArgumentException", rendered, StringComparison.Ordinal);
                AssertNoLeak(rendered, fragment, connectionString);
            }
        }

        /// <summary>
        /// A real BackFiller composition with a malformed string fails closed (as in <c>Program</c>, build and start are
        /// both inside the failure boundary) without opening MySQL. Every log event written during the failure, and the
        /// fatal host-failure log of the escaped exception, contain the fixed diagnostic and no fragment.
        /// </summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Echoed fragment.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public async Task Host_start_fails_closed_without_rendering_fragment(string connectionString, string fragment)
        {
            var output = new RenderingSink();
            var logDirectory = Directory.CreateTempSubdirectory("bf-sec-04-logs-");
            try
            {
                using var serilog = output.CreateLogger();

                var escaped = await Assert.ThrowsAnyAsync<Exception>(async () =>
                {
                    using var host = BuildHost(connectionString, serilog, logDirectory.FullName);
                    await host.StartAsync(TestContext.Current.CancellationToken)
                        .WaitAsync(StartTimeout, TestContext.Current.CancellationToken);
                });
                Assert.IsNotType<OperationCanceledException>(escaped);
                Assert.IsNotType<TimeoutException>(escaped);

                var code = BackFillerProcessBoundary.ObserveHostFailure(
                    escaped,
                    failed => serilog.Fatal(failed, "{Application} host terminated unexpectedly", "VectorNNTPD.BackFillerService"));

                Assert.Equal(BackFillerProcessBoundary.FailureExitCode, code);
                AssertNoLeak(escaped.Message, fragment, connectionString);
                AssertNoLeak(escaped.ToString(), fragment, connectionString);
                AssertNoLeak(escaped.GetBaseException().ToString(), fragment, connectionString);
                var rendered = output.ToString();
                Assert.Contains(NntpDbConfigurationException.MalformedMessage, rendered, StringComparison.Ordinal);
                AssertNoLeak(rendered, fragment, connectionString);
            }
            finally
            {
                logDirectory.Delete(recursive: true);
            }
        }

        /// <summary>
        /// Builds the production BackFiller composition with fakes for network dependencies and all logging routed to
        /// <paramref name="serilog"/>.
        /// </summary>
        /// <param name="connectionString">NntpDB connection string under test.</param>
        /// <param name="serilog">Logger that renders every event.</param>
        /// <param name="logDirectory">Temporary file log directory.</param>
        /// <returns>Built host; caller disposes.</returns>
        private static IHost BuildHost(string connectionString, Serilog.ILogger serilog, string logDirectory)
        {
            var builder = Host.CreateApplicationBuilder([]);
            var pairs = BackFillerTestOptions.CreateValidConfigurationPairs();
            pairs["BackFiller:BindAddress:0"] = "127.0.0.1";
            pairs["BackFiller:Logging:File:LogDir"] = logDirectory;
            pairs["ConnectionStrings:NntpDB"] = connectionString;
            builder.Configuration.AddInMemoryCollection(pairs);
            builder.Logging.ClearProviders();
            builder.Logging.AddSerilog(serilog, dispose: false);
            builder.Services.AddSingleton<ILocalIpAddressAssignee>(new FakeLocalIpAddressAssignee(assignAll: true));
            builder.Services.AddSingleton<VectorNNTPD.Common.Cloudflare.ICloudflareDnsReconciler>(new NoOpCloudflareDnsReconciler());
            builder.Services.AddSingleton<IPhysicalMemoryProvider>(new FakePhysicalMemoryProvider(64L * 1024 * 1024 * 1024));
            builder.Services.AddSingleton<IRabbitMqConnectionFactory>(new FakeBackFillerRabbitMqConnectionFactory());
            builder.Services.AddSingleton<VectorNNTPD.BackFillerService.Accounts.IProviderAccountSource>(new FakeProviderAccountSource());
            builder.AddBackFillerHosting();
            SuccessfulNntpDbConnectionFactory.Replace(builder.Services);
            ProviderConfigurationRefreshTestRegistration.UseCompositeRefreshSource(builder.Services);
            for (var i = 0; i < builder.Services.Count; i++)
            {
                if (builder.Services[i].ServiceType == typeof(IApplicationService)
                    && builder.Services[i].ImplementationType == typeof(AcmeCertificateApplicationService))
                {
                    builder.Services[i] = ServiceDescriptor.Singleton<IApplicationService, ImmediateAcmeReadyApplicationService>();
                }
            }

            return builder.Build();
        }

        /// <summary>Asserts that <paramref name="text"/> contains neither the echoed fragment nor any password material.</summary>
        /// <param name="text">Rendered text.</param>
        /// <param name="fragment">Echoed fragment.</param>
        /// <param name="connectionString">Supplied connection string.</param>
        private static void AssertNoLeak(string text, string fragment, string connectionString)
        {
            Assert.DoesNotContain(fragment, text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain(connectionString, text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("Password=", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("Q7SECRET", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("not supported", text, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>
        /// Renders each event with both production BackFiller text templates (the console, rolling file, and syslog
        /// layouts) and the production JSON formatter, including the exception.
        /// </summary>
        private sealed class RenderingSink : ILogEventSink
        {
            /// <summary>Formatters matching every production sink layout.</summary>
            private readonly ITextFormatter[] _formatters =
            [
                new MessageTemplateTextFormatter(BackFillerFileLogging.OutputTemplate(false), CultureInfo.InvariantCulture),
                new MessageTemplateTextFormatter(BackFillerFileLogging.OutputTemplate(true), CultureInfo.InvariantCulture),
                new JsonFormatter(renderMessage: true),
            ];

            /// <summary>Accumulated output.</summary>
            private readonly StringWriter _output = new(CultureInfo.InvariantCulture);

            /// <summary>Lock for concurrent host logging.</summary>
            private readonly Lock _gate = new();

            /// <summary>Creates a Verbose logger that writes only to this sink.</summary>
            /// <returns>Logger; caller disposes.</returns>
            public Logger CreateLogger() =>
                new LoggerConfiguration().MinimumLevel.Verbose().WriteTo.Sink(this).CreateLogger();

            /// <inheritdoc />
            public void Emit(LogEvent logEvent)
            {
                lock (_gate)
                {
                    foreach (var formatter in _formatters)
                    {
                        formatter.Format(logEvent, _output);
                    }
                }
            }

            /// <inheritdoc />
            public override string ToString()
            {
                lock (_gate)
                {
                    return _output.ToString();
                }
            }
        }
    }
}
