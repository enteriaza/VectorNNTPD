using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Networking;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Hosting;
using VectorNNTPD.StorageService.Tests.Fixtures;

namespace VectorNNTPD.StorageService.Tests.Hosting
{
    /// <summary>Storage process-exit behavior for supervised-service termination and operator stop.</summary>
    [Collection(SerilogCollection.Name)]
    public sealed class StorageUnexpectedTerminationExitCodeTests : IDisposable
    {
        /// <summary>
        /// Upper bound for RunHostAsync wait in these process-boundary tests.
        /// </summary>
        private static readonly TimeSpan RunTimeout = TimeSpan.FromSeconds(30);
        /// <summary>
        /// Captures Serilog events emitted through the process-wide logger during the test.
        /// </summary>
        private readonly CollectingSink _sink = new();
        /// <summary>
        /// Previous process-wide Serilog logger restored in Dispose.
        /// </summary>
        private readonly Serilog.ILogger _previousLogger;

        /// <summary>
        /// Installs a collecting Serilog logger for the duration of the test class instance.
        /// </summary>
        public StorageUnexpectedTerminationExitCodeTests()
        {
            _previousLogger = Log.Logger;
            Log.Logger = new LoggerConfiguration().MinimumLevel.Verbose().WriteTo.Sink(_sink).CreateLogger();
        }

        /// <summary>
        /// Restores the previous Serilog logger and disposes the test logger.
        /// </summary>
        public void Dispose()
        {
            var testLogger = Log.Logger;
            Log.Logger = _previousLogger;
            (testLogger as IDisposable)?.Dispose();
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        /// <summary>
        /// An application-service fault stops the host and returns FailureExitCode regardless of the legacy stop option.
        /// </summary>
        /// <param name="legacyStopOption">Value for StopHostOnUnexpectedServiceTermination.</param>
        public async Task Service_fault_always_stops_host_and_returns_failure_exit_code(bool legacyStopOption)
        {
            var fault = new InvalidOperationException("listener faulted");
            var service = new ScriptedService("listener");
            using var host = BuildHost([service], out var lifecycle, legacyStopOption);
            var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
            lifetime.ApplicationStarted.Register(() => service.Fault(fault));

            var exitCode = await StorageServerProcessBoundary.RunHostAsync(host).WaitAsync(RunTimeout);

            Assert.Equal(StorageServerProcessBoundary.FailureExitCode, exitCode);
            Assert.Equal(1, service.StopCalls);
            var termination = await lifecycle.UnexpectedTermination;
            Assert.Equal("listener", termination.ServiceName);
            Assert.Same(fault, termination.Exception);
            var fatal = Assert.Single(_sink.Events, static e => e.Level == LogEventLevel.Fatal);
            Assert.Equal("\"listener\"", fatal.Properties["ServiceName"].ToString());
            Assert.Same(fault, fatal.Exception);
            Assert.DoesNotContain(
                _sink.Events,
                static e => e.MessageTemplate.Text.Contains("stopped cleanly", StringComparison.Ordinal));
        }

        [Fact]
        /// <summary>
        /// Operator StopApplication returns exit code 0 and logs a clean stop without Fatal.
        /// </summary>
        public async Task Operator_stop_returns_zero_and_logs_clean_stop()
        {
            var service = new ScriptedService("listener");
            using var host = BuildHost([service], out var lifecycle);
            var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
            lifetime.ApplicationStarted.Register(lifetime.StopApplication);

            var exitCode = await StorageServerProcessBoundary.RunHostAsync(host).WaitAsync(RunTimeout);

            Assert.Equal(0, exitCode);
            Assert.Equal(1, service.StopCalls);
            Assert.False(lifecycle.UnexpectedTermination.IsCompleted);
            Assert.DoesNotContain(_sink.Events, static e => e.Level == LogEventLevel.Fatal);
            Assert.Single(
                _sink.Events,
                static e => e.MessageTemplate.Text.Contains("stopped cleanly", StringComparison.Ordinal));
        }

        [Theory]
        [InlineData(0)]
        [InlineData(StorageServerProcessBoundary.FailureExitCode)]
        /// <summary>
        /// FinishAsync preserves the chosen exit code when logger shutdown fails.
        /// </summary>
        /// <param name="chosenExitCode">Exit code supplied to FinishAsync.</param>
        public async Task Logger_shutdown_failure_preserves_exit_code(int chosenExitCode)
        {
            var result = await StorageServerProcessBoundary.FinishAsync(
                chosenExitCode,
                static () => Task.FromException(new IOException("flush failed")));

            Assert.Equal(chosenExitCode, result);
        }

        /// <summary>
        /// Builds a minimal Storage hosted-service host around scripted application services.
        /// </summary>
        /// <param name="services">Application services under the manager.</param>
        /// <param name="lifecycle">Receives the constructed ApplicationLifecycle.</param>
        /// <param name="legacyStopOption">StopHostOnUnexpectedServiceTermination value.</param>
        /// <returns>Built host.</returns>
        private static IHost BuildHost(
            IReadOnlyList<IApplicationService> services,
            out ApplicationLifecycle lifecycle,
            bool legacyStopOption = true)
        {
            var options = StorageServerTestOptions.CreateValid();
            options.StopHostOnUnexpectedServiceTermination = legacyStopOption;
            var manager = new ApplicationServiceManager(
                services,
                options,
                NullLogger<ApplicationServiceManager>.Instance);
            lifecycle = new ApplicationLifecycle(
                manager,
                options,
                NullLogger<ApplicationLifecycle>.Instance);

            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            builder.Services.AddSingleton(Options.Create(options));
            builder.Services.AddSingleton(Options.Create(StorageServerTestOptions.CreateValidAcme(options)));
            builder.Services.AddSingleton(manager);
            builder.Services.AddSingleton(lifecycle);
            builder.Services.AddSingleton<StorageServerHostShutdown>();
            builder.Services.AddSingleton<IBindAddressResolver, EmptyBindAddressResolver>();
            builder.Services.Configure<HostOptions>(
                static host => host.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.StopHost);
            builder.Services.AddSingleton<IHostedService, StorageServerHostedService>();
            return builder.Build();
        }

        /// <summary>
        /// Application service whose Execution can be faulted on demand for exit-code tests.
        /// </summary>
        /// <param name="name">Service name reported in termination diagnostics.</param>
        private sealed class ScriptedService(string name) : IApplicationService
        {
            /// <summary>Completion source backing <see cref="Execution"/>.</summary>
            private readonly TaskCompletionSource _execution =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            /// <summary>Number of StopAsync invocations.</summary>
            private int _stopCalls;

            /// <inheritdoc />
            public string Name { get; } = name;

            /// <inheritdoc />
            public Task? Execution => _execution.Task;

            /// <summary>Observed StopAsync call count.</summary>
            public int StopCalls => Volatile.Read(ref _stopCalls);

            /// <summary>Faults Execution with the supplied exception.</summary>
            /// <param name="exception">Exception observed as unexpected termination.</param>
            public void Fault(Exception exception) => _execution.TrySetException(exception);

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            /// <inheritdoc />
            public Task StopAsync(CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref _stopCalls);
                return Task.CompletedTask;
            }
        }

        /// <summary>
        /// Bind-address resolver that returns an empty resolved set for host construction.
        /// </summary>
        private sealed class EmptyBindAddressResolver : IBindAddressResolver
        {
            /// <inheritdoc />
            public ResolvedBindAddresses Resolve(
                VectorNNTPD.Common.Configuration.AcmeCloudflareOptions options) =>
                new([]);
        }

        /// <summary>
        /// Thread-safe in-memory Serilog sink local to these exit-code tests.
        /// </summary>
        private sealed class CollectingSink : ILogEventSink
        {
            /// <summary>Queued log events guarded by a lock.</summary>
            private readonly List<LogEvent> _events = [];

            /// <summary>Snapshot of queued events.</summary>
            public IReadOnlyList<LogEvent> Events
            {
                get
                {
                    lock (_events)
                    {
                        return [.. _events];
                    }
                }
            }

            /// <inheritdoc />
            public void Emit(LogEvent logEvent)
            {
                lock (_events)
                {
                    _events.Add(logEvent);
                }
            }
        }
    }
}
