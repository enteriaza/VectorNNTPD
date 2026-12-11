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
        private static readonly TimeSpan RunTimeout = TimeSpan.FromSeconds(30);
        private readonly CollectingSink _sink = new();
        private readonly Serilog.ILogger _previousLogger;

        public StorageUnexpectedTerminationExitCodeTests()
        {
            _previousLogger = Log.Logger;
            Log.Logger = new LoggerConfiguration().MinimumLevel.Verbose().WriteTo.Sink(_sink).CreateLogger();
        }

        public void Dispose()
        {
            var testLogger = Log.Logger;
            Log.Logger = _previousLogger;
            (testLogger as IDisposable)?.Dispose();
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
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
        public async Task Logger_shutdown_failure_preserves_exit_code(int chosenExitCode)
        {
            var result = await StorageServerProcessBoundary.FinishAsync(
                chosenExitCode,
                static () => Task.FromException(new IOException("flush failed")));

            Assert.Equal(chosenExitCode, result);
        }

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

        private sealed class ScriptedService(string name) : IApplicationService
        {
            private readonly TaskCompletionSource _execution =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            private int _stopCalls;

            public string Name { get; } = name;

            public Task? Execution => _execution.Task;

            public int StopCalls => Volatile.Read(ref _stopCalls);

            public void Fault(Exception exception) => _execution.TrySetException(exception);

            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            public Task StopAsync(CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref _stopCalls);
                return Task.CompletedTask;
            }
        }

        private sealed class EmptyBindAddressResolver : IBindAddressResolver
        {
            public ResolvedBindAddresses Resolve(
                VectorNNTPD.Common.Configuration.AcmeCloudflareOptions options) =>
                new([]);
        }

        private sealed class CollectingSink : ILogEventSink
        {
            private readonly List<LogEvent> _events = [];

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
