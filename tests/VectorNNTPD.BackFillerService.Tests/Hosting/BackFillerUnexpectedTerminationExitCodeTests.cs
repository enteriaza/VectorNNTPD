using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Hosting;
using VectorNNTPD.BackFillerService.Hosting.Systemd;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.Common.Core;
using BackFillerApplicationServiceManager = VectorNNTPD.BackFillerService.Core.ApplicationServiceManager;
using UnexpectedServiceTerminationEventArgs = VectorNNTPD.BackFillerService.Core.UnexpectedServiceTerminationEventArgs;

namespace VectorNNTPD.BackFillerService.Tests.Hosting
{
    /// <summary>
    /// Process exit code and final log of <see cref="BackFillerProcessBoundary.RunHostAsync"/> over a real Generic Host
    /// running the production <see cref="BackFillerApplicationServiceManager"/>, <see cref="BackFillerApplicationHostedService"/>,
    /// and <see cref="BackFillerApplicationHealth"/>.
    /// </summary>
    /// <remarks>Swaps the static Serilog logger, so the class runs in <see cref="SerilogCollection"/>.</remarks>
    [Collection(SerilogCollection.Name)]
    public sealed class BackFillerUnexpectedTerminationExitCodeTests : IDisposable
    {
        /// <summary>Upper bound on one host run, so a regression fails instead of hanging the suite.</summary>
        private static readonly TimeSpan RunTimeout = TimeSpan.FromSeconds(30);

        /// <summary>Events written through the static Serilog logger during the test.</summary>
        private readonly CollectingSink _sink = new();

        /// <summary>Static logger replaced for the test and restored by <see cref="Dispose"/>.</summary>
        private readonly Serilog.ILogger _previousLogger;

        /// <summary>Routes the static Serilog logger to <see cref="_sink"/>.</summary>
        public BackFillerUnexpectedTerminationExitCodeTests()
        {
            _previousLogger = Log.Logger;
            Log.Logger = new LoggerConfiguration().MinimumLevel.Verbose().WriteTo.Sink(_sink).CreateLogger();
        }

        /// <summary>Restores the static Serilog logger.</summary>
        public void Dispose()
        {
            var testLogger = Log.Logger;
            Log.Logger = _previousLogger;
            (testLogger as IDisposable)?.Dispose();
        }

        /// <summary>
        /// A service that starts and then faults stops the host, and the run returns the failure exit code with a Fatal
        /// log that names the service and carries the fault. Nothing is logged as a clean stop.
        /// </summary>
        [Fact]
        public async Task Service_fault_after_start_returns_the_failure_exit_code()
        {
            var fault = new InvalidOperationException("listener accept loop faulted");
            var service = new ScriptedService("listener");
            using var host = BuildHost([service], out var health);
            var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
            lifetime.ApplicationStarted.Register(() => service.Fault(fault));

            var exitCode = await BackFillerProcessBoundary.RunHostAsync(host).WaitAsync(RunTimeout);

            Assert.Equal(BackFillerProcessBoundary.FailureExitCode, exitCode);
            Assert.Equal(1, service.StopCalls);
            var termination = Assert.IsType<UnexpectedServiceTerminationEventArgs>(health.UnexpectedTermination);
            Assert.Equal("listener", termination.ServiceName);
            Assert.Same(fault, termination.Exception);

            var fatal = Assert.Single(_sink.Events, static e => e.Level == LogEventLevel.Fatal);
            Assert.Contains("unexpected termination", fatal.MessageTemplate.Text, StringComparison.Ordinal);
            Assert.Equal("\"listener\"", fatal.Properties["ServiceName"].ToString());
            Assert.Same(fault, fatal.Exception);
            Assert.DoesNotContain(_sink.Events, static e => e.MessageTemplate.Text.Contains("stopped cleanly", StringComparison.Ordinal));
        }

        /// <summary>
        /// An execution that completes without faulting is still unexpected: the exit code is the failure code and the
        /// Fatal log has no exception.
        /// </summary>
        [Fact]
        public async Task Service_execution_completing_after_start_returns_the_failure_exit_code()
        {
            var service = new ScriptedService("acme");
            using var host = BuildHost([service], out var health);
            var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
            lifetime.ApplicationStarted.Register(service.Complete);

            var exitCode = await BackFillerProcessBoundary.RunHostAsync(host).WaitAsync(RunTimeout);

            Assert.Equal(BackFillerProcessBoundary.FailureExitCode, exitCode);
            Assert.Equal("acme", health.UnexpectedTermination?.ServiceName);
            var fatal = Assert.Single(_sink.Events, static e => e.Level == LogEventLevel.Fatal);
            Assert.Null(fatal.Exception);
            Assert.DoesNotContain(_sink.Events, static e => e.MessageTemplate.Text.Contains("stopped cleanly", StringComparison.Ordinal));
        }

        /// <summary>
        /// An operator stop (<see cref="IHostApplicationLifetime.StopApplication"/>, which is what SIGTERM and
        /// <c>systemctl stop</c> reach) stops every service, records no termination, returns zero, and logs a clean stop.
        /// </summary>
        [Fact]
        public async Task Operator_stop_returns_zero_and_logs_a_clean_stop()
        {
            var first = new ScriptedService("acme");
            var second = new ScriptedService("listener");
            using var host = BuildHost([first, second], out var health);
            var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
            lifetime.ApplicationStarted.Register(lifetime.StopApplication);

            var exitCode = await BackFillerProcessBoundary.RunHostAsync(host).WaitAsync(RunTimeout);

            Assert.Equal(0, exitCode);
            Assert.Equal(1, first.StopCalls);
            Assert.Equal(1, second.StopCalls);
            Assert.Null(health.UnexpectedTermination);
            Assert.DoesNotContain(_sink.Events, static e => e.Level == LogEventLevel.Fatal);
            var clean = Assert.Single(_sink.Events, static e => e.MessageTemplate.Text.Contains("stopped cleanly", StringComparison.Ordinal));
            Assert.Equal(LogEventLevel.Information, clean.Level);
        }

        /// <summary>
        /// Executions that end during an operator stop are cancelled watches, not unexpected terminations: the run still
        /// returns zero.
        /// </summary>
        [Fact]
        public async Task Executions_ending_during_operator_stop_return_zero()
        {
            var service = new ScriptedService("consumers") { CompleteExecutionOnStop = true };
            using var host = BuildHost([service], out var health);
            var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
            lifetime.ApplicationStarted.Register(lifetime.StopApplication);

            var exitCode = await BackFillerProcessBoundary.RunHostAsync(host).WaitAsync(RunTimeout);

            Assert.Equal(0, exitCode);
            Assert.True(service.ExecutionCompleted);
            Assert.Null(health.UnexpectedTermination);
            Assert.DoesNotContain(_sink.Events, static e => e.Level == LogEventLevel.Fatal);
        }

        /// <summary>
        /// When two services both report unexpected termination, the first report stays recorded, the second does not
        /// replace it, and the exit code is the failure code with exactly one Fatal termination log.
        /// </summary>
        [Fact]
        public async Task Multiple_unexpected_terminations_keep_the_first_and_return_the_failure_exit_code()
        {
            var first = new ScriptedService("acme");
            var second = new ScriptedService("listener");
            first.Fault(new InvalidOperationException("acme faulted"));
            second.Fault(new InvalidOperationException("listener faulted"));
            using var host = BuildHost([first, second], out var health);
            var manager = host.Services.GetRequiredService<BackFillerApplicationServiceManager>();
            var raised = new List<UnexpectedServiceTerminationEventArgs>();
            manager.UnexpectedServiceTermination += (_, args) =>
            {
                lock (raised)
                {
                    raised.Add(args);
                }
            };

            var exitCode = await BackFillerProcessBoundary.RunHostAsync(host).WaitAsync(RunTimeout);

            Assert.Equal(BackFillerProcessBoundary.FailureExitCode, exitCode);
            Assert.Equal(2, raised.Count);
            Assert.Same(raised[0], health.UnexpectedTermination);
            var fatal = Assert.Single(_sink.Events, static e => e.Level == LogEventLevel.Fatal);
            Assert.Same(raised[0].Exception, fatal.Exception);
            Assert.DoesNotContain(_sink.Events, static e => e.MessageTemplate.Text.Contains("stopped cleanly", StringComparison.Ordinal));
        }

        /// <summary>
        /// When a service faults and another service's stop then throws, the run throws out of the host, and the exit
        /// code is still the failure code. Both the recorded termination and the shutdown failure are logged at Fatal.
        /// </summary>
        [Fact]
        public async Task Shutdown_failure_after_unexpected_termination_returns_the_failure_exit_code()
        {
            var fault = new InvalidOperationException("listener faulted");
            var faulting = new ScriptedService("listener");
            var throwingStop = new ScriptedService("consumers")
            {
                StopFailure = new InvalidOperationException("consumer drain failed"),
            };
            using var host = BuildHost([throwingStop, faulting], out var health);
            var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
            lifetime.ApplicationStarted.Register(() => faulting.Fault(fault));

            var exitCode = await BackFillerProcessBoundary.RunHostAsync(host).WaitAsync(RunTimeout);

            Assert.Equal(BackFillerProcessBoundary.FailureExitCode, exitCode);
            Assert.Equal(1, throwingStop.StopCalls);
            Assert.Equal("listener", health.UnexpectedTermination?.ServiceName);
            var fatals = _sink.Events.Where(static e => e.Level == LogEventLevel.Fatal).ToArray();
            Assert.Equal(2, fatals.Length);
            Assert.Contains("unexpected termination", fatals[0].MessageTemplate.Text, StringComparison.Ordinal);
            Assert.Same(fault, fatals[0].Exception);
            Assert.Contains("terminated unexpectedly", fatals[1].MessageTemplate.Text, StringComparison.Ordinal);
            Assert.NotNull(fatals[1].Exception);
            Assert.DoesNotContain(_sink.Events, static e => e.MessageTemplate.Text.Contains("stopped cleanly", StringComparison.Ordinal));
        }

        /// <summary>
        /// Health keeps the first termination under concurrent marks; no later mark replaces it.
        /// </summary>
        [Fact]
        public async Task Concurrent_marks_keep_exactly_one_first_termination()
        {
            var health = new BackFillerApplicationHealth();
            var terminations = Enumerable.Range(0, 64)
                .Select(static i => new UnexpectedServiceTerminationEventArgs($"service-{i}", exception: null))
                .ToArray();
            var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var marks = terminations
                .Select(termination => Task.Run(async () =>
                {
                    await go.Task;
                    health.MarkUnexpectedTermination(termination);
                }))
                .ToArray();
            go.SetResult();
            await Task.WhenAll(marks).WaitAsync(RunTimeout);

            var recorded = health.UnexpectedTermination;
            Assert.Contains(recorded, terminations);
            health.MarkUnexpectedTermination(new UnexpectedServiceTerminationEventArgs("late", exception: null));
            Assert.Same(recorded, health.UnexpectedTermination);
            Assert.False(health.IsHealthyForWatchdog);
        }

        /// <summary>
        /// Builds a host with the production manager, hosted-service adapter, and health singleton over
        /// <paramref name="services"/>.
        /// </summary>
        /// <param name="services">Application services in registration order.</param>
        /// <param name="health">Health singleton resolved from the built host.</param>
        /// <returns>The built, not yet started host.</returns>
        private static IHost BuildHost(IReadOnlyList<IApplicationService> services, out BackFillerApplicationHealth health)
        {
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            builder.Services.AddSingleton(new BackFillerApplicationHealth());
            builder.Services.AddSingleton(_ => new BackFillerApplicationServiceManager(
                services,
                runtime,
                NullLogger<BackFillerApplicationServiceManager>.Instance));
            builder.Services.AddSingleton<IHostedService, BackFillerApplicationHostedService>();
            var host = builder.Build();
            health = host.Services.GetRequiredService<BackFillerApplicationHealth>();
            return host;
        }

        /// <summary>Application service whose execution the test settles explicitly.</summary>
        /// <param name="name">Service name reported to the manager.</param>
        private sealed class ScriptedService(string name) : IApplicationService
        {
            /// <summary>Execution exposed to the manager's watch.</summary>
            private readonly TaskCompletionSource _execution = new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Number of <see cref="StopAsync"/> calls.</summary>
            private int _stopCalls;

            /// <inheritdoc />
            public string Name { get; } = name;

            /// <inheritdoc />
            public Task? Execution => _execution.Task;

            /// <summary>Gets or sets the exception thrown from <see cref="StopAsync"/>, or <see langword="null"/> to stop normally.</summary>
            public Exception? StopFailure { get; init; }

            /// <summary>Gets or sets whether <see cref="StopAsync"/> completes the execution, as a real service does on stop.</summary>
            public bool CompleteExecutionOnStop { get; init; }

            /// <summary>Gets the number of <see cref="StopAsync"/> calls.</summary>
            public int StopCalls => Volatile.Read(ref _stopCalls);

            /// <summary>Gets whether the execution has completed.</summary>
            public bool ExecutionCompleted => _execution.Task.IsCompleted;

            /// <summary>Faults the execution with <paramref name="exception"/>.</summary>
            /// <param name="exception">Fault reported to the manager.</param>
            public void Fault(Exception exception) => _execution.TrySetException(exception);

            /// <summary>Completes the execution without a fault.</summary>
            public void Complete() => _execution.TrySetResult();

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            /// <inheritdoc />
            public Task StopAsync(CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref _stopCalls);
                if (CompleteExecutionOnStop)
                {
                    _execution.TrySetResult();
                }

                return StopFailure is null ? Task.CompletedTask : Task.FromException(StopFailure);
            }
        }

        /// <summary>Thread-safe in-memory Serilog sink.</summary>
        private sealed class CollectingSink : ILogEventSink
        {
            /// <summary>Received events in arrival order. Guarded by itself.</summary>
            private readonly List<LogEvent> _events = [];

            /// <summary>Gets a snapshot of received events.</summary>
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
