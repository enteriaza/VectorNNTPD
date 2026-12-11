using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.Common.Core;
using BackFillerApplicationServiceManager = VectorNNTPD.BackFillerService.Core.ApplicationServiceManager;

namespace VectorNNTPD.BackFillerService.Tests.Core
{
    /// <summary>
    /// ApplicationServiceManager start/stop ordering, rollback, and unexpected termination events.
    /// </summary>
    public sealed class ApplicationServiceManagerTests
    {
        /// <summary>
        /// Started services are tracked in registration order; stop reverses order and clears the started list.
        /// </summary>
        [Fact]
        public async Task Starts_in_registration_order_and_stops_in_reverse()
        {
            var order = new List<string>();
            var first = new TrackingService("acme", order);
            var second = new TrackingService("listener", order);
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var manager = new BackFillerApplicationServiceManager(
                [first, second],
                runtime,
                NullLogger<BackFillerApplicationServiceManager>.Instance);

            await manager.StartAsync(CancellationToken.None);
            Assert.Equal(["start:acme", "start:listener"], order);
            Assert.Equal([first, second], manager.StartedServices);

            await manager.StopAsync(CancellationToken.None);
            Assert.Equal(["start:acme", "start:listener", "stop:listener", "stop:acme"], order);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// When a later service fails to start, already-started services are stopped in reverse and none remain started.
        /// </summary>
        [Fact]
        public async Task Startup_failure_rolls_back_already_started_services()
        {
            var order = new List<string>();
            var first = new TrackingService("acme", order);
            var second = new TrackingService("listener", order, startException: new InvalidOperationException("listener blocked"));
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var manager = new BackFillerApplicationServiceManager(
                [first, second],
                runtime,
                NullLogger<BackFillerApplicationServiceManager>.Instance);

            await Assert.ThrowsAsync<InvalidOperationException>(() => manager.StartAsync(CancellationToken.None));
            Assert.Equal(["start:acme", "start:listener", "stop:acme"], order);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// UnexpectedServiceTermination carries a null exception when the service execution task completes successfully.
        /// </summary>
        [Fact]
        public async Task Unexpected_termination_event_for_completed_execution_has_null_exception()
        {
            var execution = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var service = new MonitoredService("worker", execution.Task);
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var manager = new BackFillerApplicationServiceManager(
                [service],
                runtime,
                NullLogger<BackFillerApplicationServiceManager>.Instance);

            Task<(string ServiceName, Exception? Exception)> termination = AwaitUnexpectedTerminationAsync(manager);
            await manager.StartAsync(CancellationToken.None);
            execution.SetResult();

            var observed = await termination;
            Assert.Equal("worker", observed.ServiceName);
            Assert.Null(observed.Exception);

            await manager.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// The manager is not disposable. Stop releases the execution watch; the host does not dispose the singleton.
        /// </summary>
        [Fact]
        public void Manager_is_not_disposable()
        {
            Assert.False(typeof(BackFillerApplicationServiceManager).IsAssignableTo(typeof(IDisposable)));
        }

        /// <summary>
        /// A canceled execution raises unexpected termination with a null exception, the same as normal completion.
        /// </summary>
        [Fact]
        public async Task Unexpected_termination_event_for_canceled_execution_has_null_exception()
        {
            var execution = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var service = new MonitoredService("worker", execution.Task);
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var manager = new BackFillerApplicationServiceManager(
                [service],
                runtime,
                NullLogger<BackFillerApplicationServiceManager>.Instance);

            Task<(string ServiceName, Exception? Exception)> termination = AwaitUnexpectedTerminationAsync(manager);
            await manager.StartAsync(CancellationToken.None);
            execution.SetCanceled();

            var observed = await termination;
            Assert.Equal("worker", observed.ServiceName);
            Assert.Null(observed.Exception);

            await manager.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// UnexpectedServiceTermination surfaces the fault exception when the service execution task faults.
        /// </summary>
        [Fact]
        public async Task Unexpected_termination_event_for_faulted_execution_has_non_null_exception()
        {
            var execution = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var service = new MonitoredService("worker", execution.Task);
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var manager = new BackFillerApplicationServiceManager(
                [service],
                runtime,
                NullLogger<BackFillerApplicationServiceManager>.Instance);

            Task<(string ServiceName, Exception? Exception)> termination = AwaitUnexpectedTerminationAsync(manager);
            await manager.StartAsync(CancellationToken.None);
            execution.SetException(new InvalidOperationException("boom"));

            var observed = await termination;
            Assert.Equal("worker", observed.ServiceName);
            Assert.NotNull(observed.Exception);
            Assert.IsType<InvalidOperationException>(observed.Exception);

            await manager.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// A service that waits past the shared shutdown budget causes <see cref="TimeoutException"/> identifying that service and budget.
        /// </summary>
        [Fact]
        public async Task StopAsync_reports_timeout_when_shutdown_budget_expires()
        {
            var budget = TimeSpan.FromMilliseconds(40);
            var service = new CancellationAwareService("slow-stop");
            var manager = CreateManager([service], budget);

            await manager.StartAsync(CancellationToken.None);

            var timeout = await Assert.ThrowsAsync<TimeoutException>(
                () => manager.StopAsync(CancellationToken.None));

            Assert.Contains("slow-stop", timeout.Message, StringComparison.Ordinal);
            Assert.Contains(budget.ToString(), timeout.Message, StringComparison.Ordinal);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// Caller cancellation during stop is rethrown as <see cref="OperationCanceledException"/> and is not a budget timeout.
        /// </summary>
        [Fact]
        public async Task StopAsync_caller_cancellation_is_not_classified_as_budget_timeout()
        {
            var stopEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var service = new CancellationAwareService("cooperative", stopEntered);
            var manager = CreateManager([service], TimeSpan.FromSeconds(30));
            await manager.StartAsync(CancellationToken.None);

            using var caller = new CancellationTokenSource();
            var stopTask = manager.StopAsync(caller.Token);
            await stopEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            caller.Cancel();

            var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);
            Assert.IsNotType<TimeoutException>(canceled);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// Unrelated stop failures remain collected in <see cref="AggregateException"/>.
        /// </summary>
        [Fact]
        public async Task StopAsync_collects_unrelated_service_exceptions()
        {
            var service = new FaultingStopService("broken", new InvalidOperationException("stop boom"));
            var manager = CreateManager([service], TimeSpan.FromSeconds(30));
            await manager.StartAsync(CancellationToken.None);

            var aggregate = await Assert.ThrowsAsync<AggregateException>(() => manager.StopAsync(CancellationToken.None));
            Assert.Contains(
                aggregate.InnerExceptions,
                static ex => ex is InvalidOperationException { Message: "stop boom" });
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>A synchronous StopAsync throw is collected and does not skip earlier reverse-order stops.</summary>
        [Fact]
        public async Task StopAsync_synchronous_throw_continues_reverse_order()
        {
            var order = new List<string>();
            var earlier = new TrackingService("earlier", order);
            var throwing = new SynchronousThrowingStopService("throwing", order);
            var manager = CreateManager([earlier, throwing], TimeSpan.FromSeconds(30));
            await manager.StartAsync(CancellationToken.None);

            var aggregate = await Assert.ThrowsAsync<AggregateException>(
                () => manager.StopAsync(CancellationToken.None));

            Assert.Contains(
                aggregate.InnerExceptions,
                static ex => ex is InvalidOperationException { Message: "synchronous stop failure" });
            Assert.Equal(
                ["start:earlier", "start:throwing", "stop:throwing", "stop:earlier"],
                order);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// After the budget expires on the first stopped service, later services are still stopped and only one timeout is reported.
        /// </summary>
        [Fact]
        public async Task StopAsync_aggregates_budget_timeout_across_remaining_services_once()
        {
            var budget = TimeSpan.FromMilliseconds(40);
            var first = new CancellationAwareService("first");
            var second = new CancellationAwareService("second");
            var manager = CreateManager([first, second], budget);
            await manager.StartAsync(CancellationToken.None);

            // Reverse stop order: second is offered the budget first.
            var timeout = await Assert.ThrowsAsync<TimeoutException>(() => manager.StopAsync(CancellationToken.None));
            Assert.Contains("second", timeout.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("first", timeout.Message, StringComparison.Ordinal);
            Assert.Empty(manager.StartedServices);
            Assert.True(first.StopObserved);
            Assert.True(second.StopObserved);
        }

        /// <summary>
        /// Normal stop within the budget succeeds and clears started services.
        /// </summary>
        [Fact]
        public async Task StopAsync_succeeds_when_services_stop_within_budget()
        {
            var order = new List<string>();
            var service = new TrackingService("quick", order);
            var manager = CreateManager([service], TimeSpan.FromSeconds(30));
            await manager.StartAsync(CancellationToken.None);
            await manager.StopAsync(CancellationToken.None);
            Assert.Equal(["start:quick", "stop:quick"], order);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// H2: a service that ignores its stop token cannot prevent reverse-order stop of remaining services.
        /// </summary>
        [Fact]
        public async Task StopAsync_continues_reverse_order_when_service_ignores_cancellation()
        {
            var budget = TimeSpan.FromMilliseconds(50);
            var order = new List<string>();
            var stuck = new CancellationIgnoringStopService("stuck");
            var later = new TrackingService("later", order);
            var manager = CreateManager([later, stuck], budget);
            await manager.StartAsync(CancellationToken.None);

            var timeout = await Assert.ThrowsAsync<TimeoutException>(() => manager.StopAsync(CancellationToken.None));
            Assert.Contains("stuck", timeout.Message, StringComparison.Ordinal);
            Assert.True(stuck.StopObserved);
            Assert.Equal(["start:later", "stop:later"], order);
            Assert.Empty(manager.StartedServices);
            stuck.Release();
            await stuck.StopCompletion.WaitAsync(TimeSpan.FromSeconds(2));
        }

        /// <summary>
        /// H2: host cancellation during an ignoring stop does not wait the full grace budget and still stops later services.
        /// </summary>
        [Fact]
        public async Task StopAsync_host_cancellation_during_ignoring_service_continues_reverse_order()
        {
            var order = new List<string>();
            var stuckEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var stuck = new CancellationIgnoringStopService("stuck", stuckEntered);
            var later = new TrackingService("later", order);
            var manager = CreateManager([later, stuck], TimeSpan.FromSeconds(30));
            await manager.StartAsync(CancellationToken.None);

            using var host = new CancellationTokenSource();
            var stopTask = manager.StopAsync(host.Token);
            await stuckEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            host.Cancel();

            var completed = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(stopTask, completed);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);
            Assert.Equal(["start:later", "stop:later"], order);
            Assert.Empty(manager.StartedServices);
            stuck.Release();
            await stuck.StopCompletion.WaitAsync(TimeSpan.FromSeconds(2));
        }

        /// <summary>
        /// BF-REL-08: a throwing UnexpectedServiceTermination handler faults the monitor but StopAsync still
        /// stops every started service in reverse order and then surfaces the handler exception.
        /// </summary>
        [Fact]
        public async Task Throwing_termination_handler_still_stops_all_started_services_in_reverse_order()
        {
            var order = new List<string>();
            var execution = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var worker = new TrackingMonitoredService("worker", order, execution.Task);
            var listener = new TrackingService("listener", order);
            var manager = CreateManager([worker, listener], TimeSpan.FromSeconds(30));
            var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            manager.UnexpectedServiceTermination += (_, _) =>
            {
                handlerEntered.TrySetResult();
                throw new InvalidOperationException("termination handler boom");
            };

            await manager.StartAsync(CancellationToken.None);
            Assert.Equal(["start:worker", "start:listener"], order);
            execution.SetResult();
            await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var aggregate = await Assert.ThrowsAsync<AggregateException>(
                () => manager.StopAsync(CancellationToken.None));
            Assert.Equal(
                "termination handler boom",
                Assert.IsType<InvalidOperationException>(Assert.Single(aggregate.InnerExceptions)).Message);
            Assert.Equal(
                ["start:worker", "start:listener", "stop:listener", "stop:worker"],
                order);
            Assert.Equal(1, worker.StopCount);
            Assert.Equal(1, listener.StopCount);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// BF-REL-08: monitor failure and a later stop failure are both preserved in AggregateException.
        /// </summary>
        [Fact]
        public async Task Monitor_failure_and_stop_failure_are_both_preserved()
        {
            var order = new List<string>();
            var execution = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var worker = new TrackingMonitoredService("worker", order, execution.Task);
            var broken = new FaultingStopService("broken", new InvalidOperationException("stop boom"));
            var manager = CreateManager([worker, broken], TimeSpan.FromSeconds(30));
            var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            manager.UnexpectedServiceTermination += (_, _) =>
            {
                handlerEntered.TrySetResult();
                throw new InvalidOperationException("termination handler boom");
            };

            await manager.StartAsync(CancellationToken.None);
            execution.SetResult();
            await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var aggregate = await Assert.ThrowsAsync<AggregateException>(
                () => manager.StopAsync(CancellationToken.None));
            Assert.Contains(
                aggregate.InnerExceptions,
                static ex => ex is InvalidOperationException { Message: "termination handler boom" });
            Assert.Contains(
                aggregate.InnerExceptions,
                static ex => ex is InvalidOperationException { Message: "stop boom" });
            Assert.Equal(
                "termination handler boom",
                Assert.IsType<InvalidOperationException>(aggregate.InnerExceptions[0]).Message);
            Assert.Equal(["start:worker", "stop:worker"], order);
            Assert.Equal(1, worker.StopCount);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// BF-REL-08: a logger that throws while recording stop failures does not prevent remaining stop attempts.
        /// </summary>
        [Fact]
        public async Task Throwing_stop_logger_does_not_skip_remaining_service_stops()
        {
            var order = new List<string>();
            var first = new FaultingStopService("broken", new InvalidOperationException("stop boom"));
            var second = new TrackingService("survivor", order);
            var logger = new ThrowingStopFailedLogger();
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            runtime = runtime with
            {
                Shutdown = runtime.Shutdown with { GracePeriod = TimeSpan.FromSeconds(30) },
            };
            var manager = new BackFillerApplicationServiceManager([first, second], runtime, logger);

            await manager.StartAsync(CancellationToken.None);
            var aggregate = await Assert.ThrowsAsync<AggregateException>(
                () => manager.StopAsync(CancellationToken.None));
            Assert.Contains(
                aggregate.InnerExceptions,
                static ex => ex is InvalidOperationException { Message: "stop boom" });
            Assert.Equal(["start:survivor", "stop:survivor"], order);
            Assert.True(logger.StopFailedAttempts > 0);
            Assert.Empty(manager.StartedServices);
        }

        /// <summary>
        /// Builds a manager with a custom shutdown budget for cancellation/timeout tests.
        /// </summary>
        private static BackFillerApplicationServiceManager CreateManager(
            IEnumerable<IApplicationService> services,
            TimeSpan shutdownBudget)
        {
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            runtime = runtime with
            {
                Shutdown = runtime.Shutdown with { GracePeriod = shutdownBudget },
            };
            return new BackFillerApplicationServiceManager(
                services,
                runtime,
                NullLogger<BackFillerApplicationServiceManager>.Instance);
        }

        /// <summary>Waits for the next UnexpectedServiceTermination event or fails if none arrives within two seconds.</summary>
        /// <param name="manager">Manager whose termination event is subscribed.</param>
        private static async Task<(string ServiceName, Exception? Exception)> AwaitUnexpectedTerminationAsync(
            BackFillerApplicationServiceManager manager)
        {
            var completion = new TaskCompletionSource<(string ServiceName, Exception? Exception)>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            manager.UnexpectedServiceTermination += (_, args) => completion.TrySetResult((args.ServiceName, args.Exception));

            Task completed = await Task.WhenAny(completion.Task, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(completion.Task, completed);
            return await completion.Task;
        }

        /// <summary>Minimal service exposing a monitored execution task for termination signaling tests.</summary>
        private sealed class MonitoredService : IApplicationService
        {
            /// <summary>Creates a service with the given logical name and background execution task.</summary>
            /// <param name="name">Reported service name.</param>
            /// <param name="execution">Task whose completion or fault drives termination events.</param>
            internal MonitoredService(string name, Task execution)
            {
                Name = name;
                Execution = execution;
            }

            /// <inheritdoc />
            public string Name { get; }

            /// <inheritdoc />
            public Task? Execution { get; }

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            /// <inheritdoc />
            public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        }

        /// <summary>Records start/stop calls in a shared list; can throw on start to simulate startup failure.</summary>
        private sealed class TrackingService : IApplicationService
        {
            /// <summary>Shared list mutated with start/stop markers.</summary>
            private readonly List<string> _order;
            /// <summary>Optional exception thrown from <see cref="StartAsync"/> after recording start.</summary>
            private readonly Exception? _startException;

            /// <summary>Creates a tracker that appends start/stop markers to <paramref name="order"/>.</summary>
            /// <param name="name">Logical service name used in recorded markers.</param>
            /// <param name="order">Shared list mutated by start/stop.</param>
            /// <param name="startException">When set, thrown from <see cref="StartAsync"/> after recording start.</param>
            internal TrackingService(string name, List<string> order, Exception? startException = null)
            {
                Name = name;
                _order = order;
                _startException = startException;
            }

            /// <inheritdoc />
            public string Name { get; }

            /// <inheritdoc />
            public Task? Execution => null;

            /// <summary>How many times <see cref="StopAsync"/> ran.</summary>
            internal int StopCount { get; private set; }

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken)
            {
                _order.Add("start:" + Name);
                if (_startException is not null)
                {
                    throw _startException;
                }

                return Task.CompletedTask;
            }

            /// <inheritdoc />
            public Task StopAsync(CancellationToken cancellationToken)
            {
                StopCount++;
                _order.Add("stop:" + Name);
                return Task.CompletedTask;
            }
        }

        /// <summary>Tracking service that also exposes a monitored <see cref="Execution"/> task.</summary>
        private sealed class TrackingMonitoredService : IApplicationService
        {
            /// <summary>Shared list mutated with start/stop markers.</summary>
            private readonly List<string> _order;

            /// <summary>Creates a monitored tracker.</summary>
            /// <param name="name">Logical service name.</param>
            /// <param name="order">Shared ordering list.</param>
            /// <param name="execution">Background execution watched by the manager.</param>
            internal TrackingMonitoredService(string name, List<string> order, Task execution)
            {
                Name = name;
                _order = order;
                Execution = execution;
            }

            /// <inheritdoc />
            public string Name { get; }

            /// <inheritdoc />
            public Task? Execution { get; }

            /// <summary>How many times <see cref="StopAsync"/> ran.</summary>
            internal int StopCount { get; private set; }

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken)
            {
                _order.Add("start:" + Name);
                return Task.CompletedTask;
            }

            /// <inheritdoc />
            public Task StopAsync(CancellationToken cancellationToken)
            {
                StopCount++;
                _order.Add("stop:" + Name);
                return Task.CompletedTask;
            }
        }

        /// <summary>
        /// Logger that throws from the service-stop-failed event (id 6) so shutdown must continue without it.
        /// </summary>
        private sealed class ThrowingStopFailedLogger : ILogger<BackFillerApplicationServiceManager>
        {
            /// <summary>How many times event id 6 was attempted.</summary>
            internal int StopFailedAttempts { get; private set; }

            /// <inheritdoc />
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            /// <inheritdoc />
            public bool IsEnabled(LogLevel logLevel) => true;

            /// <inheritdoc />
            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if (eventId.Id == 6)
                {
                    StopFailedAttempts++;
                    throw new InvalidOperationException("stop-failed logger boom");
                }
            }
        }

        /// <summary>
        /// Stop waits until the supplied token is canceled, then throws <see cref="OperationCanceledException"/>.
        /// </summary>
        private sealed class CancellationAwareService : IApplicationService
        {
            /// <summary>Optional signal completed when <see cref="StopAsync"/> begins waiting.</summary>
            private readonly TaskCompletionSource? _stopEntered;

            /// <summary>Creates a service that blocks in <see cref="StopAsync"/> until canceled.</summary>
            /// <param name="name">Logical service name.</param>
            /// <param name="stopEntered">When set, completed as soon as stop begins waiting on the token.</param>
            internal CancellationAwareService(string name, TaskCompletionSource? stopEntered = null)
            {
                Name = name;
                _stopEntered = stopEntered;
            }

            /// <inheritdoc />
            public string Name { get; }

            /// <inheritdoc />
            public Task? Execution => null;

            /// <summary>True after <see cref="StopAsync"/> has been entered.</summary>
            internal bool StopObserved { get; private set; }

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            /// <inheritdoc />
            public async Task StopAsync(CancellationToken cancellationToken)
            {
                StopObserved = true;
                _stopEntered?.TrySetResult();
                if (cancellationToken.IsCancellationRequested)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                }

                var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var registration = cancellationToken.Register(
                    static state =>
                    {
                        var (source, token) = ((TaskCompletionSource, CancellationToken))state!;
                        source.TrySetCanceled(token);
                    },
                    (completion, cancellationToken));
                await completion.Task.ConfigureAwait(false);
            }
        }

        /// <summary>
        /// StopAsync ignores cancellation until <see cref="Release"/> is called (H2 uncooperative service).
        /// </summary>
        private sealed class CancellationIgnoringStopService : IApplicationService
        {
            /// <summary>Completes when stop is allowed to finish after the manager abandons the wait.</summary>
            private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Completes when the abandoned stop task actually returns.</summary>
            private readonly TaskCompletionSource _stopCompletion = new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Optional signal completed when <see cref="StopAsync"/> begins.</summary>
            private readonly TaskCompletionSource? _stopEntered;

            /// <summary>Creates a stop that ignores the supplied token until released.</summary>
            /// <param name="name">Logical service name.</param>
            /// <param name="stopEntered">When set, completed as soon as stop begins.</param>
            internal CancellationIgnoringStopService(string name, TaskCompletionSource? stopEntered = null)
            {
                Name = name;
                _stopEntered = stopEntered;
            }

            /// <inheritdoc />
            public string Name { get; }

            /// <inheritdoc />
            public Task? Execution => null;

            /// <summary>True after <see cref="StopAsync"/> has been entered.</summary>
            internal bool StopObserved { get; private set; }

            /// <summary>Task that completes when the ignored stop finally returns after <see cref="Release"/>.</summary>
            internal Task StopCompletion => _stopCompletion.Task;

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            /// <inheritdoc />
            public async Task StopAsync(CancellationToken cancellationToken)
            {
                StopObserved = true;
                _stopEntered?.TrySetResult();
                _ = cancellationToken;
                await _release.Task.ConfigureAwait(false);
                _stopCompletion.TrySetResult();
            }

            /// <summary>Allows the abandoned stop task to complete so it is not left hanging past the test.</summary>
            internal void Release() => _release.TrySetResult();
        }

        /// <summary>Throws a configured exception from <see cref="StopAsync"/>.</summary>
        private sealed class FaultingStopService : IApplicationService
        {
            /// <summary>Exception thrown from <see cref="StopAsync"/>.</summary>
            private readonly Exception _stopException;

            /// <summary>Creates a service whose stop fails with <paramref name="stopException"/>.</summary>
            /// <param name="name">Logical service name.</param>
            /// <param name="stopException">Failure raised from stop.</param>
            internal FaultingStopService(string name, Exception stopException)
            {
                Name = name;
                _stopException = stopException;
            }

            /// <inheritdoc />
            public string Name { get; }

            /// <inheritdoc />
            public Task? Execution => null;

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            /// <inheritdoc />
            public Task StopAsync(CancellationToken cancellationToken) => Task.FromException(_stopException);
        }

        /// <summary>Throws synchronously from <see cref="StopAsync"/> after recording the attempted stop.</summary>
        private sealed class SynchronousThrowingStopService : IApplicationService
        {
            /// <summary>Shared start/stop ordering list.</summary>
            private readonly List<string> _order;

            /// <summary>Creates a synchronous stop failure with ordering evidence.</summary>
            /// <param name="name">Logical service name.</param>
            /// <param name="order">Shared ordering list.</param>
            internal SynchronousThrowingStopService(string name, List<string> order)
            {
                Name = name;
                _order = order;
            }

            /// <inheritdoc />
            public string Name { get; }

            /// <inheritdoc />
            public Task? Execution => null;

            /// <inheritdoc />
            public Task StartAsync(CancellationToken cancellationToken)
            {
                _order.Add("start:" + Name);
                return Task.CompletedTask;
            }

            /// <inheritdoc />
            public Task StopAsync(CancellationToken cancellationToken)
            {
                _order.Add("stop:" + Name);
                throw new InvalidOperationException("synchronous stop failure");
            }
        }
    }
}
