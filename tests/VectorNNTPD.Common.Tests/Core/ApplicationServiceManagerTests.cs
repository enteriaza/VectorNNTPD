using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Core;

namespace VectorNNTPD.Common.Tests.Core
{
    /// <summary>Regression coverage for bounded, reverse-order application-service shutdown.</summary>
    public sealed class ApplicationServiceManagerTests
    {
        /// <summary>An uncooperative stop cannot prevent earlier services from receiving reverse-order stop.</summary>
        [Fact]
        public async Task Ignoring_cancellation_continues_reverse_order()
        {
            var order = new List<string>();
            var earlier = new TrackingService("earlier", order);
            var stuck = new IgnoringStopService("stuck");
            var manager = CreateManager([earlier, stuck], TimeSpan.FromMilliseconds(50));

            await manager.StartAsync(CancellationToken.None);
            try
            {
                var timeout = await Assert.ThrowsAsync<TimeoutException>(
                    () => manager.StopAsync(CancellationToken.None));

                Assert.Contains("stuck", timeout.Message, StringComparison.Ordinal);
                Assert.Equal(["start:earlier", "stop:earlier"], order);
                Assert.Empty(manager.StartedServices);
            }
            finally
            {
                stuck.Release();
                await stuck.StopCompletion.WaitAsync(TimeSpan.FromSeconds(2));
            }
        }

        /// <summary>The manager's WaitAsync deadline completes even while the service stop remains in flight.</summary>
        [Fact]
        public async Task WaitAsync_timeout_abandons_non_cooperative_stop()
        {
            var stuck = new IgnoringStopService("stuck");
            var manager = CreateManager([stuck], TimeSpan.FromMilliseconds(50));
            await manager.StartAsync(CancellationToken.None);

            try
            {
                await Assert.ThrowsAsync<TimeoutException>(() => manager.StopAsync(CancellationToken.None));
                Assert.False(stuck.StopCompletion.IsCompleted);
                Assert.Empty(manager.StartedServices);
            }
            finally
            {
                stuck.Release();
                await stuck.StopCompletion.WaitAsync(TimeSpan.FromSeconds(2));
            }
        }

        /// <summary>A synchronous StopAsync throw is collected and does not skip earlier reverse-order stops.</summary>
        [Fact]
        public async Task Synchronous_stop_throw_continues_reverse_order()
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

        /// <summary>Caller cancellation abandons an uncooperative stop, continues reverse order, then propagates cancellation.</summary>
        [Fact]
        public async Task Caller_cancellation_continues_reverse_order()
        {
            var order = new List<string>();
            var earlier = new TrackingService("earlier", order);
            var stuck = new IgnoringStopService("stuck");
            var manager = CreateManager([earlier, stuck], TimeSpan.FromSeconds(30));
            await manager.StartAsync(CancellationToken.None);

            using var caller = new CancellationTokenSource();
            var stop = manager.StopAsync(caller.Token);
            await stuck.StopEntered.WaitAsync(TimeSpan.FromSeconds(2));
            caller.Cancel();

            try
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stop);
                Assert.Equal(["start:earlier", "stop:earlier"], order);
                Assert.Empty(manager.StartedServices);
            }
            finally
            {
                stuck.Release();
                await stuck.StopCompletion.WaitAsync(TimeSpan.FromSeconds(2));
            }
        }

        /// <summary>Startup rollback also abandons an uncooperative stop and continues reverse order.</summary>
        [Fact]
        public async Task Startup_rollback_abandons_non_cooperative_stop_and_continues_reverse_order()
        {
            var order = new List<string>();
            var earlier = new TrackingService("earlier", order);
            var stuck = new IgnoringStopService("stuck");
            var failing = new TrackingService(
                "failing",
                order,
                new InvalidOperationException("startup failure"));
            var manager = CreateManager([earlier, stuck, failing], TimeSpan.FromMilliseconds(50));

            try
            {
                var failure = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => manager.StartAsync(CancellationToken.None));

                Assert.Equal("startup failure", failure.Message);
                Assert.Equal(["start:earlier", "start:failing", "stop:earlier"], order);
                Assert.Empty(manager.StartedServices);
            }
            finally
            {
                stuck.Release();
                await stuck.StopCompletion.WaitAsync(TimeSpan.FromSeconds(2));
            }
        }

        private static ApplicationServiceManager CreateManager(
            IEnumerable<IApplicationService> services,
            TimeSpan timeout) =>
            new(
                services,
                new LifecycleOptions(timeout),
                NullLogger<ApplicationServiceManager>.Instance);

        private sealed record LifecycleOptions(TimeSpan GracefulShutdownTimeout) : IApplicationLifecycleOptions
        {
            public string ApplicationName => "CommonTests";

            public TimeSpan? StartupTimeout => null;

            public bool StopHostOnUnexpectedServiceTermination => true;
        }

        private sealed class TrackingService(
            string name,
            List<string>? order = null,
            Exception? startException = null) : IApplicationService
        {
            public string Name { get; } = name;

            public Task? Execution => null;

            public Task StartAsync(CancellationToken cancellationToken)
            {
                order?.Add("start:" + Name);
                if (startException is not null)
                {
                    throw startException;
                }

                return Task.CompletedTask;
            }

            public Task StopAsync(CancellationToken cancellationToken)
            {
                order?.Add("stop:" + Name);
                return Task.CompletedTask;
            }
        }

        private sealed class SynchronousThrowingStopService(string name, List<string> order) : IApplicationService
        {
            public string Name { get; } = name;

            public Task? Execution => null;

            public Task StartAsync(CancellationToken cancellationToken)
            {
                order.Add("start:" + Name);
                return Task.CompletedTask;
            }

            public Task StopAsync(CancellationToken cancellationToken)
            {
                order.Add("stop:" + Name);
                throw new InvalidOperationException("synchronous stop failure");
            }
        }

        private sealed class IgnoringStopService(string name) : IApplicationService
        {
            private readonly TaskCompletionSource _release =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _stopEntered =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            public string Name { get; } = name;

            public Task? Execution => null;

            internal Task StopEntered => _stopEntered.Task;

            internal Task StopCompletion { get; private set; } = Task.CompletedTask;

            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            public Task StopAsync(CancellationToken cancellationToken)
            {
                _ = cancellationToken;
                _stopEntered.TrySetResult();
                StopCompletion = _release.Task;
                return StopCompletion;
            }

            internal void Release() => _release.TrySetResult();
        }
    }
}
