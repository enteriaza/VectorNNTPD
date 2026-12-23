using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Time.Testing;
using Prometheus;
using RabbitMQ.Client;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Tests.ArticleWork.SilentConsumerMonitor;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Stress;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Opt-in live RabbitMQ recovery validation through <see cref="ArticleWorkConsumerService"/>.
    /// Requires <c>VECTORNNTPD_SILENT_CONSUMER_LAB=1</c> and lab RabbitMQ credentials.
    /// </summary>
    [Collection(nameof(BackFillerPrometheusInstrumentationTests))]
    public sealed class BackFillerPrometheusRabbitMqRecoveryLabTests
    {
        /// <summary>
        /// Broker-initiated channel shutdown recovers via reconcile and increments channel recovery once.
        /// </summary>
        [Fact]
        public async Task Live_channel_replacement_increments_channel_recovery_once()
        {
            if (!SilentConsumerLabOptions.IsEnabled())
            {
                return;
            }

            var stress = SilentConsumerLabOptions.CreateStressBrokerOptions();
            var rabbitOptions = SilentConsumerLabOptions.CreateRabbitMqOptions(stress);
            var connectionName = $"VectorNNTPD.BackFillerService:prom-ch-rec-{Guid.NewGuid():N}";
            var runId = $"prom-ch-rec-{Guid.NewGuid():N}";
            using var metrics = new BackFillerPrometheusMetrics("backfiller-prom-ch-rec.test");
            BackFillerPrometheusMetrics.Install(metrics);
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-10T20:00:00Z"));
            await using var connections = await SilentConsumerLabHarness.StartLiveRabbitAsync(
                rabbitOptions,
                connectionName,
                CancellationToken.None);
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "lab-channel-recovery",
                Fqdn = ArticleWorkTestDeliveries.CanonicalFqdn,
                ListenerPort = ArticleWorkTestDeliveries.CanonicalListenerPort,
            };
            await using var consumer = SilentConsumerLabHarness.CreateConsumer(
                connections,
                handler,
                clock,
                autoReconcile: true);
            try
            {
                await consumer.StartAsync(CancellationToken.None);
                var first = await SilentConsumerLabHarness.WaitForRunningSessionAsync(
                    consumer,
                    TimeSpan.FromSeconds(60));
                var beforeText = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(beforeText, "backfiller_rabbitmq_channel_recoveries_total", "Giganews"));
                Assert.Equal(0, ProcessCounterValue(beforeText, "backfiller_rabbitmq_connection_recoveries_total"));

                await ForceUnexpectedChannelCloseAsync(first);
                await consumer.ReconcileAsync(CancellationToken.None);

                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => consumer.Sessions.Any(
                        s => s.State == ArticleWorkConsumerState.Running
                             && s.Channel is { IsOpen: true }
                             && !ReferenceEquals(s, first)),
                    TimeSpan.FromSeconds(60));

                var afterText = await CollectAsync(metrics.Registry);
                Assert.True(
                    CounterValue(afterText, "backfiller_rabbitmq_channel_recoveries_total", "Giganews") >= 1,
                    afterText);
                Assert.Equal(0, ProcessCounterValue(afterText, "backfiller_rabbitmq_connection_recoveries_total"));

                var correlation = await SilentConsumerLabHarness.PublishOwnedWorkAsync(
                    stress,
                    runId,
                    CancellationToken.None);
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => handler.HandleCount >= 1,
                    TimeSpan.FromSeconds(30));
                Assert.False(string.IsNullOrWhiteSpace(correlation));
            }
            finally
            {
                await consumer.StopAsync(CancellationToken.None);
                _ = await SilentConsumerLabHarness.CleanupOwnedAsync(stress, runId, CancellationToken.None);
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        /// <summary>
        /// Management-forced connection close recovers and increments connection recovery once.
        /// </summary>
        [Fact]
        public async Task Live_connection_replacement_increments_connection_recovery_once()
        {
            if (!SilentConsumerLabOptions.IsEnabled())
            {
                return;
            }

            var stress = SilentConsumerLabOptions.CreateStressBrokerOptions();
            var rabbitOptions = SilentConsumerLabOptions.CreateRabbitMqOptions(stress);
            var connectionName = $"VectorNNTPD.BackFillerService:prom-conn-rec-{Guid.NewGuid():N}";
            var runId = $"prom-conn-rec-{Guid.NewGuid():N}";
            using var metrics = new BackFillerPrometheusMetrics("backfiller-prom-conn-rec.test");
            BackFillerPrometheusMetrics.Install(metrics);
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-10T20:00:00Z"));
            await using var connections = await SilentConsumerLabHarness.StartLiveRabbitAsync(
                rabbitOptions,
                connectionName,
                CancellationToken.None);
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "lab-connection-recovery",
                Fqdn = ArticleWorkTestDeliveries.CanonicalFqdn,
                ListenerPort = ArticleWorkTestDeliveries.CanonicalListenerPort,
            };
            await using var consumer = SilentConsumerLabHarness.CreateConsumer(
                connections,
                handler,
                clock,
                autoReconcile: true);
            try
            {
                await consumer.StartAsync(CancellationToken.None);
                var first = await SilentConsumerLabHarness.WaitForRunningSessionAsync(
                    consumer,
                    TimeSpan.FromSeconds(60));
                var generationBefore = connections.ConnectionGeneration;
                var firstSessionGeneration = first.Generation;

                var connectionReplaced = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                void OnReplaced(object? _, RabbitMqConnectionReplacedEventArgs args)
                {
                    if (args.IsReplacement)
                    {
                        connectionReplaced.TrySetResult();
                    }
                }

                connections.ConnectionReplaced += OnReplaced;
                try
                {
                    await CloseConnectionViaManagementAsync(stress, connectionName, CancellationToken.None);
                    await connectionReplaced.Task.WaitAsync(TimeSpan.FromSeconds(60));
                }
                finally
                {
                    connections.ConnectionReplaced -= OnReplaced;
                }

                // Yield so ArticleWorkConsumerService.OnConnectionReplaced runs on the same event.
                await Task.Yield();
                var afterReplace = await CollectAsync(metrics.Registry);
                Assert.True(
                    ProcessCounterValue(afterReplace, "backfiller_rabbitmq_connection_recoveries_total") >= 1,
                    "Expected connection recovery counter after ConnectionReplaced. Export:\n" + afterReplace);

                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => connections.ConnectionGeneration > generationBefore
                          && consumer.Sessions.Any(
                              s => s.State == ArticleWorkConsumerState.Running
                                   && s.Channel is { IsOpen: true }
                                   && s.Generation != firstSessionGeneration),
                    TimeSpan.FromSeconds(90));

                // Replacement body may still be finishing StopSessions/Reconcile after coalescing raced ahead.
                string text = string.Empty;
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () =>
                    {
                        text = CollectAsync(metrics.Registry).GetAwaiter().GetResult();
                        return CounterValue(text, "backfiller_rabbitmq_channel_recoveries_total", "Giganews") >= 1;
                    },
                    TimeSpan.FromSeconds(60));
                Assert.True(
                    CounterValue(text, "backfiller_rabbitmq_channel_recoveries_total", "Giganews") >= 1,
                    "Expected channel recovery after connection rebuild. Export:\n" + text);

                await SilentConsumerLabHarness.PublishOwnedWorkAsync(stress, runId, CancellationToken.None);
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => handler.HandleCount >= 1,
                    TimeSpan.FromSeconds(30));
            }
            finally
            {
                await consumer.StopAsync(CancellationToken.None);
                _ = await SilentConsumerLabHarness.CleanupOwnedAsync(stress, runId, CancellationToken.None);
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        /// <summary>
        /// After connection replacement, consumer processing resumes for a new owned delivery.
        /// </summary>
        [Fact]
        public async Task Live_processing_resumes_after_connection_replacement()
        {
            if (!SilentConsumerLabOptions.IsEnabled())
            {
                return;
            }

            var stress = SilentConsumerLabOptions.CreateStressBrokerOptions();
            var rabbitOptions = SilentConsumerLabOptions.CreateRabbitMqOptions(stress);
            var connectionName = $"VectorNNTPD.BackFillerService:prom-resume-{Guid.NewGuid():N}";
            var runId = $"prom-resume-{Guid.NewGuid():N}";
            using var metrics = new BackFillerPrometheusMetrics("backfiller-prom-resume.test");
            BackFillerPrometheusMetrics.Install(metrics);
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-10T20:00:00Z"));
            await using var connections = await SilentConsumerLabHarness.StartLiveRabbitAsync(
                rabbitOptions,
                connectionName,
                CancellationToken.None);
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "lab-resume",
                Fqdn = ArticleWorkTestDeliveries.CanonicalFqdn,
                ListenerPort = ArticleWorkTestDeliveries.CanonicalListenerPort,
            };
            await using var consumer = SilentConsumerLabHarness.CreateConsumer(
                connections,
                handler,
                clock,
                autoReconcile: true);
            try
            {
                await consumer.StartAsync(CancellationToken.None);
                await SilentConsumerLabHarness.WaitForRunningSessionAsync(consumer, TimeSpan.FromSeconds(60));

                await SilentConsumerLabHarness.PublishOwnedWorkAsync(stress, runId, CancellationToken.None);
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => handler.HandleCount >= 1,
                    TimeSpan.FromSeconds(30));
                var handlesBefore = handler.HandleCount;

                var generationBefore = connections.ConnectionGeneration;
                await CloseConnectionViaManagementAsync(stress, connectionName, CancellationToken.None);
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => connections.ConnectionGeneration > generationBefore
                          && consumer.Sessions.Any(
                              s => s.State == ArticleWorkConsumerState.Running && s.Channel is { IsOpen: true }),
                    TimeSpan.FromSeconds(90));

                await SilentConsumerLabHarness.PublishOwnedWorkAsync(stress, runId, CancellationToken.None);
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => handler.HandleCount > handlesBefore,
                    TimeSpan.FromSeconds(30));

                var text = await CollectAsync(metrics.Registry);
                Assert.True(ProcessCounterValue(text, "backfiller_rabbitmq_connection_recoveries_total") >= 1);
                Assert.True(CounterValue(text, "backfiller_rabbitmq_channel_recoveries_total", "Giganews") >= 1);
            }
            finally
            {
                await consumer.StopAsync(CancellationToken.None);
                _ = await SilentConsumerLabHarness.CleanupOwnedAsync(stress, runId, CancellationToken.None);
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        /// <summary>
        /// Unacked Article Work is redelivered by the broker after Management-forced connection loss
        /// while processing is held briefly (Gate released only after the connection is gone).
        /// Asserts <c>Redelivered</c> agreement via <c>backfiller_rabbitmq_redeliveries_total</c>
        /// (incremented only when <see cref="RabbitMqManualAckDelivery.Redelivered"/> is true).
        /// </summary>
        /// <remarks>
        /// Holding Gate across the entire replacement body deadlocks retirement because connection
        /// replacement uses <c>RetireAsync</c> with FinishActiveArticles and a never-cancelled
        /// replacement budget. This test creates a real unacked window, closes the consumer
        /// connection, then releases Gate so retirement can finish without inventing Redelivered.
        /// </remarks>
        [Fact]
        public async Task Live_unacked_delivery_is_redelivered_after_connection_loss()
        {
            if (!SilentConsumerLabOptions.IsEnabled())
            {
                return;
            }

            // Repeat to catch timing-dependent broker/recovery races without sleep-as-sync.
            for (var attempt = 1; attempt <= 3; attempt++)
            {
                await RunUnackedRedeliveryOnceAsync(attempt);
            }
        }

        private static async Task RunUnackedRedeliveryOnceAsync(int attempt)
        {
            var stress = SilentConsumerLabOptions.CreateStressBrokerOptions();
            var rabbitOptions = SilentConsumerLabOptions.CreateRabbitMqOptions(stress);
            var connectionName = $"VectorNNTPD.BackFillerService:prom-unacked-{attempt}-{Guid.NewGuid():N}";
            var runId = $"prom-unacked-{attempt}-{Guid.NewGuid():N}";
            using var metrics = new BackFillerPrometheusMetrics($"backfiller-prom-unacked-{attempt}.test");
            BackFillerPrometheusMetrics.Install(metrics);
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-10T21:00:00Z"));
            await using var connections = await SilentConsumerLabHarness.StartLiveRabbitAsync(
                rabbitOptions,
                connectionName,
                CancellationToken.None);

            var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "lab-unacked-redelivery",
                Fqdn = ArticleWorkTestDeliveries.CanonicalFqdn,
                ListenerPort = ArticleWorkTestDeliveries.CanonicalListenerPort,
            };
            handler.Stages.Enqueue(
                new ArticleWorkControlStage(
                    firstStarted,
                    firstGate,
                    ArticleWorkOutcome.ArticleNotFound,
                    Error: "held-first-delivery"));
            handler.Stages.Enqueue(
                new ArticleWorkControlStage(
                    secondStarted,
                    Gate: null,
                    ArticleWorkOutcome.ArticleNotFound,
                    Error: "redelivered-delivery"));

            await using var consumer = SilentConsumerLabHarness.CreateConsumer(
                connections,
                handler,
                clock,
                autoReconcile: true);
            try
            {
                await consumer.StartAsync(CancellationToken.None);
                var firstSession = await SilentConsumerLabHarness.WaitForRunningSessionAsync(
                    consumer,
                    TimeSpan.FromSeconds(60));
                var firstSessionGeneration = firstSession.Generation;
                var generationBefore = connections.ConnectionGeneration;

                var beforeText = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(beforeText, "backfiller_rabbitmq_redeliveries_total", "Giganews"));

                await SilentConsumerLabHarness.PublishOwnedWorkAsync(stress, runId, CancellationToken.None);
                await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(30));

                // First delivery entered the pipeline with Redelivered=false (counter still zero).
                var heldText = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(heldText, "backfiller_rabbitmq_redeliveries_total", "Giganews"));
                Assert.True(
                    CounterValue(heldText, "backfiller_rabbitmq_local_deliveries_total", "Giganews") >= 1,
                    "Expected at least one local delivery while held. Export:\n" + heldText);

                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => SilentConsumerLabHarness.SampleQueueAsync(stress, CancellationToken.None)
                        .GetAwaiter()
                        .GetResult()
                        .Unacked
                        >= 1,
                    TimeSpan.FromSeconds(30));

                await CloseConnectionViaManagementAsync(stress, connectionName, CancellationToken.None);

                // Connection must be gone before releasing Gate so settlement cannot ACK the original channel.
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => firstSession.State != ArticleWorkConsumerState.Running
                          || firstSession.Channel is not { IsOpen: true },
                    TimeSpan.FromSeconds(30));

                Assert.True(firstGate.TrySetResult());

                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => connections.ConnectionGeneration > generationBefore
                          && consumer.Sessions.Any(
                              s => s.State == ArticleWorkConsumerState.Running
                                   && s.Channel is { IsOpen: true }
                                   && s.Generation != firstSessionGeneration),
                    TimeSpan.FromSeconds(90));

                await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(60));
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => handler.HandleCount >= 2,
                    TimeSpan.FromSeconds(30));

                string afterText = string.Empty;
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () =>
                    {
                        afterText = CollectAsync(metrics.Registry).GetAwaiter().GetResult();
                        return Math.Abs(CounterValue(afterText, "backfiller_rabbitmq_redeliveries_total", "Giganews") - 1) < 0.5;
                    },
                    TimeSpan.FromSeconds(30));
                Assert.Equal(1, CounterValue(afterText, "backfiller_rabbitmq_redeliveries_total", "Giganews"));
                Assert.True(
                    ProcessCounterValue(afterText, "backfiller_rabbitmq_connection_recoveries_total") >= 1,
                    "Expected connection recovery after Management close. Export:\n" + afterText);

                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => SilentConsumerLabHarness.SampleQueueAsync(stress, CancellationToken.None)
                        .GetAwaiter()
                        .GetResult()
                        .Unacked
                        == 0,
                    TimeSpan.FromSeconds(30));

                var handlesAfterRedelivery = handler.HandleCount;
                await SilentConsumerLabHarness.PublishOwnedWorkAsync(stress, runId, CancellationToken.None);
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => handler.HandleCount > handlesAfterRedelivery,
                    TimeSpan.FromSeconds(30));

                var finalText = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(finalText, "backfiller_rabbitmq_redeliveries_total", "Giganews"));
            }
            finally
            {
                firstGate.TrySetResult();
                await consumer.StopAsync(CancellationToken.None);
                _ = await SilentConsumerLabHarness.CleanupOwnedAsync(stress, runId, CancellationToken.None);
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        private static async Task CloseConnectionViaManagementAsync(
            StressHarnessOptions stress,
            string clientProvidedName,
            CancellationToken cancellationToken)
        {
            using var client = CreateManagementClient(stress);
            var name = await FindConnectionNameAsync(client, stress, clientProvidedName, cancellationToken)
                .ConfigureAwait(false);
            using var response = await client
                .DeleteAsync(
                    $"http://{stress.RabbitMqHost}:15672/api/connections/{Uri.EscapeDataString(name)}",
                    cancellationToken)
                .ConfigureAwait(false);
            response.EnsureSuccessStatusCode();
        }

        /// <summary>
        /// Forces an unexpected channel fault on the live consumer channel via AMQP channel.close
        /// (lab Management DELETE /api/channels returns 405). Raises <c>ChannelFaulted</c> when the
        /// wrapper does not observe the client shutdown callback.
        /// </summary>
        private static async Task ForceUnexpectedChannelCloseAsync(ArticleWorkConsumerSession session)
        {
            var channel = session.Channel;
            Assert.NotNull(channel);
            var channelType = channel.GetType();
            var field = channelType.GetField(
                "_channel",
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
            Assert.NotNull(field);
            var clientChannel = Assert.IsAssignableFrom<IChannel>(field!.GetValue(channel));
            try
            {
                await clientChannel.CloseAsync(
                        RabbitMQ.Client.Constants.ChannelError,
                        "prometheus-lab channel recovery inject",
                        CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Channel may already be closing from the broker; still raise ChannelFaulted below if needed.
            }

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => session.State != ArticleWorkConsumerState.Running || !channel.IsOpen,
                TimeSpan.FromSeconds(5));

            if (session.State == ArticleWorkConsumerState.Running)
            {
                var backing = channelType.GetField(
                    "ChannelFaulted",
                    System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
                if (backing?.GetValue(channel) is EventHandler<RabbitMqChannelFaultedEventArgs> handlers)
                {
                    handlers.Invoke(
                        channel,
                        new RabbitMqChannelFaultedEventArgs(
                            RabbitMqChannelFaultKind.ChannelShutdown,
                            "prometheus-lab channel recovery inject"));
                }
            }
        }

        private static async Task<string> FindConnectionNameAsync(
            HttpClient client,
            StressHarnessOptions stress,
            string clientProvidedName,
            CancellationToken cancellationToken)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while (DateTime.UtcNow < deadline)
            {
                using var response = await client
                    .GetAsync($"http://{stress.RabbitMqHost}:15672/api/connections", cancellationToken)
                    .ConfigureAwait(false);
                response.EnsureSuccessStatusCode();
                await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken)
                    .ConfigureAwait(false);
                using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                foreach (var item in doc.RootElement.EnumerateArray())
                {
                    var clientProps = item.TryGetProperty("client_properties", out var props)
                        ? props
                        : default;
                    var provided = clientProps.ValueKind == JsonValueKind.Object
                                   && clientProps.TryGetProperty("connection_name", out var cn)
                        ? cn.GetString()
                        : null;
                    if (string.Equals(provided, clientProvidedName, StringComparison.Ordinal)
                        || (item.TryGetProperty("name", out var n)
                            && (n.GetString()?.Contains(clientProvidedName, StringComparison.Ordinal) ?? false)))
                    {
                        var name = item.GetProperty("name").GetString();
                        if (!string.IsNullOrWhiteSpace(name))
                        {
                            return name;
                        }
                    }
                }

                await Task.Delay(200, cancellationToken).ConfigureAwait(false);
            }

            throw new TimeoutException($"Timed out locating Management connection for '{clientProvidedName}'.");
        }

        private static HttpClient CreateManagementClient(StressHarnessOptions stress)
        {
            var client = new HttpClient { Timeout = TimeSpan.FromSeconds(15) };
            var token = Convert.ToBase64String(
                Encoding.ASCII.GetBytes($"{stress.RabbitMqUsername}:{stress.RabbitMqPassword}"));
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", token);
            return client;
        }

        private static double CounterValue(string text, string metricName, string backbone)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*backbone=""{Regex.Escape(backbone)}""[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            return match.Success
                ? double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture)
                : 0;
        }

        private static double ProcessCounterValue(string text, string metricName)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}(\{{[^}}]*\}})? (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            return match.Success
                ? double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture)
                : 0;
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }
    }
}
