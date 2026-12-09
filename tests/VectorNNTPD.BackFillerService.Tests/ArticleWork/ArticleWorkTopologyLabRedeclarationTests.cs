using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork
{
    /// <summary>
    /// Opt-in lab verification that application queue arguments redeclare existing provider queues without PRECONDITION_FAILED.
    /// </summary>
    /// <remarks>
    /// Disabled unless <c>VECTORNNTPD_ARTICLE_WORK_TOPOLOGY_LAB=1</c>. Does not purge, delete, or rewrite queue policy;
    /// it only redeclares with <see cref="BackFillerArticleWorkTopology.BuildQueueArguments"/>.
    /// Production hosts never bind RabbitMQ from JSON/env/CLI; this probe reads explicit lab harness
    /// variables only when the master gate is enabled.
    /// </remarks>
    public sealed class ArticleWorkTopologyLabRedeclarationTests
    {
        /// <summary>Master gate. Must be <c>1</c>; any other value keeps this test a no-op.</summary>
        internal const string EnableEnvironmentVariable = "VECTORNNTPD_ARTICLE_WORK_TOPOLOGY_LAB";

        /// <summary>
        /// Redeclares <c>backfiller.eweka</c> and <c>backfiller.giganews</c> using runtime-projected application arguments.
        /// </summary>
        [Fact]
        public async Task Lab_redeclares_existing_provider_queues_using_application_arguments()
        {
            if (!IsEnabled())
            {
                return;
            }

            var username = RequireEnv("VECTOR__RABBITMQ__USERNAME");
            var password = RequireEnv("VECTOR__RABBITMQ__PASSWORD");
            var rabbit = CreateLabRabbitMqOptions(username, password);

            Assert.NotNull(rabbit.Hosts);
            Assert.True(
                rabbit.Hosts.Length >= 2,
                "Lab redeclaration requires multi-host quorum topology (VECTOR__RABBITMQ__HOSTS CSV).");
            Assert.False(string.IsNullOrWhiteSpace(rabbit.Management?.BaseUrl));

            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb(),
                BackFillerTestOptions.CreateValidAcme(),
                rabbit);

            var intended = BackFillerArticleWorkTopology.BuildQueueArguments(runtime.RabbitMq);
            Assert.Equal(BackFillerArticleWorkTopology.QuorumQueueType, intended[BackFillerArticleWorkTopology.QueueTypeArgumentName]);
            Assert.Equal((long)rabbit.Hosts.Length, intended[BackFillerArticleWorkTopology.QuorumInitialGroupSizeArgumentName]);
            Assert.Equal(5L, intended[BackFillerArticleWorkTopology.DeliveryLimitArgumentName]);
            Assert.Equal(10000L, intended[BackFillerArticleWorkTopology.MaxLengthArgumentName]);
            Assert.Equal(60000L, intended[BackFillerArticleWorkTopology.MessageTtlArgumentName]);
            Assert.All(
                new[]
                {
                    BackFillerArticleWorkTopology.QuorumInitialGroupSizeArgumentName,
                    BackFillerArticleWorkTopology.DeliveryLimitArgumentName,
                    BackFillerArticleWorkTopology.MaxLengthArgumentName,
                    BackFillerArticleWorkTopology.MessageTtlArgumentName,
                },
                name => Assert.IsType<long>(intended[name]));

            using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
            var token = Convert.ToBase64String(Encoding.ASCII.GetBytes($"{username}:{password}"));
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", token);

            foreach (var queueName in new[] { "backfiller.eweka", "backfiller.giganews" })
            {
                var managementUri = $"{rabbit.Management.BaseUrl!.TrimEnd('/')}/api/queues/%2F/{Uri.EscapeDataString(queueName)}";
                using var response = await http.GetAsync(managementUri);
                response.EnsureSuccessStatusCode();
                await using var stream = await response.Content.ReadAsStreamAsync();
                using var document = await JsonDocument.ParseAsync(stream);
                var arguments = document.RootElement.GetProperty("arguments");
                Assert.Equal("quorum", arguments.GetProperty("x-queue-type").GetString());
                Assert.Equal(rabbit.Hosts.Length, arguments.GetProperty("x-quorum-initial-group-size").GetInt32());
                Assert.Equal(5, arguments.GetProperty("x-delivery-limit").GetInt32());
                Assert.Equal(10000, arguments.GetProperty("x-max-length").GetInt32());
                Assert.Equal(60000, arguments.GetProperty("x-message-ttl").GetInt32());

                var factory = new ConnectionFactory
                {
                    HostName = rabbit.Hosts[0],
                    Port = rabbit.Port ?? 5672,
                    UserName = username,
                    Password = password,
                    VirtualHost = rabbit.VirtualHost ?? "/",
                    RequestedHeartbeat = TimeSpan.FromSeconds(30),
                };
                await using var connection = await factory.CreateConnectionAsync(
                    $"vectornntp-topology-lab-{queueName}");
                await using var channel = await connection.CreateChannelAsync();
                var declare = await channel.QueueDeclareAsync(
                    queue: queueName,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: intended,
                    cancellationToken: CancellationToken.None);
                Assert.Equal(queueName, declare.QueueName);
            }
        }

        /// <summary>Returns whether the lab redeclaration probe should execute.</summary>
        private static bool IsEnabled() =>
            string.Equals(
                Environment.GetEnvironmentVariable(EnableEnvironmentVariable),
                "1",
                StringComparison.Ordinal);

        /// <summary>
        /// Builds lab options from explicit harness variables plus MySQL workload placeholders.
        /// </summary>
        /// <param name="username">Broker username from the lab harness.</param>
        /// <param name="password">Broker password from the lab harness.</param>
        /// <returns>Options equivalent to a MySQL-published snapshot for the lab broker.</returns>
        private static RabbitMqOptions CreateLabRabbitMqOptions(string username, string password)
        {
            var hostsCsv = RequireEnv("VECTOR__RABBITMQ__HOSTS");
            var managementBaseUrl = RequireEnv("VECTOR__RABBITMQ__MANAGEMENT_BASEURL");
            var options = new RabbitMqOptions();
            var connectivity = NntpSharedRabbitMqConnectivity.Placeholder with
            {
                HostsCsv = hostsCsv,
                ManagementBaseUrl = managementBaseUrl,
            };
            connectivity.CopyTo(options, username, password);
            NntpSharedRabbitMqWorkload.Placeholder.CopyTo(options);
            return options;
        }

        /// <summary>Reads a required environment variable or throws without echoing the value.</summary>
        /// <param name="name">Environment variable name.</param>
        /// <returns>Non-empty trimmed value.</returns>
        private static string RequireEnv(string name)
        {
            var value = Environment.GetEnvironmentVariable(name);
            if (string.IsNullOrWhiteSpace(value))
            {
                throw new InvalidOperationException($"{name} is required when {EnableEnvironmentVariable}=1.");
            }

            return value.Trim();
        }
    }
}
