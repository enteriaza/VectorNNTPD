using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.NumberingService.Configuration;

namespace VectorNNTPD.NumberingService.Tests.Configuration
{
    /// <summary>
    /// Process-environment RabbitMQ override tests. Serialized because they mutate
    /// <c>VECTORNNTP_NUMBERING_RABBITMQ_*</c> variables.
    /// </summary>
    [Collection("NumberingEnvironment")]
    public sealed class NumberingRabbitMqEnvironmentTests
    {
        /// <summary>An unset host leaves the MySQL-derived options instance unchanged.</summary>
        [Fact]
        public void UnsetHost_LeavesMysqlOptionsUnchanged()
        {
            using var restore = new EnvironmentRestore();
            restore.ClearOverride();
            var mysql = CreateMysqlOptions();
            var applied = NumberingRabbitMqEnvironment.ApplyOverride(mysql);
            Assert.Same(mysql, applied);
            Assert.False(NumberingRabbitMqEnvironment.TryRead(out _));
        }

        /// <summary>
        /// A complete override replaces host, port, TLS, virtual host, credentials, and Management URL,
        /// and keeps unrelated workload fields such as requested heartbeat.
        /// </summary>
        [Fact]
        public void CompleteOverride_ReplacesConnectivityAndKeepsWorkload()
        {
            using var restore = new EnvironmentRestore();
            restore.SetCompleteOverride();
            var mysql = CreateMysqlOptions();
            var applied = NumberingRabbitMqEnvironment.ApplyOverride(mysql);
            Assert.NotSame(mysql, applied);
            Assert.Equal(["127.0.0.1"], applied.Hosts ?? []);
            Assert.Equal(5673, applied.Port);
            Assert.Equal(false, applied.EnableSsl);
            Assert.Equal("numbering", applied.VirtualHost);
            Assert.Equal("numbering", applied.Username);
            Assert.Equal("secret", applied.Password);
            Assert.Equal("http://127.0.0.1:15680", applied.Management.BaseUrl);
            Assert.Equal(mysql.RequestedHeartbeatSeconds, applied.RequestedHeartbeatSeconds);
        }

        /// <summary>A host without the required password fails closed with the missing variable name.</summary>
        [Fact]
        public void HostWithoutPassword_FailsClosed()
        {
            using var restore = new EnvironmentRestore();
            restore.SetCompleteOverride();
            Environment.SetEnvironmentVariable(NumberingRabbitMqEnvironment.PasswordVariable, null);
            var error = Assert.Throws<InvalidOperationException>(() => NumberingRabbitMqEnvironment.ApplyOverride(CreateMysqlOptions()));
            Assert.Contains(NumberingRabbitMqEnvironment.PasswordVariable, error.Message, StringComparison.Ordinal);
        }

        /// <summary>Builds a MySQL-derived RabbitMQ options snapshot used as the override baseline.</summary>
        /// <returns>Complete RabbitMQ options that the override may clone.</returns>
        private static RabbitMqOptions CreateMysqlOptions() =>
            new()
            {
                Hosts = ["198.18.0.3"],
                Port = 5672,
                EnableSsl = false,
                VirtualHost = "/",
                Username = "shared",
                Password = "shared-secret",
                RequestedHeartbeatSeconds = 30,
                Management = { BaseUrl = "http://198.18.0.3:15672" },
            };

        /// <summary>
        /// Captures and restores the dedicated NumberingService RabbitMQ environment variables.
        /// </summary>
        private sealed class EnvironmentRestore : IDisposable
        {
            /// <summary>Previous values of every dedicated-broker variable, including unset entries.</summary>
            private readonly Dictionary<string, string?> _previous = new(StringComparer.Ordinal)
            {
                [NumberingRabbitMqEnvironment.HostVariable] = Environment.GetEnvironmentVariable(NumberingRabbitMqEnvironment.HostVariable),
                [NumberingRabbitMqEnvironment.PortVariable] = Environment.GetEnvironmentVariable(NumberingRabbitMqEnvironment.PortVariable),
                [NumberingRabbitMqEnvironment.VirtualHostVariable] = Environment.GetEnvironmentVariable(NumberingRabbitMqEnvironment.VirtualHostVariable),
                [NumberingRabbitMqEnvironment.UsernameVariable] = Environment.GetEnvironmentVariable(NumberingRabbitMqEnvironment.UsernameVariable),
                [NumberingRabbitMqEnvironment.PasswordVariable] = Environment.GetEnvironmentVariable(NumberingRabbitMqEnvironment.PasswordVariable),
                [NumberingRabbitMqEnvironment.ManagementVariable] = Environment.GetEnvironmentVariable(NumberingRabbitMqEnvironment.ManagementVariable),
            };

            /// <summary>Clears every dedicated-broker variable so MySQL settings remain authoritative.</summary>
            internal void ClearOverride()
            {
                foreach (var name in _previous.Keys)
                {
                    Environment.SetEnvironmentVariable(name, null);
                }
            }

            /// <summary>Sets a complete dedicated-broker override, including the optional Management URL.</summary>
            internal void SetCompleteOverride()
            {
                Environment.SetEnvironmentVariable(NumberingRabbitMqEnvironment.HostVariable, "127.0.0.1");
                Environment.SetEnvironmentVariable(NumberingRabbitMqEnvironment.PortVariable, "5673");
                Environment.SetEnvironmentVariable(NumberingRabbitMqEnvironment.VirtualHostVariable, "numbering");
                Environment.SetEnvironmentVariable(NumberingRabbitMqEnvironment.UsernameVariable, "numbering");
                Environment.SetEnvironmentVariable(NumberingRabbitMqEnvironment.PasswordVariable, "secret");
                Environment.SetEnvironmentVariable(NumberingRabbitMqEnvironment.ManagementVariable, "http://127.0.0.1:15680");
            }

            /// <inheritdoc />
            public void Dispose()
            {
                foreach (var pair in _previous)
                {
                    Environment.SetEnvironmentVariable(pair.Key, pair.Value);
                }
            }
        }
    }

    /// <summary>Serializes process-environment override tests.</summary>
    [CollectionDefinition("NumberingEnvironment", DisableParallelization = true)]
    public sealed class NumberingEnvironmentCollection
    {
    }
}
