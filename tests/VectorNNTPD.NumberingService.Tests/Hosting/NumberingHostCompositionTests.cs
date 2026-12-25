using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Heartbeat;
using VectorNNTPD.NumberingService.Hosting;

namespace VectorNNTPD.NumberingService.Tests.Hosting
{
    /// <summary>Generic Host composition for NumberingService without starting the process.</summary>
    public sealed class NumberingHostCompositionTests
    {
        /// <summary>
        /// The production host builder registers the hybrid catalogue, <see cref="NumberingRuntime"/>,
        /// and <see cref="NumberingHeartbeatService"/> as application services.
        /// </summary>
        [Fact]
        public void GenericHost_ConstructsApplicationServicesIncludingMySqlCatalogue()
        {
            var dataDirectory = Path.Combine(Path.GetTempPath(), "vnntp-numbering-host-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dataDirectory);
            try
            {
                var json = FindNumberingJson();

                var builder = Host.CreateApplicationBuilder();
                builder.Configuration.AddJsonFile(json, optional: false, reloadOnChange: false);
                builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["Numbering:DataDirectory"] = dataDirectory,
                });
                builder.AddNumberingHosting(simulatorOnly: false);
                using var host = builder.Build();

                var catalogue = host.Services.GetRequiredService<INumberingCatalogue>();
                Assert.IsType<NumberingCatalogue>(catalogue);

                var applicationServices = host.Services.GetServices<IApplicationService>().ToArray();
                Assert.Contains(applicationServices, static service => service is NumberingRuntime);
                Assert.Contains(applicationServices, static service => service is NumberingHeartbeatService);

                var connectionName = host.Services.GetRequiredService<IRabbitMqConnectionNameProvider>().GetConnectionName();
                Assert.EndsWith(":" + Environment.MachineName, connectionName);
                Assert.Contains(':', connectionName);

                var identities = host.Services.GetRequiredService<MembershipIndex>();
                Assert.True(identities.BloomComplete);
                Assert.Equal(536_870_912, identities.Bloom.MemoryBytes);
            }
            finally
            {
                if (Directory.Exists(dataDirectory))
                {
                    Directory.Delete(dataDirectory, recursive: true);
                }
            }
        }

        /// <summary>Walks parents of the test output directory until the service JSON file is found.</summary>
        /// <returns>Absolute path of <c>VectorNNTPD.NumberingService.json</c>.</returns>
        /// <exception cref="FileNotFoundException">The JSON file was not found above the test output directory.</exception>
        private static string FindNumberingJson()
        {
            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            while (directory is not null)
            {
                var candidate = Path.Combine(
                    directory.FullName,
                    "src",
                    "VectorNNTPD.NumberingService",
                    "VectorNNTPD.NumberingService.json");
                if (File.Exists(candidate))
                {
                    return candidate;
                }

                directory = directory.Parent;
            }

            throw new FileNotFoundException("VectorNNTPD.NumberingService.json was not found from the test output directory.");
        }
    }
}
