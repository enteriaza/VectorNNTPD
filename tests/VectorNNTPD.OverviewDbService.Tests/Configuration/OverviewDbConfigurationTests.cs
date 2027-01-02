using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;

namespace VectorNNTPD.OverviewDbService.Tests.Configuration
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewDbConfigurationTests
    {
        [Fact]
        public void ProductionJson_PreservesStorageDefaults_AndUsesOverviewDbLogging()
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(FindProductionJson()));
            Assert.False(doc.RootElement.TryGetProperty("Serilog", out _));
            var section = doc.RootElement.GetProperty("OverviewDb");
            Assert.Equal(5, section.GetProperty("CommitIntervalMs").GetInt32());
            Assert.Equal(20000, section.GetProperty("MaxPendingRecords").GetInt32());
            Assert.Equal(64, section.GetProperty("MaxPendingBatches").GetInt32());
            Assert.Equal(67108864, section.GetProperty("MaxPendingBytes").GetInt32());
            Assert.Equal(268435456, section.GetProperty("MaxSegmentBytes").GetInt32());
            Assert.Equal("overviewdb", section.GetProperty("DataDirectory").GetString());
            Assert.Equal("127.0.0.1:11990", section.GetProperty("QueryEndpoint").GetString());
            Assert.Equal(0, section.GetProperty("MembershipAllowedSources").GetArrayLength());
            Assert.Equal("127.0.0.1", section.GetProperty("LocatorListenAddress").GetString());
            Assert.Equal(11991, section.GetProperty("LocatorListenPort").GetInt32());
            Assert.Equal("127.0.0.1", section.GetProperty("LocatorAdvertisedAddress").GetString());
            Assert.Equal(11991, section.GetProperty("LocatorAdvertisedPort").GetInt32());
            Assert.Equal(0, section.GetProperty("LocatorAllowedSources").GetArrayLength());
            var logging = section.GetProperty("Logging");
            Assert.Equal("Information", logging.GetProperty("LogLevel").GetString());
            Assert.False(logging.GetProperty("RabbitMQ").GetProperty("Enabled").GetBoolean());
            Assert.False(doc.RootElement.TryGetProperty("RabbitMQ", out _));
            Assert.False(section.TryGetProperty("RabbitMQ", out _));
        }

        [Fact]
        public void WildcardQueryEndpoint_FailsValidation()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var error = Assert.Throws<OptionsValidationException>(
                    () => OverviewDbHostTestSupport.CreateHost(
                        directory,
                        new Dictionary<string, string?> { ["OverviewDb:QueryEndpoint"] = "0.0.0.0:11990" }));
                Assert.Contains("QueryEndpoint", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void NonLoopbackQueryEndpoint_RequiresAllowedSources()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var error = Assert.Throws<OptionsValidationException>(
                    () => OverviewDbHostTestSupport.CreateHost(
                        directory,
                        new Dictionary<string, string?> { ["OverviewDb:QueryEndpoint"] = "192.0.2.10:11990" }));
                Assert.Contains("MembershipAllowedSources", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void NonLoopbackListen_RejectsLoopbackAdvertisedAddress()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var error = Assert.Throws<OptionsValidationException>(
                    () => OverviewDbHostTestSupport.CreateHost(
                        directory,
                        new Dictionary<string, string?>
                        {
                            ["OverviewDb:LocatorListenAddress"] = "192.0.2.10",
                            ["OverviewDb:LocatorAdvertisedAddress"] = "127.0.0.1",
                            ["OverviewDb:LocatorAllowedSources:0"] = "192.0.2.11",
                        }));
                Assert.Contains("LocatorAdvertisedAddress", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void NonLoopbackAdvertisedAddress_RequiresLocatorAllowedSources()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var error = Assert.Throws<OptionsValidationException>(
                    () => OverviewDbHostTestSupport.CreateHost(
                        directory,
                        new Dictionary<string, string?>
                        {
                            ["OverviewDb:LocatorListenAddress"] = "192.0.2.10",
                            ["OverviewDb:LocatorAdvertisedAddress"] = "192.0.2.10",
                        }));
                Assert.Contains("LocatorAllowedSources", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void WildcardAdvertisedAddress_FailsValidation()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var error = Assert.Throws<OptionsValidationException>(
                    () => OverviewDbHostTestSupport.CreateHost(
                        directory,
                        new Dictionary<string, string?> { ["OverviewDb:LocatorAdvertisedAddress"] = "0.0.0.0" }));
                Assert.Contains("LocatorAdvertisedAddress", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void MissingQueryEndpoint_FailsValidation()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var error = Assert.Throws<OptionsValidationException>(
                    () => OverviewDbHostTestSupport.CreateHost(
                        directory,
                        new Dictionary<string, string?> { ["OverviewDb:QueryEndpoint"] = "" }));
                Assert.Contains("QueryEndpoint", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void MissingServerId_FailsValidation()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var error = Assert.Throws<OptionsValidationException>(
                    () => OverviewDbHostTestSupport.CreateHost(
                        directory,
                        new Dictionary<string, string?> { ["OverviewDb:ServerId"] = "" }));
                Assert.Contains("ServerId", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void BoundOptions_KeepStorageDefaults()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory);
                var options = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value;
                Assert.Equal(5, options.CommitIntervalMs);
                Assert.Equal(20000, options.MaxPendingRecords);
                Assert.Equal(64, options.MaxPendingBatches);
                Assert.Equal(64 * 1024 * 1024, options.MaxPendingBytes);
                Assert.Equal(256L * 1024 * 1024, options.MaxSegmentBytes);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void EnvironmentVariableOverride_BindsStorageKey()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    new Dictionary<string, string?> { ["OverviewDb:MaxPendingRecords"] = "32" });
                var options = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value;
                Assert.Equal(32, options.MaxPendingRecords);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void EntryAssemblyJsonFiles_ReplaceAppsettings()
        {
            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                ContentRootPath = AppContext.BaseDirectory,
            });
            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(
                builder.Configuration,
                builder.Environment.EnvironmentName);

            var names = OverviewDbConfigurationBootstrap.ListJsonConfigurationFileNames(builder.Configuration);
            Assert.Contains(ApplicationJsonConfiguration.PrimaryJsonFileName(), names);
            Assert.DoesNotContain("appsettings.json", names);
        }

        [Fact]
        public void EnvironmentJsonOverlay_OverridesPrimaryStorageKey()
        {
            var root = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var environmentName = "Development";
                File.WriteAllText(
                    Path.Combine(root, ApplicationJsonConfiguration.PrimaryJsonFileName()),
                    """{ "OverviewDb": { "MaxPendingRecords": 20000 } }""");
                File.WriteAllText(
                    Path.Combine(root, ApplicationJsonConfiguration.EnvironmentJsonFileName(environmentName)),
                    """{ "OverviewDb": { "MaxPendingRecords": 48 } }""");

                var configuration = new ConfigurationBuilder()
                    .SetBasePath(root)
                    .AddJsonFile(ApplicationJsonConfiguration.PrimaryJsonFileName(), optional: false)
                    .AddJsonFile(ApplicationJsonConfiguration.EnvironmentJsonFileName(environmentName), optional: true)
                    .Build();

                Assert.Equal("48", configuration["OverviewDb:MaxPendingRecords"]);
            }
            finally
            {
                Directory.Delete(root, recursive: true);
            }
        }

        private static string FindProductionJson()
        {
            var besideHost = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.json");
            if (File.Exists(besideHost))
            {
                return besideHost;
            }

            throw new FileNotFoundException("VectorNNTPD.OverviewDbService.json was not copied to the test output.");
        }
    }
}
