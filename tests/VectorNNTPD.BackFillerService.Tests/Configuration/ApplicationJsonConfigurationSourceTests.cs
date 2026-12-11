using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Configuration.EnvironmentVariables;
using Microsoft.Extensions.Configuration.Json;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.Configuration
{
    /// <summary>
    /// Verifies <see cref="ApplicationJsonConfiguration"/> replaces generic host JSON sources with entry-assembly file names.
    /// </summary>
    public sealed class ApplicationJsonConfigurationSourceTests
    {
        /// <summary>
        /// Committed JSON file names match production assembly naming; RabbitMQ JSON and legacy files are absent.
        /// </summary>
        [Fact]
        public void Production_assembly_names_the_configuration_files()
        {
            Assert.Equal("VectorNNTPD.Common", typeof(ApplicationJsonConfiguration).Assembly.GetName().Name);
            Assert.Null(typeof(BackFillerJsonFiles).Assembly.GetType(
                "VectorNNTPD.BackFillerService.Configuration.ApplicationJsonConfiguration"));

            var root = RepositoryFiles.Root();
            Assert.True(File.Exists(RelativePath.Under(root, "src", "VectorNNTPD.BackFillerService", "VectorNNTPD.BackFillerService.json")));
            Assert.False(File.Exists(RelativePath.Under(root, "src", "VectorNNTPD.BackFillerService", "VectorNNTPD.RabbitMQ.json")));
            Assert.False(File.Exists(RelativePath.Under(root, "src", "VectorNNTPD.BackFillerService", "VectorNNTP.RabbitMQ.json")));
            Assert.False(File.Exists(RelativePath.Under(root, "src", "VectorNNTPD.BackFillerService", "appsettings.json")));
            Assert.False(File.Exists(RelativePath.Under(root, "src", "VectorNNTPD.BackFillerService", "RabbitMq.json")));
        }

        /// <summary>
        /// After registration, only primary and environment JSON sources remain before environment variables.
        /// </summary>
        [Fact]
        public void Host_defaults_are_removed_and_entry_assembly_files_are_registered()
        {
            var builder = new ConfigurationBuilder();
            builder.AddJsonFile("appsettings.json", optional: false, reloadOnChange: false);
            builder.AddJsonFile("appsettings.Production.json", optional: true, reloadOnChange: true);
            builder.AddJsonFile("VectorNNTPD.BackFillerService.settings.json", optional: true, reloadOnChange: true);
            builder.AddEnvironmentVariables();

            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(builder, "Production");

            var primary = ApplicationJsonConfiguration.PrimaryJsonFileName();
            var environment = ApplicationJsonConfiguration.EnvironmentJsonFileName("Production");
            var files = FileSources(builder).ToArray();
            var actual = files.Select(static source => source.Path ?? string.Empty).ToArray();
            Assert.Equal(new[] { primary, environment }, actual);
            Assert.False(files[0].Optional);
            Assert.False(files[0].ReloadOnChange);
            Assert.True(files[1].Optional);
            Assert.True(files[1].ReloadOnChange);
            Assert.IsType<EnvironmentVariablesConfigurationSource>(builder.Sources[^1]);
        }

        /// <summary>
        /// When no JSON sources exist yet, entry-assembly files are added as optional with reload enabled.
        /// </summary>
        [Fact]
        public void Entry_assembly_files_are_added_when_the_host_registered_no_json_sources()
        {
            var builder = new ConfigurationBuilder();
            builder.AddEnvironmentVariables();

            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(builder, "Production");

            var files = FileSources(builder).ToArray();
            Assert.Equal(2, files.Length);
            Assert.All(files, static source => Assert.True(source.Optional));
            Assert.All(files, static source => Assert.True(source.ReloadOnChange));
            Assert.IsType<EnvironmentVariablesConfigurationSource>(builder.Sources[^1]);
        }

        /// <summary>
        /// Optional environment files may be absent without failing build. A present <c>RabbitMq.json</c> is not loaded.
        /// </summary>
        [Fact]
        public void Missing_optional_files_do_not_fail_configuration_build()
        {
            var directory = Directory.CreateTempSubdirectory("bf-json-missing-");
            try
            {
                File.WriteAllText(Path.Join(directory.FullName, "RabbitMq.json"), """{"RabbitMQ":{"Hosts":["198.18.0.9"]}}""");
                var builder = new ConfigurationBuilder();
                builder.SetBasePath(directory.FullName);
                builder.AddJsonFile("appsettings.json", optional: true, reloadOnChange: false);
                builder.AddJsonFile("appsettings.Production.json", optional: true, reloadOnChange: false);
                ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(builder, "Production");

                var paths = FileSources(builder).Select(static source => source.Path).ToArray();
                Assert.DoesNotContain("RabbitMq.json", paths);
                Assert.DoesNotContain("VectorNNTPD.RabbitMQ.json", paths);
                var configuration = builder.Build();
                Assert.Null(configuration["BackFiller:ServerId"]);
                Assert.Null(configuration["RabbitMQ:Hosts:0"]);
            }
            finally
            {
                directory.Delete(true);
            }
        }

        /// <summary>
        /// The primary BackFiller JSON file is required; build throws when it is missing from the base path.
        /// </summary>
        [Fact]
        public void Missing_required_primary_file_fails_configuration_build()
        {
            var directory = Directory.CreateTempSubdirectory("bf-json-required-");
            try
            {
                var builder = new ConfigurationBuilder();
                builder.SetBasePath(directory.FullName);
                builder.AddJsonFile("appsettings.json", optional: false, reloadOnChange: false);
                ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(builder, "Production");
                Assert.ThrowsAny<Exception>(() => builder.Build());
            }
            finally
            {
                directory.Delete(true);
            }
        }

        /// <summary>
        /// BackFiller primary JSON has no top-level broker RabbitMQ section (MySQL-exclusive),
        /// but retains Serilog <c>Logging:RabbitMQ</c> sink target settings.
        /// </summary>
        [Fact]
        public void Backfiller_primary_json_has_no_top_level_rabbitmq_section()
        {
            var root = RepositoryFiles.Root();
            var json = File.ReadAllText(
                RelativePath.Under(root, "src", "VectorNNTPD.BackFillerService", "VectorNNTPD.BackFillerService.json"));
            using var document = System.Text.Json.JsonDocument.Parse(json);
            Assert.False(document.RootElement.TryGetProperty(RabbitMqOptions.SectionName, out _));
            var loggingRabbit = document.RootElement.GetProperty("BackFiller").GetProperty("Logging").GetProperty("RabbitMQ");
            Assert.False(loggingRabbit.GetProperty("Enabled").GetBoolean());
            Assert.Equal("logs", loggingRabbit.GetProperty("Exchange").GetString());
            Assert.Equal("VectorNNTP", loggingRabbit.GetProperty("RoutingKey").GetString());
        }

        private static IEnumerable<JsonConfigurationSource> FileSources(IConfigurationBuilder builder) =>
            builder.Sources.OfType<JsonConfigurationSource>();
    }
}

