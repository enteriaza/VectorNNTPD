using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Hosting;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.Common.Tests.Hosting
{
    /// <summary>
    /// Locks shared NntpDB option names and the <see cref="NntpDbServiceCollectionExtensions"/> registration that copies <c>ConnectionStrings:NntpDB</c>.
    /// </summary>
    public sealed class NntpDbOptionsRegistrationTests
    {
        /// <summary>
        /// Asserts that the connection-string name is <c>NntpDB</c>, the options section is <c>NntpDb</c>, and the environment variable is <c>ConnectionStrings__NntpDB</c>.
        /// </summary>
        [Fact]
        public void Shared_options_use_the_existing_nntpdb_environment_variable()
        {
            Assert.Equal("NntpDB", NntpDbOptions.ConnectionStringName);
            Assert.Equal("NntpDb", NntpDbOptions.SectionName);
            Assert.Equal("ConnectionStrings__NntpDB", NntpDbOptions.ConnectionStringEnvironmentVariable);
        }

        /// <summary>
        /// Asserts that <c>AddNntpDbOptions</c> copies <c>ConnectionStrings:NntpDB</c> onto <see cref="NntpDbOptions.ConnectionString"/>, that the MySQL database name is <c>nntpdb</c>, and that <see cref="NntpDbOptionsValidator"/> accepts the value.
        /// </summary>
        [Fact]
        public void AddNntpDbOptions_copies_connection_strings_nntpdb()
        {
            const string connectionString =
                "Server=198.18.0.70;Port=3306;Database=nntpdb;User ID=nntpd;Pooling=true;MinimumPoolSize=2;MaximumPoolSize=32;ConnectionIdleTimeout=300;";
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    [$"ConnectionStrings:{NntpDbOptions.ConnectionStringName}"] = connectionString,
                })
                .Build();

            var services = new ServiceCollection();
            services.AddSingleton<IConfiguration>(configuration);
            services.AddNntpDbOptions();
            using var provider = services.BuildServiceProvider();

            var options = provider.GetRequiredService<IOptions<NntpDbOptions>>().Value;
            Assert.Equal(connectionString, options.ConnectionString);
            Assert.Equal("nntpdb", new MySqlConnector.MySqlConnectionStringBuilder(options.ConnectionString).Database);
            Assert.True(new NntpDbOptionsValidator().Validate(null, options).Succeeded);
        }

        /// <summary>
        /// Asserts that resolving <see cref="NntpDbOptions"/> without <c>ConnectionStrings:NntpDB</c> throws <see cref="OptionsValidationException"/> naming that key and not a password.
        /// </summary>
        [Fact]
        public void AddNntpDbOptions_does_not_fall_back_when_the_key_is_missing()
        {
            var configuration = new ConfigurationBuilder().AddInMemoryCollection().Build();
            var services = new ServiceCollection();
            services.AddSingleton<IConfiguration>(configuration);
            services.AddNntpDbOptions();
            using var provider = services.BuildServiceProvider();

            var ex = Assert.Throws<OptionsValidationException>(
                () => _ = provider.GetRequiredService<IOptions<NntpDbOptions>>().Value);
            Assert.Contains("ConnectionStrings:NntpDB", ex.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("Password", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>
        /// Asserts that <c>NntpDb:ConnectionString</c> and <c>NntpDb:StartupTimeout</c> bind from the <c>NntpDb</c>
        /// section, and that a section connection string takes precedence over <c>ConnectionStrings:NntpDB</c>.
        /// </summary>
        [Fact]
        public void AddNntpDbOptions_binds_the_nntpdb_section_before_the_connection_strings_fallback()
        {
            const string sectionValue = "Server=127.0.0.1;Database=section;User ID=nntpd";
            using var provider = BuildProvider(new Dictionary<string, string?>
            {
                ["NntpDb:ConnectionString"] = sectionValue,
                ["NntpDb:StartupTimeout"] = "00:00:42",
                [$"ConnectionStrings:{NntpDbOptions.ConnectionStringName}"] = "Server=127.0.0.1;Database=fallback;User ID=nntpd",
            });

            var options = provider.GetRequiredService<IOptions<NntpDbOptions>>().Value;

            Assert.Equal(sectionValue, options.ConnectionString);
            Assert.Equal(TimeSpan.FromSeconds(42), options.StartupTimeout);
        }

        /// <summary>Asserts that an absent <c>NntpDb:StartupTimeout</c> keeps the 15 second default.</summary>
        [Fact]
        public void AddNntpDbOptions_keeps_the_default_startup_timeout()
        {
            using var provider = BuildProvider(new Dictionary<string, string?>
            {
                [$"ConnectionStrings:{NntpDbOptions.ConnectionStringName}"] = "Server=127.0.0.1;Database=nntpdb;User ID=nntpd",
            });

            Assert.Equal(TimeSpan.FromSeconds(15), provider.GetRequiredService<IOptions<NntpDbOptions>>().Value.StartupTimeout);
        }

        /// <summary>
        /// Asserts that a bound non-positive <c>NntpDb:StartupTimeout</c> and a malformed connection string are
        /// rejected by <see cref="NntpDbOptionsValidator"/> through the registered options pipeline.
        /// </summary>
        /// <param name="key">Configuration key that carries the invalid value.</param>
        /// <param name="value">Invalid value.</param>
        /// <param name="expected">Text the validation failure must contain.</param>
        [Theory]
        [InlineData("NntpDb:StartupTimeout", "00:00:00", "StartupTimeout must be greater than zero.")]
        [InlineData("NntpDb:StartupTimeout", "-00:00:01", "StartupTimeout must be greater than zero.")]
        [InlineData("NntpDb:ConnectionString", "Server=127.0.0.1;NoSuchOption=1", "NntpDB connection string is malformed.")]
        public void AddNntpDbOptions_rejects_invalid_bound_values(string key, string value, string expected)
        {
            var values = new Dictionary<string, string?>
            {
                [$"ConnectionStrings:{NntpDbOptions.ConnectionStringName}"] = "Server=127.0.0.1;Database=nntpdb;User ID=nntpd",
                [key] = value,
            };
            using var provider = BuildProvider(values);

            var ex = Assert.Throws<OptionsValidationException>(
                () => _ = provider.GetRequiredService<IOptions<NntpDbOptions>>().Value);
            Assert.Contains(expected, ex.Message, StringComparison.Ordinal);
        }

        /// <summary>Asserts that a <c>NntpDb:StartupTimeout</c> the binder cannot convert fails resolution.</summary>
        [Fact]
        public void AddNntpDbOptions_rejects_an_unconvertible_startup_timeout()
        {
            using var provider = BuildProvider(new Dictionary<string, string?>
            {
                [$"ConnectionStrings:{NntpDbOptions.ConnectionStringName}"] = "Server=127.0.0.1;Database=nntpdb;User ID=nntpd",
                ["NntpDb:StartupTimeout"] = "not-a-timespan",
            });

            var ex = Assert.Throws<InvalidOperationException>(
                () => _ = provider.GetRequiredService<IOptions<NntpDbOptions>>().Value);
            Assert.Contains("NntpDb:StartupTimeout", ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Asserts that Common is compiled with the configuration binding source generator, so the
        /// <c>BindConfiguration</c> call in <see cref="NntpDbServiceCollectionExtensions"/> is intercepted by generated code
        /// rather than the reflection binder that Native AOT rejects (IL2026/IL3050).
        /// </summary>
        /// <remarks>
        /// JIT tests pass with either binder, so this is the only test-time signal for the Native AOT contract. A service's
        /// bare <c>dotnet publish -r linux-x64</c> compiles Common without a global <c>PublishAot</c>; the generator must
        /// not depend on that property.
        /// </remarks>
        [Fact]
        public void Common_binds_options_with_the_source_generated_binder()
        {
            Assert.Contains(
                typeof(NntpDbOptions).Assembly.GetTypes(),
                static type => type.Namespace == "Microsoft.Extensions.Configuration.Binder.SourceGeneration");
        }

        /// <summary>Builds a provider with <c>AddNntpDbOptions</c> over in-memory configuration.</summary>
        /// <param name="values">Configuration values.</param>
        /// <returns>The service provider. The caller disposes it.</returns>
        private static ServiceProvider BuildProvider(Dictionary<string, string?> values)
        {
            var configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();
            var services = new ServiceCollection();
            services.AddSingleton<IConfiguration>(configuration);
            services.AddNntpDbOptions();
            return services.BuildServiceProvider();
        }
    }
}
