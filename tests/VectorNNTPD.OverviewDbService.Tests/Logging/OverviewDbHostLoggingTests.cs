using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Console;
using Microsoft.Extensions.Logging.Debug;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;

namespace VectorNNTPD.OverviewDbService.Tests.Logging
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewDbHostLoggingTests
    {
        [Fact]
        public void ConfigureOverviewDbLogging_RegistersExclusiveSerilogFactory()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory);
                var factories = host.Services.GetServices<ILoggerFactory>().ToArray();
                Assert.Single(factories);
                Assert.Equal("SerilogLoggerFactory", factories[0].GetType().Name);
                Assert.Empty(host.Services.GetServices<ILoggerProvider>());
                Assert.DoesNotContain(host.Services.GetLoggerProviders(), static p => p is ConsoleLoggerProvider);
                Assert.DoesNotContain(host.Services.GetLoggerProviders(), static p => p is DebugLoggerProvider);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void InvalidLoggingRetention_FailsHostBuild()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var builder = OverviewDbHostTestSupport.CreateBuilder(
                    directory,
                    new Dictionary<string, string?> { ["OverviewDb:Logging:LogRetentionDays"] = "0" });
                var error = Assert.Throws<InvalidOperationException>(() => builder.Build());
                Assert.Contains("LogRetentionDays", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }
}
