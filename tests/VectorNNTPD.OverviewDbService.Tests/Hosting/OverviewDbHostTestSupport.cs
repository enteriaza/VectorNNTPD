using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Hosting
{
    internal static class OverviewDbHostTestSupport
    {
        internal static string CreateDirectory()
        {
            var path = Path.Combine(Path.GetTempPath(), "overviewdb-host-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        internal static HostApplicationBuilder CreateBuilder(
            string dataDirectory,
            IDictionary<string, string?>? extra = null,
            FakeOverviewDbNntpDbConnectionFactory? nntpDb = null,
            FakeOverviewDbRabbitMqConnectionFactory? rabbitMq = null,
            bool includeNntpDbConnectionString = true,
            bool useInfrastructureFakes = true)
        {
            var logDirectory = Path.Combine(Path.GetTempPath(), "overviewdb-host-logs-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(logDirectory);

            var builder = OverviewDbHost.CreateApplicationBuilder([], default);
            var values = new Dictionary<string, string?>
            {
                ["OverviewDb:DataDirectory"] = dataDirectory,
                ["OverviewDb:Logging:File:LogDir"] = logDirectory,
            };
            values["OverviewDb:ServerId"] = "1";
            values["OverviewDb:QueryEndpoint"] = "127.0.0.1:" + AllocatePort().ToString(System.Globalization.CultureInfo.InvariantCulture);
            var locatorPort = AllocatePort().ToString(System.Globalization.CultureInfo.InvariantCulture);
            values["OverviewDb:LocatorListenAddress"] = "127.0.0.1";
            values["OverviewDb:LocatorListenPort"] = locatorPort;
            values["OverviewDb:LocatorAdvertisedAddress"] = "127.0.0.1";
            values["OverviewDb:LocatorAdvertisedPort"] = locatorPort;
            values["ConnectionStrings:NntpDB"] = includeNntpDbConnectionString
                ? FakeOverviewDbNntpDbConnectionFactory.ConnectionString
                : string.Empty;

            if (extra is not null)
            {
                foreach (var pair in extra)
                {
                    values[pair.Key] = pair.Value;
                }
            }

            builder.Configuration.AddInMemoryCollection(values);
            builder.Logging.SetMinimumLevel(LogLevel.Information);

            if (useInfrastructureFakes)
            {
                builder.Services.RemoveAll<INntpDbConnectionFactory>();
                builder.Services.AddSingleton<INntpDbConnectionFactory>(
                    nntpDb ?? new FakeOverviewDbNntpDbConnectionFactory());
                builder.Services.RemoveAll<IRabbitMqConnectionFactory>();
                builder.Services.AddSingleton<IRabbitMqConnectionFactory>(
                    rabbitMq ?? new FakeOverviewDbRabbitMqConnectionFactory());
                builder.Services.RemoveAll<IOverviewDbPlacementCatalogue>();
                builder.Services.AddSingleton<IOverviewDbPlacementCatalogue>(
                    new InMemoryOverviewDbPlacementCatalogue(localServerId: 1));
            }

            return builder;
        }

        internal static int AllocatePort()
        {
            var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
            listener.Start();
            var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }

        internal static IHost CreateHost(
            string dataDirectory,
            IDictionary<string, string?>? extra = null,
            FakeOverviewDbNntpDbConnectionFactory? nntpDb = null,
            FakeOverviewDbRabbitMqConnectionFactory? rabbitMq = null,
            bool includeNntpDbConnectionString = true,
            bool useInfrastructureFakes = true) =>
            CreateBuilder(
                dataDirectory,
                extra,
                nntpDb,
                rabbitMq,
                includeNntpDbConnectionString,
                useInfrastructureFakes).Build();
    }
}
