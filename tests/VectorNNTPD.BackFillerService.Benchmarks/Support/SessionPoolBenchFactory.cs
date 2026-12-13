using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Benchmarks.Support
{
    /// <summary>Minimal session-pool construction for the NNTP allocation baseline bench.</summary>
    internal static class SessionPoolBenchFactory
    {
        /// <summary>Queues ready servers that accept AUTHINFO and answer other commands with 430.</summary>
        internal static void EnqueueReadyServers(ScriptedNntpTransportFactory factory, int count)
        {
            for (var i = 0; i < count; i++)
            {
                var server = new ScriptedNntpServer();
                server.Respond(static command =>
                    command.StartsWith("AUTHINFO", StringComparison.OrdinalIgnoreCase)
                        ? "281 authentication accepted\r\n"
                        : "430 missing\r\n");
                factory.Enqueue(server);
            }
        }

        /// <summary>Constructs an <see cref="NntpSessionPool"/> wired to a scripted factory with short test timeouts.</summary>
        internal static NntpSessionPool CreatePool(ScriptedNntpTransportFactory factory, int max)
        {
            return new NntpSessionPool(
                new BackFillerProviderDefinition(
                    "Giganews",
                    "127.0.0.1",
                    119,
                    false,
                    null,
                    null,
                    0,
                    max),
                NntpSessionOptions.Default with
                {
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    CommandTimeout = TimeSpan.FromSeconds(2),
                    ReceiveTimeout = TimeSpan.FromSeconds(2),
                },
                factory,
                NullLogger.Instance,
                new ProviderSessionEstablishmentGate(1024),
                shutdownGrace: TimeSpan.FromSeconds(2));
        }
    }
}
