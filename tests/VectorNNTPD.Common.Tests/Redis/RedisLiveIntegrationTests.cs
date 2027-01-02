using System.Globalization;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Redis;

namespace VectorNNTPD.Common.Tests.Redis
{
    /// <summary>
    /// Opt-in live Redis coverage against the existing test Redis.
    /// Ordinary tests skip unless <c>VECTORNNTP_REDIS_INTEGRATION</c> is set.
    /// </summary>
    public sealed class RedisLiveIntegrationTests
    {
        /// <summary>Dedicated Redis endpoint for live tests (<c>host:port</c>).</summary>
        public const string EndpointEnvironmentVariable = "VECTORNNTP_REDIS_INTEGRATION";

        /// <summary>Live GET/SET with native TTL against the configured Redis.</summary>
        [RedisLiveIntegrationFact]
        public async Task LiveRedis_SetGet_AndNativeTtl()
        {
            var options = TryGetOptions() ?? throw new InvalidOperationException("Live Redis options were not configured.");
            var service = new RedisService(
                new StackExchangeRedisConnectionFactory(),
                Options.Create(options),
                NullLogger<RedisService>.Instance);
            var key = EncodingKey();
            try
            {
                await service.StartAsync(CancellationToken.None);
                await service.SetAsync(key, "live"u8.ToArray(), TimeSpan.FromSeconds(2));
                Assert.Equal("live"u8.ToArray(), await service.GetAsync(key));
                using var safety = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                byte[]? remaining;
                do
                {
                    remaining = await service.GetAsync(key, safety.Token);
                    if (remaining is null)
                    {
                        break;
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(50), safety.Token);
                }
                while (true);

                Assert.Null(remaining);
            }
            finally
            {
                try
                {
                    _ = await service.KeyDeleteAsync(key);
                }
                catch (Exception)
                {
                }

                await service.DisposeAsync();
            }
        }

        internal static RedisOptions? TryGetOptions()
        {
            var value = Environment.GetEnvironmentVariable(EndpointEnvironmentVariable);
            if (string.IsNullOrWhiteSpace(value))
            {
                return null;
            }

            var endpoint = value.Trim();
            var port = RedisOptions.DefaultPort;
            var host = endpoint;
            var separator = endpoint.LastIndexOf(':');
            if (separator > 0
                && separator < endpoint.Length - 1
                && int.TryParse(endpoint.AsSpan(separator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed)
                && parsed is > 0 and <= 65535)
            {
                host = endpoint[..separator];
                port = parsed;
            }

            return string.IsNullOrWhiteSpace(host) ? null : new RedisOptions { Host = [host], Port = port };
        }

        private static byte[] EncodingKey() =>
            System.Text.Encoding.ASCII.GetBytes("nntpd:test:common-redis:" + Guid.NewGuid().ToString("N"));
    }

    /// <summary>Skips unless <c>VECTORNNTP_REDIS_INTEGRATION</c> is set.</summary>
    public sealed class RedisLiveIntegrationFactAttribute : FactAttribute
    {
        /// <summary>Initializes the attribute and skips when the opt-in endpoint is absent.</summary>
        /// <param name="sourceFilePath">Caller file path supplied by xUnit.</param>
        /// <param name="sourceLineNumber">Caller line number supplied by xUnit.</param>
        public RedisLiveIntegrationFactAttribute(
            [System.Runtime.CompilerServices.CallerFilePath] string? sourceFilePath = null,
            [System.Runtime.CompilerServices.CallerLineNumber] int sourceLineNumber = -1)
            : base(sourceFilePath, sourceLineNumber)
        {
            if (RedisLiveIntegrationTests.TryGetOptions() is null)
            {
                Skip = "Set VECTORNNTP_REDIS_INTEGRATION=198.18.0.70:6379 to run live Common Redis tests.";
            }
        }
    }
}
