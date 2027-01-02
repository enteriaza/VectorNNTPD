using Microsoft.Extensions.Configuration;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.Common.Tests.Redis
{
    /// <summary>Locks Redis options defaults and startup validation.</summary>
    public sealed class RedisOptionsValidatorTests
    {
        /// <summary>Default Redis TCP port is 6379.</summary>
        [Fact]
        public void DefaultPort_Is6379()
        {
            Assert.Equal(6379, RedisOptions.DefaultPort);
            Assert.Equal(6379, new RedisOptions().Port);
        }

        /// <summary>The top-level Redis section binds host and port.</summary>
        [Fact]
        public void Bind_ReadsHostAndPort()
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["Redis:Host:0"] = "198.18.0.70",
                    ["Redis:Port"] = "6379",
                })
                .Build();
            var options = new RedisOptions();
            configuration.GetSection(RedisOptions.SectionName).Bind(options);
            Assert.Equal(["198.18.0.70"], options.Host);
            Assert.Equal(6379, options.Port);
        }

        /// <summary>Missing hosts fail validation.</summary>
        [Fact]
        public void Validate_RequiresAtLeastOneHost()
        {
            var result = new RedisOptionsValidator().Validate(null, new RedisOptions());
            Assert.True(result.Failed);
        }

        /// <summary>Whitespace hosts fail validation.</summary>
        [Fact]
        public void Validate_RejectsBlankHost()
        {
            var result = new RedisOptionsValidator().Validate(null, new RedisOptions { Host = [" "] });
            Assert.True(result.Failed);
        }
    }
}
