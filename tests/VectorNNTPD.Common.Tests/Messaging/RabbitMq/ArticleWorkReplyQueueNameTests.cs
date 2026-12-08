using System.Globalization;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.Common.Tests.Messaging.RabbitMq
{
    /// <summary>
    /// The Article Work reply queue name contract: Reader/Transit generation and BackFiller acceptance agree exactly.
    /// </summary>
    public sealed class ArticleWorkReplyQueueNameTests
    {
        /// <summary>
        /// <see cref="ArticleWorkReplyQueueName.Create"/> produces the same name as the Reader/Transit
        /// format it replaced, <c>nntpd.{ServerId:00}.{instance:N}.rpc</c> lower-cased.
        /// </summary>
        /// <param name="serverId">ServerId boundary.</param>
        [Theory]
        [InlineData(1)]
        [InlineData(9)]
        [InlineData(10)]
        [InlineData(99)]
        [InlineData(100)]
        [InlineData(255)]
        public void Create_matches_the_reader_transit_reply_queue_format(int serverId)
        {
            var instanceId = Guid.Parse("0F1E2D3C-4B5A-6978-8796-A5B4C3D2E1F0");

            var name = ArticleWorkReplyQueueName.Create(serverId, instanceId);

            var legacy = string.Create(CultureInfo.InvariantCulture, $"nntpd.{serverId:00}.{instanceId:N}.rpc")
                .Trim()
                .ToLowerInvariant();
            Assert.Equal(legacy, name);
            Assert.True(ArticleWorkReplyQueueName.IsValid(name));
        }

        /// <summary>A ServerId outside 1–255 cannot produce a reply queue name.</summary>
        /// <param name="serverId">Out-of-range ServerId.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        [InlineData(256)]
        public void Create_rejects_out_of_range_server_id(int serverId)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => ArticleWorkReplyQueueName.Create(serverId, Guid.NewGuid()));
        }

        /// <summary>Every in-range ServerId with a fresh instance id round-trips through validation.</summary>
        [Fact]
        public void Every_valid_server_id_round_trips()
        {
            for (var serverId = 1; serverId <= 255; serverId++)
            {
                Assert.True(ArticleWorkReplyQueueName.IsValid(ArticleWorkReplyQueueName.Create(serverId, Guid.NewGuid())));
            }
        }

        /// <summary>
        /// Names the generator cannot produce are rejected, including other queues in the shared vhost
        /// and near-misses that differ only by case, whitespace, ServerId formatting, or instance id shape.
        /// </summary>
        /// <param name="replyTo">Candidate ReplyTo.</param>
        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData(" ")]
        [InlineData("backfiller.giganews")]
        [InlineData("cache.requests")]
        [InlineData("amq.gen-JzTY20BRgKO-HjmUJj0wLg")]
        [InlineData("amq.rabbitmq.reply-to")]
        [InlineData("nntpd.01.0123456789abcdef0123456789abcdef.cache.lookup")]
        [InlineData("NNTPD.01.0123456789ABCDEF0123456789ABCDEF.RPC")]
        [InlineData(" nntpd.01.0123456789abcdef0123456789abcdef.rpc")]
        [InlineData("nntpd.01.0123456789abcdef0123456789abcdef.rpc\n")]
        [InlineData("nntpd.00.0123456789abcdef0123456789abcdef.rpc")]
        [InlineData("nntpd.256.0123456789abcdef0123456789abcdef.rpc")]
        [InlineData("nntpd.999.0123456789abcdef0123456789abcdef.rpc")]
        [InlineData("nntpd.1.0123456789abcdef0123456789abcdef.rpc")]
        [InlineData("nntpd.001.0123456789abcdef0123456789abcdef.rpc")]
        [InlineData("nntpd.+1.0123456789abcdef0123456789abcdef.rpc")]
        [InlineData("nntpd.01.0123456789abcdef0123456789abcde.rpc")]
        [InlineData("nntpd.01.0123456789abcdef0123456789abcdef0.rpc")]
        [InlineData("nntpd.01.01234567-89ab-cdef-0123-456789abcdef.rpc")]
        [InlineData("nntpd.rpc")]
        public void IsValid_rejects_names_the_generator_cannot_produce(string? replyTo)
        {
            Assert.False(ArticleWorkReplyQueueName.IsValid(replyTo));
        }
    }
}
