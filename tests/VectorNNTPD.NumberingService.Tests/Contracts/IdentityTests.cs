using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Tests.Contracts
{
    /// <summary>Numbering identity hash and layout contracts.</summary>
    public sealed class IdentityTests
    {
        /// <summary>The Message-ID hash equals CanonicalV1 <see cref="ArticleId"/> for the same octets.</summary>
        [Fact]
        public void MessageIdHash_EqualsArticleId()
        {
            var messageId = "<identity@example.test>"u8;
            Span<byte> hash = stackalloc byte[32];
            NumberingIdentity.HashMessageId(messageId, hash);
            Span<byte> articleId = stackalloc byte[32];
            ArticleId.FromMessageId(messageId).CopyTo(articleId);
            Assert.True(hash.SequenceEqual(articleId));
        }

        /// <summary>Group hashing is domain-separated from Message-ID hashing for the same octets.</summary>
        [Fact]
        public void GroupHash_IsDomainSeparatedFromMessageIdHash()
        {
            Span<byte> groupHash = stackalloc byte[32];
            Span<byte> messageHash = stackalloc byte[32];
            NumberingIdentity.HashGroup("alt.test"u8, groupHash);
            NumberingIdentity.HashMessageId("alt.test"u8, messageHash);
            Assert.False(groupHash.SequenceEqual(messageHash));
        }

        /// <summary>The 64-byte identity is group hash followed by Message-ID hash.</summary>
        [Fact]
        public void Identity_IsGroupHashThenMessageIdHash()
        {
            Span<byte> groupHash = stackalloc byte[32];
            Span<byte> messageHash = stackalloc byte[32];
            Span<byte> identity = stackalloc byte[64];
            groupHash.Fill(1);
            messageHash.Fill(2);
            NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
            Assert.True(identity[..32].SequenceEqual(groupHash));
            Assert.True(identity[32..].SequenceEqual(messageHash));
        }
    }
}
