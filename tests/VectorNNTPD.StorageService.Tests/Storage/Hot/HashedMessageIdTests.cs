using Blake3;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot
{
    public sealed class HashedMessageIdTests
    {
        private static readonly byte[] ExampleId = "<id@example>"u8.ToArray();

        [Fact]
        public void FromMessageId_MatchesBlake3AndArticleId()
        {
            var hashed = HashedMessageId.FromMessageId(ExampleId);
            var article = ArticleId.FromMessageId(ExampleId);
            Span<byte> hashedBytes = stackalloc byte[HashedMessageId.Length];
            Span<byte> articleBytes = stackalloc byte[ArticleId.Length];
            hashed.CopyTo(hashedBytes);
            article.CopyTo(articleBytes);
            Assert.True(hashedBytes.SequenceEqual(articleBytes));
            Assert.True(hashedBytes.SequenceEqual(Hasher.Hash(ExampleId).AsSpan()));
        }

        [Fact]
        public void FromMessageId_IncludesAngleBrackets_NoNormalization()
        {
            var withBrackets = HashedMessageId.FromMessageId("<Id@Example>"u8);
            var folded = HashedMessageId.FromMessageId("<id@example>"u8);
            var padded = HashedMessageId.FromMessageId(" <id@example> "u8);
            Assert.NotEqual(withBrackets, folded);
            Assert.NotEqual(folded, padded);
        }

        [Fact]
        public void Hex_RoundTrip_IsLowercase64()
        {
            var id = HashedMessageId.FromMessageId(ExampleId);
            var hex = id.ToLowerHexString();
            Assert.Equal(HashedMessageId.HexLength, hex.Length);
            Assert.Equal(hex, hex.ToLowerInvariant());
            Assert.True(HashedMessageId.TryParse(hex, out var parsed));
            Assert.Equal(id, parsed);
        }

        [Fact]
        public void TryParse_RejectsUppercaseAndWrongLength()
        {
            var id = HashedMessageId.FromMessageId(ExampleId);
            var upper = id.ToLowerHexString().ToUpperInvariant();
            Assert.False(HashedMessageId.TryParse(upper, out _));
            Assert.False(HashedMessageId.TryParse("abcd", out _));
        }

        [Fact]
        public void Equality_AndHashCode_AreStable()
        {
            var a = HashedMessageId.FromMessageId(ExampleId);
            var b = HashedMessageId.FromMessageId("<id@example>"u8);
            Assert.Equal(a, b);
            Assert.Equal(a.GetHashCode(), b.GetHashCode());
            Assert.True(a == b);
        }
    }
}
