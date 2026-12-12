using Blake3;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot
{
    /// <summary>
    /// Verifies HashedMessageId BLAKE3-256 identity: raw Message-ID bytes (no fold), lowercase hex round-trip, and equality with ArticleId.
    /// </summary>
    public sealed class HashedMessageIdTests
    {
        /// <summary>
        /// Canonical Message-ID octets used across identity assertions.
        /// </summary>
        private static readonly byte[] ExampleId = "<id@example>"u8.ToArray();
        /// <summary>
        /// Verifies from message id matches blake3 and article id.
        /// </summary>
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

        /// <summary>
        /// Verifies from message id includes angle brackets no normalization.
        /// </summary>
        [Fact]
        public void FromMessageId_IncludesAngleBrackets_NoNormalization()
        {
            var withBrackets = HashedMessageId.FromMessageId("<Id@Example>"u8);
            var folded = HashedMessageId.FromMessageId("<id@example>"u8);
            var padded = HashedMessageId.FromMessageId(" <id@example> "u8);
            Assert.NotEqual(withBrackets, folded);
            Assert.NotEqual(folded, padded);
        }

        /// <summary>
        /// Verifies hex round trip is lowercase64.
        /// </summary>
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

        /// <summary>
        /// Verifies try parse rejects uppercase and wrong length.
        /// </summary>
        [Fact]
        public void TryParse_RejectsUppercaseAndWrongLength()
        {
            var id = HashedMessageId.FromMessageId(ExampleId);
            var upper = id.ToLowerHexString().ToUpperInvariant();
            Assert.False(HashedMessageId.TryParse(upper, out _));
            Assert.False(HashedMessageId.TryParse("abcd", out _));
        }

        /// <summary>
        /// Verifies equality and hash code are stable.
        /// </summary>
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
