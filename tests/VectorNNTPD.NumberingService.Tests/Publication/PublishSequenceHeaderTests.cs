using VectorNNTPD.NumberingService.Publication;

namespace VectorNNTPD.NumberingService.Tests.Publication
{
    /// <summary>Publisher sequence header parsing from AMQP table values.</summary>
    public sealed class PublishSequenceHeaderTests
    {
        /// <summary>Integral boxed <see cref="long"/> and <see cref="int"/> table values parse as the same unsigned sequence.</summary>
        /// <param name="raw">Boxed integral header value.</param>
        [Theory]
        [InlineData(7L)]
        [InlineData(7)]
        public void TryParse_AcceptsIntegralTableValues(object raw)
        {
            Assert.True(PublishSequenceHeader.TryParse(raw, out var sequence));
            Assert.Equal(7UL, sequence);
        }

        /// <summary>Invariant decimal strings and UTF-8 longstr bytes parse as an unsigned sequence.</summary>
        [Fact]
        public void TryParse_AcceptsInvariantDecimalStringAndLongstr()
        {
            Assert.True(PublishSequenceHeader.TryParse("42", out var fromString));
            Assert.Equal(42UL, fromString);
            Assert.True(PublishSequenceHeader.TryParse("42"u8.ToArray(), out var fromBytes));
            Assert.Equal(42UL, fromBytes);
        }

        /// <summary>Non-numeric strings and unrelated objects fail closed without throwing.</summary>
        [Fact]
        public void TryParse_RejectsUnreadableValues()
        {
            Assert.False(PublishSequenceHeader.TryParse("nope", out _));
            Assert.False(PublishSequenceHeader.TryParse(new object(), out _));
        }
    }
}
