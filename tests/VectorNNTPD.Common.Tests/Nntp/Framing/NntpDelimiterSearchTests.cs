using System.Buffers;
using VectorNNTPD.Common.Nntp.Framing;

namespace VectorNNTPD.Common.Tests.Nntp.Framing
{
    /// <summary>
    /// Shared STREAM article terminator location (authority for Transit facades and Storage ingest).
    /// </summary>
    public sealed class NntpDelimiterSearchTests
    {
        /// <summary>Empty article at start is the three-byte terminator.</summary>
        [Fact]
        public void EmptyArticle_AtStart_IsThreeByteTerminator()
        {
            var buffer = new ReadOnlySequence<byte>(".\r\nQUIT\r\n"u8.ToArray());
            Assert.True(NntpDelimiterSearch.TryFindArticleTerminator(buffer, atArticleStart: true, out var payload, out var consumed));
            Assert.Equal(0, payload);
            Assert.Equal(3, consumed);
        }

        /// <summary>A leading dot line after payload start is not the empty terminator.</summary>
        [Fact]
        public void EmptyArticle_NotAtStart_IsNotThreeByteTerminator()
        {
            var buffer = new ReadOnlySequence<byte>(".\r\n"u8.ToArray());
            Assert.False(NntpDelimiterSearch.TryFindArticleTerminator(buffer, atArticleStart: false, out _, out _));
        }

        /// <summary>Five-byte terminator payload includes the preceding content CRLF.</summary>
        [Fact]
        public void FiveByteTerminator_PayloadIncludesLeadingCrlf()
        {
            var buffer = new ReadOnlySequence<byte>("data\r\n.\r\nNEXT\r\n"u8.ToArray());
            Assert.True(NntpDelimiterSearch.TryFindArticleTerminator(buffer, atArticleStart: false, out var payload, out var consumed));
            Assert.Equal("data\r\n"u8.Length, payload);
            Assert.Equal("data\r\n.\r\n"u8.Length, consumed);
        }

        /// <summary>A trailing content dot is not a terminator.</summary>
        [Fact]
        public void HelloDot_IsNotTerminator()
        {
            var buffer = new ReadOnlySequence<byte>("Hello.\r\nSomething else.\r\n.\r\n"u8.ToArray());
            Assert.True(NntpDelimiterSearch.TryFindArticleTerminator(buffer, atArticleStart: true, out var payload, out _));
            Assert.Equal("Hello.\r\nSomething else.\r\n"u8.Length, payload);
        }

        /// <summary>Stuffed <c>..</c> lines are payload.</summary>
        [Fact]
        public void StuffedDotLine_IsNotTerminator()
        {
            var buffer = new ReadOnlySequence<byte>("..foo\r\nbar\r\n.\r\n"u8.ToArray());
            Assert.True(NntpDelimiterSearch.TryFindArticleTerminator(buffer, atArticleStart: true, out var payload, out _));
            Assert.Equal("..foo\r\nbar\r\n"u8.Length, payload);
        }

        /// <summary>Incomplete five-byte delimiter returns false.</summary>
        [Fact]
        public void IncompleteFiveByte_ReturnsFalse()
        {
            var buffer = new ReadOnlySequence<byte>("keep\r\n.\r"u8.ToArray());
            Assert.False(NntpDelimiterSearch.TryFindArticleTerminator(buffer, atArticleStart: true, out _, out _));
        }

        /// <summary>Terminator may span pipe segments.</summary>
        [Fact]
        public void MultiSegment_FindsTerminatorSpanningSegments()
        {
            var first = "keep\r\n."u8.ToArray();
            var second = "\r\nNEXT"u8.ToArray();
            var segment1 = new SequenceSegment(first);
            var segment2 = new SequenceSegment(second);
            segment1.SetNext(segment2);
            var buffer = new ReadOnlySequence<byte>(segment1, 0, segment2, second.Length);
            Assert.True(NntpDelimiterSearch.TryFindArticleTerminator(buffer, atArticleStart: true, out var payload, out var consumed));
            Assert.Equal("keep\r\n"u8.Length, payload);
            Assert.Equal("keep\r\n.\r\n"u8.Length, consumed);
        }

        private sealed class SequenceSegment : ReadOnlySequenceSegment<byte>
        {
            public SequenceSegment(ReadOnlyMemory<byte> memory)
            {
                Memory = memory;
            }

            public void SetNext(SequenceSegment next)
            {
                Next = next;
                next.RunningIndex = RunningIndex + Memory.Length;
            }
        }
    }
}
