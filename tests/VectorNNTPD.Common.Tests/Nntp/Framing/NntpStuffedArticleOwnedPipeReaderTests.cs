using System.IO.Pipelines;
using VectorNNTPD.Common.Nntp.Framing;

namespace VectorNNTPD.Common.Tests.Nntp.Framing
{
    /// <summary>Tests for <see cref="NntpStuffedArticleOwnedPipeReader"/>.</summary>
    public sealed class NntpStuffedArticleOwnedPipeReaderTests
    {
        /// <summary>Owned payload excludes the multiline terminator and preserves stuffing.</summary>
        [Fact]
        public async Task ReadAsync_ReturnsOwnedStuffedPayload_OmittingTerminator()
        {
            var pipe = new Pipe();
            await pipe.Writer.WriteAsync("line\r\n..\r\n.\r\n"u8.ToArray());
            await pipe.Writer.CompleteAsync();

            var result = await NntpStuffedArticleOwnedPipeReader.ReadAsync(
                pipe.Reader,
                maxStuffedBytes: 1024,
                CancellationToken.None);

            Assert.Equal(NntpStuffedArticleOwnedPipeReader.Status.Completed, result.Status);
            Assert.Equal("line\r\n..\r\n"u8.ToArray(), result.Payload.ToArray());
        }

        /// <summary>Terminator octets may arrive across multiple pipe flushes.</summary>
        [Fact]
        public async Task ReadAsync_HandlesFragmentedTerminator()
        {
            var pipe = new Pipe();
            await pipe.Writer.WriteAsync("a\r\n."u8.ToArray());
            await pipe.Writer.FlushAsync();
            var readTask = NntpStuffedArticleOwnedPipeReader.ReadAsync(
                pipe.Reader,
                maxStuffedBytes: 1024,
                CancellationToken.None);
            await pipe.Writer.WriteAsync("\r\n"u8.ToArray());
            await pipe.Writer.CompleteAsync();

            var result = await readTask;
            Assert.Equal(NntpStuffedArticleOwnedPipeReader.Status.Completed, result.Status);
            Assert.Equal("a\r\n"u8.ToArray(), result.Payload.ToArray());
        }

        /// <summary>Incomplete articles surface when the pipe completes early.</summary>
        [Fact]
        public async Task ReadAsync_Incomplete_WhenPipeCompletesEarly()
        {
            var pipe = new Pipe();
            await pipe.Writer.WriteAsync("partial\r\n"u8.ToArray());
            await pipe.Writer.CompleteAsync();

            var result = await NntpStuffedArticleOwnedPipeReader.ReadAsync(
                pipe.Reader,
                maxStuffedBytes: 1024,
                CancellationToken.None);

            Assert.Equal(NntpStuffedArticleOwnedPipeReader.Status.Incomplete, result.Status);
            Assert.True(result.Payload.IsEmpty);
        }
    }
}
