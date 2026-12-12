using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot
{
    /// <summary>
    /// Verifies NntpWireArticlePayloadWriter keeps NNTP wire-stuffed article octets (including stuffed leading dots) and stops before the lone .CRLF terminator.
    /// </summary>
    public sealed class NntpWirePayloadAndHeaderWriteGateTests
    {
        /// <summary>
        /// Verifies wire writer preserves stuffing dots and omits terminator.
        /// </summary>
        [Fact]
        public async Task WireWriter_PreservesStuffingDots_AndOmitsTerminator()
        {
            // Wire line ".." is a stuffed single leading dot in content.
            var stuffed = "line\r\n..dotted\r\n.\r\nNEXT"u8.ToArray();
            await using var src = new MemoryStream(stuffed);
            await using var dst = new MemoryStream();
            var scratch = new byte[64];
            var leftover = new byte[64];
            var leftoverLength = await NntpWireArticlePayloadWriter.WriteAsync(
                async (buffer, ct) => await src.ReadAsync(buffer, ct),
                scratch,
                ReadOnlyMemory<byte>.Empty,
                dst,
                leftover,
                CancellationToken.None);

            Assert.Equal("line\r\n..dotted\r\n"u8.ToArray(), dst.ToArray());
            Assert.Equal("NEXT"u8.ToArray(), leftover.AsSpan(0, leftoverLength).ToArray());
        }

        /// <summary>
        /// Verifies wire writer fragmented reads preserve exact payload.
        /// </summary>
        [Fact]
        public async Task WireWriter_FragmentedReads_PreserveExactPayload()
        {
            var article = "Message-ID: <exact@example>\r\nSubject: t\r\n\r\n..hello\r\n"u8.ToArray();
            var wire = new byte[article.Length + 3];
            article.CopyTo(wire, 0);
            wire[^3] = (byte)'.';
            wire[^2] = (byte)'\r';
            wire[^1] = (byte)'\n';

            await using var src = new MemoryStream(wire);
            await using var dst = new MemoryStream();
            var scratch = new byte[32];
            var leftover = new byte[32];
            _ = await NntpWireArticlePayloadWriter.WriteAsync(
                async (buffer, ct) =>
                {
                    var n = Math.Min(buffer.Length, 5);
                    return await src.ReadAsync(buffer[..n], ct);
                },
                scratch,
                ReadOnlyMemory<byte>.Empty,
                dst,
                leftover,
                CancellationToken.None);

            Assert.Equal(article, dst.ToArray());
        }
    }
}