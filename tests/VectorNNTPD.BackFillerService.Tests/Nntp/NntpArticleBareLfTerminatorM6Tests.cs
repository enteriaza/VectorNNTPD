using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.Nntp
{
    /// <summary>
    /// M6: ARTICLE multiline terminator must be <c>.\r\n</c>; bare LF <c>.\n</c> is framing failure.
    /// </summary>
    public sealed class NntpArticleBareLfTerminatorM6Tests
    {
        /// <summary>Valid terminator in one read completes successfully.</summary>
        [Fact]
        public async Task Valid_CrLf_Terminator_Completes()
        {
            var payload = await ReadAsync("From: a@b\r\n\r\nbody\r\n.\r\n"u8.ToArray());
            Assert.Equal("From: a@b\r\n\r\nbody\r\n"u8.ToArray(), payload);
        }

        /// <summary>Empty article with valid terminator yields empty payload.</summary>
        [Fact]
        public async Task Empty_Article_With_Valid_Terminator()
        {
            Assert.Empty(await ReadAsync(".\r\n"u8.ToArray()));
        }

        /// <summary>Terminator CR and LF in separate reads still complete.</summary>
        [Fact]
        public async Task Terminator_Cr_And_Lf_In_Separate_Reads()
        {
            var chunks = new[]
            {
                "body\r\n."u8.ToArray(),
                "\r"u8.ToArray(),
                "\n"u8.ToArray(),
            };
            Assert.Equal("body\r\n"u8.ToArray(), await ReadChunkedAsync(chunks));
        }

        /// <summary>Terminator arrives in the same read as preceding body.</summary>
        [Fact]
        public async Task Terminator_Coalesced_With_Body()
        {
            Assert.Equal("x\r\n"u8.ToArray(), await ReadAsync("x\r\n.\r\n"u8.ToArray()));
        }

        /// <summary>Body line <c>..</c> is destuffed to <c>.</c>, not a terminator.</summary>
        [Fact]
        public async Task Doubled_Dot_Is_Not_Terminator()
        {
            Assert.Equal(".\r\n"u8.ToArray(), await ReadAsync("..\r\n.\r\n"u8.ToArray()));
        }

        /// <summary>Bare-LF terminator at article start is rejected.</summary>
        [Fact]
        public async Task BareLf_Terminator_At_Start_Throws()
        {
            await Assert.ThrowsAsync<NntpMultilineFramingException>(() => ReadAsync(".\n"u8.ToArray()));
        }

        /// <summary>Bare-LF terminator after valid body is rejected; no successful payload.</summary>
        [Fact]
        public async Task BareLf_Terminator_After_Body_Throws()
        {
            await Assert.ThrowsAsync<NntpMultilineFramingException>(
                () => ReadAsync("From: a@b\r\n\r\nbody\r\n.\n"u8.ToArray()));
        }

        /// <summary>EOF after lone <c>.</c> is incomplete framing (EndOfStream), not success.</summary>
        [Fact]
        public async Task Eof_After_Dot_Throws_EndOfStream()
        {
            await Assert.ThrowsAsync<EndOfStreamException>(() => ReadAsync("body\r\n."u8.ToArray()));
        }

        /// <summary>EOF after <c>.\r</c> is incomplete framing.</summary>
        [Fact]
        public async Task Eof_After_Dot_Cr_Throws_EndOfStream()
        {
            await Assert.ThrowsAsync<EndOfStreamException>(() => ReadAsync("body\r\n.\r"u8.ToArray()));
        }

        /// <summary>
        /// After a bare LF in body data, a following <c>.\n</c> is not at a CRLF line start and is not
        /// treated as a terminator (continues until EOF → EndOfStream).
        /// </summary>
        [Fact]
        public async Task BareLf_Body_Line_Does_Not_Accidentally_Terminate()
        {
            await Assert.ThrowsAsync<EndOfStreamException>(() => ReadAsync("abc\n.\n"u8.ToArray()));
        }

        /// <summary>Byte-at-a-time valid CRLF terminator still works.</summary>
        [Fact]
        public async Task Valid_Terminator_Byte_At_A_Time()
        {
            var wire = "a\r\n.\r\n"u8.ToArray();
            Assert.Equal("a\r\n"u8.ToArray(), await ReadAsync(wire, chunk: 1));
        }

        /// <summary>
        /// Production ARTICLE path retires the session on bare-LF terminator; a subsequent ARTICLE cannot reuse it.
        /// </summary>
        [Fact]
        public async Task Provider_Session_Retires_On_BareLf_Terminator_And_Cannot_Reuse()
        {
            var factory = new ScriptedNntpTransportFactory();
            var server = new ScriptedNntpServer();
            server.Respond(static _ => "220 article follows\r\nFrom: a@b\r\n\r\nbody\r\n.\n");
            factory.Enqueue(server);

            var session = NntpProviderSessionTests.CreateSession();
            Assert.Null(await session.ConnectAsync(factory, CancellationToken.None));

            using var first = await session.DownloadArticleAsync("<a@b>", CancellationToken.None);
            Assert.Equal(ArticleRetrievalKind.ProviderFailure, first.Kind);
            Assert.False(first.SessionReusable);
            Assert.Contains("CRLF", first.Reason, StringComparison.Ordinal);
            Assert.False(session.IsReusable);
            Assert.Equal(NntpSessionState.Retiring, session.State);

            using var second = await session.DownloadArticleAsync("<a@b>", CancellationToken.None);
            Assert.False(second.SessionReusable);
            Assert.NotEqual(ArticleRetrievalKind.ArticleRetrieved, second.Kind);

            await session.DisposeAsync();
        }

        /// <summary>Valid CRLF terminator leaves the session reusable.</summary>
        [Fact]
        public async Task Valid_CrLf_Terminator_Leaves_Session_Reusable()
        {
            var factory = new ScriptedNntpTransportFactory();
            var server = new ScriptedNntpServer();
            server.Respond(static _ => "220 article follows\r\nFrom: a@b\r\n\r\nbody\r\n.\r\n");
            factory.Enqueue(server);

            var session = NntpProviderSessionTests.CreateSession();
            Assert.Null(await session.ConnectAsync(factory, CancellationToken.None));

            using var result = await session.DownloadArticleAsync("<a@b>", CancellationToken.None);
            Assert.Equal(ArticleRetrievalKind.ArticleRetrieved, result.Kind);
            Assert.True(session.IsReusable);
            Assert.Equal(NntpSessionState.Ready, session.State);
            await session.DisposeAsync();
        }

        /// <summary>Caller cancellation during ARTICLE payload is Cancelled, not bare-LF framing.</summary>
        [Fact]
        public async Task Cancellation_During_Payload_Is_Not_Framing_Failure()
        {
            var factory = new ScriptedNntpTransportFactory();
            var server = new ScriptedNntpServer();
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            server.RespondBytes(_ =>
            {
                gate.TrySetResult();
                return "220 follows\r\nFrom: a@b\r\n\r\n"u8.ToArray();
            });
            factory.Enqueue(server);

            var session = NntpProviderSessionTests.CreateSession();
            Assert.Null(await session.ConnectAsync(factory, CancellationToken.None));
            using var cts = new CancellationTokenSource();
            var download = session.DownloadArticleAsync("<a@b>", cts.Token);
            await gate.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await cts.CancelAsync();

            using var result = await download;
            Assert.Equal(ArticleRetrievalKind.Cancelled, result.Kind);
            Assert.DoesNotContain("bare LF", result.Reason, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("multiline terminator must be CRLF", result.Reason, StringComparison.Ordinal);
            await session.DisposeAsync();
        }

        private static async Task<byte[]> ReadAsync(byte[] wire, int chunk = 0)
        {
            await using var stream = chunk > 0
                ? (Stream)new ChunkedMemoryStream(wire, chunk)
                : new MemoryStream(wire, writable: false);
            using var reader = new NntpStreamReader(stream, 64 * 1024);
            return await reader.ReadArticlePayloadAsync(1024 * 1024, TimeSpan.FromSeconds(5), CancellationToken.None);
        }

        private static async Task<byte[]> ReadChunkedAsync(byte[][] chunks)
        {
            await using var stream = new SequentialChunkStream(chunks);
            using var reader = new NntpStreamReader(stream, 64 * 1024);
            return await reader.ReadArticlePayloadAsync(1024 * 1024, TimeSpan.FromSeconds(5), CancellationToken.None);
        }

        private sealed class ChunkedMemoryStream(byte[] data, int chunk) : MemoryStream(data, writable: false)
        {
            public override async ValueTask<int> ReadAsync(
                Memory<byte> buffer,
                CancellationToken cancellationToken = default)
            {
                if (buffer.Length > chunk)
                {
                    buffer = buffer[..chunk];
                }

                return await base.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            }
        }

        private sealed class SequentialChunkStream(byte[][] chunks) : Stream
        {
            private int _index;

            public override bool CanRead => true;

            public override bool CanSeek => false;

            public override bool CanWrite => false;

            public override long Length => throw new NotSupportedException();

            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            public override void Flush()
            {
            }

            public override int Read(byte[] buffer, int offset, int count) =>
                throw new NotSupportedException();

            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

            public override void SetLength(long value) => throw new NotSupportedException();

            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

            public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                if (_index >= chunks.Length)
                {
                    return ValueTask.FromResult(0);
                }

                var chunk = chunks[_index++];
                var n = Math.Min(buffer.Length, chunk.Length);
                chunk.AsSpan(0, n).CopyTo(buffer.Span);
                return ValueTask.FromResult(n);
            }
        }
    }
}
