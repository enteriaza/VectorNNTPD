using System.IO.Hashing;
using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Articles.YEnc;

namespace VectorNNTPD.BackFillerService.Tests.Articles
{
    /// <summary>
    /// Bounded correctness for synthetic ingestion shapes formerly exercised only inside the workload bench.
    /// Throughput, latency, and allocation measurements live in
    /// <c>VectorNNTPD.BackFillerService.Benchmarks</c>.
    /// </summary>
    public sealed class ArticleIngestionCorrectnessTests
    {
        /// <summary>
        /// Representative synthetic articles are accepted once; a truncated yEnc article is rejected once.
        /// Workloads stay small so this remains an ordinary unit test.
        /// </summary>
        [Fact]
        public void Synthetic_shapes_accept_or_reject_as_expected()
        {
            var parser = new NntpArticleParser("backfiller.test");
            var accepted = new (string Name, byte[] Logical)[]
            {
                ("small-plain", Article("small", Repeat("line\r\n"u8, 64), includePath: true)),
                ("32KiB-plain", Article("p32", Repeat("line\r\n"u8, 32 * 1024), includePath: true)),
                ("4KiB-path-insert", Article("path4k", Repeat("line\r\n"u8, 4 * 1024), includePath: false)),
                ("4KiB-yenc", YEncArticle(4 * 1024)),
            };

            foreach (var sample in accepted)
            {
                var created = ArticleRecordFactory.TryCreate(parser, sample.Logical, ArticlePathMode.Traverse);
                Assert.True(created.IsAccepted, sample.Name + ": " + created.ParseFailure);
            }

            var truncated = Truncate(YEncArticle(4 * 1024), 64);
            var rejected = ArticleRecordFactory.TryCreate(parser, truncated, ArticlePathMode.Traverse);
            Assert.False(rejected.IsAccepted);
        }

        /// <summary>
        /// Bench MiB accounting widens both factors before multiplying so large length×iteration products do not wrap in <see cref="int"/>.
        /// </summary>
        [Fact]
        public void Logical_mebibytes_multiply_before_the_unit_conversion()
        {
            Assert.Equal(3d, LogicalMebibytes(1024 * 1024, 3));
            Assert.True(unchecked(int.MaxValue * 2) < 0);
            var widened = LogicalMebibytes(int.MaxValue, 2);
            Assert.Equal((double)int.MaxValue * 2d / (1024d * 1024d), widened);
            Assert.True(widened > 0d);
        }

        /// <summary>
        /// Scalar yEnc CRC32 matches <see cref="Crc32"/> on a zero-filled buffer (bench equivalence check, one-shot).
        /// </summary>
        [Fact]
        public void Yenc_crc32_matches_system_io_hashing_crc32_on_zeros()
        {
            var decoded = new byte[4096];
            var scalar = YEncCrc32.Compute(decoded);
            var accelerated = new Crc32();
            accelerated.Append(decoded);
            Assert.Equal(scalar, accelerated.GetCurrentHashAsUInt32());
        }

        /// <summary>
        /// Converts a logical length and iteration count to mebibytes.
        /// Both factors are converted before multiplication so the product is not computed in <see cref="int"/>.
        /// </summary>
        private static double LogicalMebibytes(int logicalLength, int iterations)
            => (double)logicalLength * iterations / (1024d * 1024d);

        private static byte[] Article(string id, byte[] body, bool includePath)
        {
            var header = Encoding.ASCII.GetBytes(
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n"
                + $"Message-ID: <{id}@example.test>\r\n"
                + "Newsgroups: alt.test\r\n"
                + "From: user@example.test\r\n"
                + "Subject: s\r\n"
                + (includePath ? "Path: peer.example\r\n" : string.Empty)
                + "\r\n");
            var article = new byte[header.Length + body.Length];
            header.CopyTo(article, 0);
            body.CopyTo(article, header.Length);
            return article;
        }

        private static byte[] Repeat(ReadOnlySpan<byte> line, int minimumBytes)
        {
            var body = new byte[minimumBytes + line.Length];
            var written = 0;
            while (written < minimumBytes)
            {
                line.CopyTo(body.AsSpan(written));
                written += line.Length;
            }

            return body.AsSpan(0, written).ToArray();
        }

        private static byte[] YEncArticle(int minimumBytes)
        {
            const int lineLength = 128;
            var decodedSize = Math.Max(lineLength, ((minimumBytes - 256) / (lineLength + 2)) * lineLength);
            var decoded = new byte[decodedSize];
            var crc = YEncCrc32.Compute(decoded);
            var begin = Encoding.ASCII.GetBytes($"=ybegin line=128 size={decodedSize} name=t.bin\r\n");
            var end = Encoding.ASCII.GetBytes($"=yend size={decodedSize} crc32={crc:x8}\r\n");
            var lines = decodedSize / lineLength;
            var body = new byte[begin.Length + (lines * (lineLength + 2)) + end.Length];
            begin.CopyTo(body, 0);
            var offset = begin.Length;
            for (var line = 0; line < lines; line++)
            {
                body.AsSpan(offset, lineLength).Fill((byte)(0 + 42));
                offset += lineLength;
                body[offset++] = (byte)'\r';
                body[offset++] = (byte)'\n';
            }

            end.CopyTo(body.AsSpan(offset));
            return Article("yenc", body, includePath: true);
        }

        private static byte[] Truncate(byte[] article, int trailingBytesToDrop) =>
            article.AsSpan(0, article.Length - trailingBytesToDrop).ToArray();
    }
}
