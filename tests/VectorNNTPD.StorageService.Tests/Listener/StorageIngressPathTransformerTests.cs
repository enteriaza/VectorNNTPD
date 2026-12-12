using System.Text;
using VectorNNTPD.StorageService.Listener;

namespace VectorNNTPD.StorageService.Tests.Listener
{
    /// <summary>
    /// Verifies Path-hop rewrite on stuffed TAKETHIS payloads before hot-store publication:
    /// prepend or insert the configured FQDN (and tracker when Path is missing), preserve body and
    /// unrelated headers, leave body-only plumbing unchanged, and fail closed on invalid or duplicate Path.
    /// </summary>
    public sealed class StorageIngressPathTransformerTests
    {
        /// <summary>Default FQDN hop bytes used by most scenarios in this fixture.</summary>
        private static ReadOnlySpan<byte> Fqdn => "cache01.usenet.ninja"u8;

        /// <summary>
        /// Asserts that an existing Path chain is rewritten to
        /// <c>news.usenet.ninja!{fqdn}!…</c> while Subject, body lines, and dot-stuffing stay intact.
        /// </summary>
        [Fact]
        public void Existing_Path_prepending_preserves_chain_and_body()
        {
            var source = Encode(
                "Message-ID: <a@path.test>\r\n" +
                "Subject: keep\r\n" +
                "Path: peer.example!origin\r\n" +
                "\r\n" +
                "body-line\r\n" +
                "..stuffed\r\n");

            var result = StorageIngressPathTransformer.TryApply(source, Fqdn);
            Assert.Equal(StorageIngressPathTransformStatus.Transformed, result.Status);
            Assert.NotNull(result.TransformedPayload);

            var expected = Encode(
                "Message-ID: <a@path.test>\r\n" +
                "Subject: keep\r\n" +
                "Path: news.usenet.ninja!cache01.usenet.ninja!peer.example!origin\r\n" +
                "\r\n" +
                "body-line\r\n" +
                "..stuffed\r\n");
            Assert.Equal(expected, result.TransformedPayload);
        }

        /// <summary>
        /// Asserts that a multi-hop Path is preserved after the storage FQDN is prepended as the newest hop.
        /// </summary>
        [Fact]
        public void Multiple_Path_hops_are_preserved_after_prepend()
        {
            var source = Encode(
                "Message-ID: <multi@path.test>\r\n" +
                "Path: news.usenet.ninja!transit01.usenet.ninja!peer.example!leaf\r\n" +
                "\r\n" +
                "x\r\n");

            var result = StorageIngressPathTransformer.TryApply(source, Fqdn);
            Assert.Equal(StorageIngressPathTransformStatus.Transformed, result.Status);

            var expected = Encode(
                "Message-ID: <multi@path.test>\r\n" +
                "Path: cache01.usenet.ninja!news.usenet.ninja!transit01.usenet.ninja!peer.example!leaf\r\n" +
                "\r\n" +
                "x\r\n");
            Assert.Equal(expected, result.TransformedPayload);
        }

        /// <summary>
        /// Asserts that a missing Path inserts <c>news.usenet.ninja!{fqdn}</c> immediately before the header/body blank line.
        /// </summary>
        [Fact]
        public void Missing_Path_inserts_tracker_and_fqdn_before_blank_line()
        {
            var source = Encode(
                "Message-ID: <miss@path.test>\r\n" +
                "From: a@b\r\n" +
                "\r\n" +
                "body\r\n");

            var result = StorageIngressPathTransformer.TryApply(source, Fqdn);
            Assert.Equal(StorageIngressPathTransformStatus.Transformed, result.Status);

            var expected = Encode(
                "Message-ID: <miss@path.test>\r\n" +
                "From: a@b\r\n" +
                "Path: news.usenet.ninja!cache01.usenet.ninja\r\n" +
                "\r\n" +
                "body\r\n");
            Assert.Equal(expected, result.TransformedPayload);
        }

        /// <summary>
        /// Asserts Message-ID, Newsgroups, custom headers, and CRLF framing survive Path rewrite, and that
        /// a lone terminator <c>.\r\n</c> is not introduced into the payload.
        /// </summary>
        [Fact]
        public void Unrelated_headers_MessageId_and_CRLF_are_preserved()
        {
            var source = Encode(
                "Message-ID: <id@path.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "X-Custom: value\r\n" +
                "Path: only.peer\r\n" +
                "\r\n" +
                "line1\r\n");

            var result = StorageIngressPathTransformer.TryApply(source, Fqdn);
            Assert.Equal(StorageIngressPathTransformStatus.Transformed, result.Status);
            var text = Encoding.ASCII.GetString(result.TransformedPayload!);
            Assert.Contains("Message-ID: <id@path.test>\r\n", text, StringComparison.Ordinal);
            Assert.Contains("Newsgroups: alt.test\r\n", text, StringComparison.Ordinal);
            Assert.Contains("X-Custom: value\r\n", text, StringComparison.Ordinal);
            Assert.Contains(
                "Path: news.usenet.ninja!cache01.usenet.ninja!only.peer\r\n",
                text,
                StringComparison.Ordinal);
            Assert.EndsWith("\r\nline1\r\n", text, StringComparison.Ordinal);
            Assert.False(text.Contains(".\r\n", StringComparison.Ordinal));
        }

        /// <summary>
        /// Asserts that bytes after the header/body blank line, including leading-dot stuffing, are copied unchanged.
        /// </summary>
        [Fact]
        public void Dot_stuffed_body_bytes_are_unchanged()
        {
            var source = Encode(
                "Message-ID: <dot@path.test>\r\n" +
                "Path: peer\r\n" +
                "\r\n" +
                "..leading-dot\r\n" +
                "normal\r\n" +
                "...double\r\n");

            var result = StorageIngressPathTransformer.TryApply(source, Fqdn);
            Assert.Equal(StorageIngressPathTransformStatus.Transformed, result.Status);
            var payload = result.TransformedPayload!;
            var bodyStart = IndexOf(payload, "\r\n\r\n"u8) + 4;
            Assert.True(bodyStart > 4);
            Assert.True(payload.AsSpan(bodyStart).SequenceEqual("..leading-dot\r\nnormal\r\n...double\r\n"u8));
        }

        /// <summary>
        /// Asserts body-only plumbing octets (no header block) report <see cref="StorageIngressPathTransformStatus.Unchanged"/> with a null transformed buffer.
        /// </summary>
        [Fact]
        public void Body_only_plumbing_payload_is_unchanged()
        {
            var source = "a\r\n"u8.ToArray();
            var result = StorageIngressPathTransformer.TryApply(source, Fqdn);
            Assert.Equal(StorageIngressPathTransformStatus.Unchanged, result.Status);
            Assert.Null(result.TransformedPayload);
        }

        /// <summary>
        /// Asserts a Path value that starts with <c>!</c> fails closed without producing a transformed payload.
        /// </summary>
        [Fact]
        public void Invalid_Path_fails_closed()
        {
            var source = Encode(
                "Message-ID: <bad@path.test>\r\n" +
                "Path: !leading-bang\r\n" +
                "\r\n" +
                "body\r\n");

            var result = StorageIngressPathTransformer.TryApply(source, Fqdn);
            Assert.Equal(StorageIngressPathTransformStatus.Failed, result.Status);
        }

        /// <summary>
        /// Asserts duplicate Path header fields fail closed rather than choosing one hop arbitrarily.
        /// </summary>
        [Fact]
        public void Duplicate_Path_fails_closed()
        {
            var source = Encode(
                "Message-ID: <dup@path.test>\r\n" +
                "Path: one\r\n" +
                "Path: two\r\n" +
                "\r\n" +
                "body\r\n");

            var result = StorageIngressPathTransformer.TryApply(source, Fqdn);
            Assert.Equal(StorageIngressPathTransformStatus.Failed, result.Status);
        }

        /// <summary>
        /// Asserts the hop inserted into Path is exactly the FQDN span passed to <c>TryApply</c>, not a fixture default.
        /// </summary>
        [Fact]
        public void Uses_configured_fqdn_bytes()
        {
            var source = Encode(
                "Message-ID: <fqdn@path.test>\r\n" +
                "Path: peer\r\n" +
                "\r\n" +
                "b\r\n");

            var result = StorageIngressPathTransformer.TryApply(source, "cache99.example.net"u8);
            Assert.Equal(StorageIngressPathTransformStatus.Transformed, result.Status);
            var text = Encoding.ASCII.GetString(result.TransformedPayload!);
            Assert.Contains(
                "Path: news.usenet.ninja!cache99.example.net!peer\r\n",
                text,
                StringComparison.Ordinal);
            Assert.DoesNotContain("cache01.usenet.ninja", text, StringComparison.Ordinal);
        }

        /// <summary>Encodes ASCII article text into the byte payload shape the transformer consumes.</summary>
        /// <param name="ascii">CRLF-framed article octets expressed as a .NET string.</param>
        /// <returns>ASCII bytes of <paramref name="ascii"/>.</returns>
        private static byte[] Encode(string ascii) => Encoding.ASCII.GetBytes(ascii);

        /// <summary>Returns the first index of <paramref name="needle"/> in <paramref name="haystack"/>, or -1.</summary>
        /// <param name="haystack">Transformed or source payload bytes.</param>
        /// <param name="needle">Byte sequence to locate (typically the header/body separator).</param>
        /// <returns>Zero-based index, or a negative value when absent.</returns>
        private static int IndexOf(byte[] haystack, ReadOnlySpan<byte> needle)
        {
            return haystack.AsSpan().IndexOf(needle);
        }
    }
}
