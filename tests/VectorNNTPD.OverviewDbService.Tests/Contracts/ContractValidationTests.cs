namespace VectorNNTPD.OverviewDbService.Tests.Contracts
{
    public sealed class ContractValidationTests
    {
        [Fact]
        public void RoundTrip_PreservesExactMessageIdAndHistoricalDateOctets()
        {
            var messageId = "<MiXeD@Example.COM>"u8.ToArray();
            var dateRaw = new byte[] { (byte)'0', (byte)'1', 0x80, (byte)' ', (byte)'J', (byte)'a', (byte)'n' };
            var batch = HistoricalBatch(messageId, dateRaw, Array.Empty<byte>(), "alt.test"u8.ToArray());
            var encoded = Encode(batch);
            Assert.Equal(ContractError.None, IngestionCodec.TryDecode(encoded, out var decoded));
            Assert.Equal(messageId, decoded!.Records[0].MessageId);
            Assert.Equal(dateRaw, decoded.Records[0].DateRaw);
            Assert.Empty(decoded.Records[0].Subject);
            Assert.Equal(DateMode.Raw, decoded.Records[0].DateMode);
        }

        [Fact]
        public void EmptyAndMissingFields_AreNotInterchangeableWithIdentity()
        {
            var live = LiveBatch(subject: Array.Empty<byte>(), references: Array.Empty<byte>());
            var encoded = Encode(live);
            Assert.Equal(ContractError.None, IngestionCodec.TryDecode(encoded, out var decoded));
            Assert.Empty(decoded!.Records[0].Subject);
            Assert.Empty(decoded.Records[0].References);
            Assert.Empty(decoded.Records[0].DateRaw);

            var missingId = LiveRecord(messageId: Array.Empty<byte>());
            Assert.Equal(ContractError.InvalidField, IngestionCodec.ValidateRecord(missingId));
        }

        [Fact]
        public void CanonicalLiveRecord_RejectsRawDateAndSentinelTimestamp()
        {
            var rawLive = LiveRecord();
            rawLive = new IngestionRecord
            {
                SourceKind = SourceKind.Live,
                DateMode = DateMode.Raw,
                CanonicalUtc = rawLive.CanonicalUtc,
                Bytes = rawLive.Bytes,
                Lines = rawLive.Lines,
                ProducerSeq = rawLive.ProducerSeq,
                MessageId = rawLive.MessageId,
                Subject = rawLive.Subject,
                From = rawLive.From,
                References = rawLive.References,
                DateRaw = "yesterday"u8.ToArray(),
                Newsgroups = rawLive.Newsgroups,
            };
            Assert.Equal(ContractError.InvalidField, IngestionCodec.ValidateRecord(rawLive));

            var sentinel = LiveRecord(canonicalUtc: long.MaxValue);
            Assert.Equal(ContractError.InvalidField, IngestionCodec.ValidateRecord(sentinel));
        }

        [Fact]
        public void Truncation_IsRejectedAtEveryBatchBoundary()
        {
            var encoded = GoldenVectors.Bytes("ingestion_batch");
            for (var length = 0; length < encoded.Length; length++)
            {
                var error = IngestionCodec.TryDecode(encoded.AsSpan(0, length), out _);
                Assert.NotEqual(ContractError.None, error);
            }
        }

        [Fact]
        public void Truncation_IsRejectedAtEveryLogAndIndexBoundary()
        {
            AssertTruncated(GoldenVectors.Bytes("log_segment_header"), source => LogCodec.TryDecodeHeader(source, out _));
            AssertTruncated(GoldenVectors.Bytes("log_frame"), source => LogCodec.TryDecodeFrame(source, out _, out _));
            AssertTruncated(GoldenVectors.Bytes("identity_page"), source => IndexCodec.TryDecodeIdentityPage(source, out _));
            AssertTruncated(GoldenVectors.Bytes("serving_block"), source => ServingCodec.TryDecodeBlock(source, GoldenVectors.Bytes("serving_uncompressed"), out _));
            AssertTruncated(GoldenVectors.Bytes("manifest"), source => ManifestCodec.TryDecode(source, out _));
        }

        [Fact]
        public void UnsupportedVersionAndReservedBits_AreRejected()
        {
            var batch = GoldenVectors.Bytes("ingestion_batch");
            batch[4] = 3;
            Assert.Equal(ContractError.UnsupportedVersion, IngestionCodec.TryDecode(batch, out _));

            var record = GoldenVectors.Bytes("ingestion_batch");
            record[28 + 4] = 9;
            RewriteBatchCrc(record);
            Assert.Equal(ContractError.InvalidField, IngestionCodec.TryDecode(record, out _));

            var reserved = GoldenVectors.Bytes("ingestion_batch");
            reserved[28 + 42] = 1;
            RewriteBatchCrc(reserved);
            Assert.Equal(ContractError.InvalidField, IngestionCodec.TryDecode(reserved, out _));

            var header = GoldenVectors.Bytes("log_segment_header");
            header[4] = 2;
            Assert.Equal(ContractError.UnsupportedVersion, LogCodec.TryDecodeHeader(header, out _));

            var flags = GoldenVectors.Bytes("log_segment_header");
            flags[6] = 1;
            Assert.Equal(ContractError.InvalidField, LogCodec.TryDecodeHeader(flags, out _));
        }

        [Fact]
        public void ChecksumCorruption_IsRejected()
        {
            var batch = GoldenVectors.Bytes("ingestion_batch");
            batch[24] ^= 0xFF;
            Assert.Equal(ContractError.ChecksumMismatch, IngestionCodec.TryDecode(batch, out _));

            var frame = GoldenVectors.Bytes("log_frame");
            frame[4] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, LogCodec.TryDecodeFrame(frame, out _, out _));

            var header = GoldenVectors.Bytes("log_segment_header");
            header[40] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, LogCodec.TryDecodeHeader(header, out _));

            var page = GoldenVectors.Bytes("identity_page");
            page[8] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, IndexCodec.TryDecodeIdentityPage(page, out _));

            var manifest = GoldenVectors.Bytes("manifest");
            manifest[^1] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, ManifestCodec.TryDecode(manifest, out _));

            var block = GoldenVectors.Bytes("serving_block");
            var uncompressed = GoldenVectors.Bytes("serving_uncompressed");
            block[16] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, ServingCodec.TryDecodeBlock(block, uncompressed, out _));
        }

        [Fact]
        public void InvalidLengthsAndOversizedPayloads_AreRejected()
        {
            var zeroCount = GoldenVectors.Bytes("ingestion_batch");
            zeroCount[6] = 0;
            zeroCount[7] = 0;
            Assert.Equal(ContractError.InvalidLength, IngestionCodec.TryDecode(zeroCount, out _));

            var hugeRecord = GoldenVectors.Bytes("ingestion_batch");
            hugeRecord[28] = 0xFF;
            hugeRecord[29] = 0xFF;
            hugeRecord[30] = 0xFF;
            hugeRecord[31] = 0x7F;
            RewriteBatchCrc(hugeRecord);
            Assert.Equal(ContractError.InvalidLength, IngestionCodec.TryDecode(hugeRecord, out _));

            var frame = GoldenVectors.Bytes("log_frame");
            frame[0] = 0;
            frame[1] = 0;
            frame[2] = 0;
            frame[3] = 0;
            Assert.Equal(ContractError.InvalidLength, LogCodec.TryDecodeFrame(frame, out _, out _));

            var page = GoldenVectors.Bytes("identity_page");
            page[6] = 205;
            page[7] = 0;
            Assert.Equal(ContractError.InvalidLength, IndexCodec.TryDecodeIdentityPage(page, out _));
        }

        [Fact]
        public void Encoding_IsDeterministic()
        {
            var batch = LiveBatch();
            var first = Encode(batch);
            var second = Encode(batch);
            Assert.Equal(first, second);
        }

        [Fact]
        public void NewsgroupDuplicatesUppercaseAndSequenceGaps_AreRejected()
        {
            var duplicate = LiveRecord(groups: ["alt.test"u8.ToArray(), "alt.test"u8.ToArray()]);
            Assert.Equal(ContractError.InvalidField, IngestionCodec.ValidateRecord(duplicate));

            var upper = LiveRecord(groups: ["Alt.Test"u8.ToArray()]);
            Assert.Equal(ContractError.InvalidField, IngestionCodec.ValidateRecord(upper));

            var batch = LiveBatch();
            var broken = new IngestionBatch
            {
                ProducerId = batch.ProducerId,
                FirstProducerSeq = batch.FirstProducerSeq,
                Records =
                [
                    LiveRecord(producerSeq: 8),
                ],
            };
            Assert.Equal(ContractError.InvalidField, IngestionCodec.GetEncodedSize(broken, out _));
        }

        [Fact]
        public void ArticleNumberZeroAndUnsigned64BitBoundary_AreEnforced()
        {
            var zero = new byte[OverviewDbLimits.IdentityEntryBytes];
            Assert.Equal(ContractError.InvalidField, IndexCodec.TryDecodeIdentityEntry(zero, out _));

            var max = new IdentityEntry(1, 2, OverviewDbLimits.MaxArticleNumber);
            var encoded = new byte[OverviewDbLimits.IdentityEntryBytes];
            Assert.Equal(ContractError.None, IndexCodec.TryEncodeIdentityEntry(max, encoded));
            Assert.Equal(ContractError.None, IndexCodec.TryDecodeIdentityEntry(encoded, out var decoded));
            Assert.Equal(OverviewDbLimits.MaxArticleNumber, decoded.ArticleNumber);

            foreach (var value in new ulong[] { 0x1_0000_0000_0000UL, (ulong)long.MaxValue + 1UL, ulong.MaxValue })
            {
                var entry = new IdentityEntry(1, 2, value);
                Assert.Equal(ContractError.None, IndexCodec.TryEncodeIdentityEntry(entry, encoded));
                Assert.Equal(ContractError.None, IndexCodec.TryDecodeIdentityEntry(encoded, out var roundTrip));
                Assert.Equal(value, roundTrip.ArticleNumber);
            }
        }

        private static void AssertTruncated(byte[] encoded, Func<ReadOnlySpan<byte>, ContractError> decode)
        {
            for (var length = 0; length < encoded.Length; length++)
            {
                Assert.NotEqual(ContractError.None, decode(encoded.AsSpan(0, length)));
            }
        }

        private static void RewriteBatchCrc(byte[] batch)
        {
            var crc = Crc32C.Compute(batch.AsSpan(28));
            batch[24] = (byte)crc;
            batch[25] = (byte)(crc >> 8);
            batch[26] = (byte)(crc >> 16);
            batch[27] = (byte)(crc >> 24);
        }

        private static byte[] Encode(IngestionBatch batch)
        {
            Assert.Equal(ContractError.None, IngestionCodec.GetEncodedSize(batch, out var size));
            var encoded = new byte[size];
            Assert.Equal(ContractError.None, IngestionCodec.TryEncode(batch, encoded, out var written));
            Assert.Equal(size, written);
            return encoded;
        }

        private static IngestionBatch LiveBatch(byte[]? subject = null, byte[]? references = null) =>
            new()
            {
                ProducerId = 42,
                FirstProducerSeq = 7,
                Records = [LiveRecord(subject: subject, references: references)],
            };

        private static IngestionBatch HistoricalBatch(byte[] messageId, byte[] dateRaw, byte[] subject, byte[] group) =>
            new()
            {
                ProducerId = 1,
                FirstProducerSeq = 1,
                Records =
                [
                    new IngestionRecord
                    {
                        SourceKind = SourceKind.Historical,
                        DateMode = DateMode.Raw,
                        CanonicalUtc = long.MaxValue,
                        Bytes = 0,
                        Lines = 0,
                        ProducerSeq = 1,
                        MessageId = messageId,
                        Subject = subject,
                        From = Array.Empty<byte>(),
                        References = Array.Empty<byte>(),
                        DateRaw = dateRaw,
                        Newsgroups = [group],
                    },
                ],
            };

        private static IngestionRecord LiveRecord(
            byte[]? messageId = null,
            byte[]? subject = null,
            byte[]? references = null,
            byte[][]? groups = null,
            ulong producerSeq = 7,
            long canonicalUtc = 1798027200) =>
            new()
            {
                SourceKind = SourceKind.Live,
                DateMode = DateMode.Canonical,
                CanonicalUtc = canonicalUtc,
                Bytes = 1234,
                Lines = 12,
                ProducerSeq = producerSeq,
                MessageId = messageId ?? "<phase1@example.com>"u8.ToArray(),
                Subject = subject ?? "Phase 1 contract"u8.ToArray(),
                From = "author@example.com"u8.ToArray(),
                References = references ?? Array.Empty<byte>(),
                DateRaw = Array.Empty<byte>(),
                Newsgroups = groups ?? ["alt.test"u8.ToArray()],
            };
    }
}
