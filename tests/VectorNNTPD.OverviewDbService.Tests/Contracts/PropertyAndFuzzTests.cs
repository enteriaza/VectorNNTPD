namespace VectorNNTPD.OverviewDbService.Tests.Contracts
{
    public sealed class PropertyAndFuzzTests
    {
        [Fact]
        public void Property_ValidIngestionRecordsRoundTrip()
        {
            var random = new Random(20261223);
            for (var i = 0; i < 200; i++)
            {
                var historical = random.Next(2) == 0;
                var raw = historical && random.Next(2) == 0;
                var messageId = EncodingMessageId(i);
                var dateRaw = raw ? RandomBytes(random, 1, 24, allowHigh: true) : Array.Empty<byte>();
                var record = new IngestionRecord
                {
                    SourceKind = historical ? SourceKind.Historical : SourceKind.Live,
                    DateMode = raw ? DateMode.Raw : DateMode.Canonical,
                    CanonicalUtc = raw && random.Next(5) == 0 ? long.MaxValue : 1_700_000_000 + i,
                    Bytes = (uint)random.Next(0, 100000),
                    Lines = (uint)random.Next(0, 1000),
                    ProducerSeq = (ulong)(1000 + i),
                    MessageId = messageId,
                    Subject = RandomAscii(random, 0, 20),
                    From = RandomAscii(random, 0, 12),
                    References = RandomAscii(random, 0, 16),
                    DateRaw = dateRaw,
                    Newsgroups = [RandomGroup(random)],
                };
                var batch = new IngestionBatch
                {
                    ProducerId = 9,
                    FirstProducerSeq = record.ProducerSeq,
                    Records = [record],
                };
                Assert.Equal(ContractError.None, IngestionCodec.GetEncodedSize(batch, out var size));
                var encoded = new byte[size];
                Assert.Equal(ContractError.None, IngestionCodec.TryEncode(batch, encoded, out _));
                Assert.Equal(ContractError.None, IngestionCodec.TryDecode(encoded, out var decoded));
                Assert.Equal(record.MessageId, decoded!.Records[0].MessageId);
                Assert.Equal(record.DateRaw, decoded.Records[0].DateRaw);
                Assert.Equal(record.Subject, decoded.Records[0].Subject);
                Assert.Equal(record.Newsgroups[0], decoded.Records[0].Newsgroups[0]);
            }
        }

        [Fact]
        public void Property_LogFramesAndIdentityEntriesRoundTrip()
        {
            var random = new Random(7);
            for (var i = 0; i < 100; i++)
            {
                var payload = new LogPayload
                {
                    SourceKind = SourceKind.Live,
                    DateMode = DateMode.Canonical,
                    LogSeq = (ulong)i + 1,
                    GroupId = (uint)random.Next(0, 1000),
                    CanonicalUtc = 1_700_000_000 + i,
                    Bytes = (uint)i,
                    Lines = (uint)(i % 50),
                    Subject = RandomAscii(random, 0, 10),
                    From = RandomAscii(random, 0, 8),
                    MessageId = EncodingMessageId(i),
                    References = Array.Empty<byte>(),
                    DateRaw = Array.Empty<byte>(),
                };
                Assert.Equal(ContractError.None, LogCodec.GetFrameSize(payload, out var size));
                var frame = new byte[size];
                Assert.Equal(ContractError.None, LogCodec.TryEncodeFrame(payload, frame, out _));
                Assert.Equal(ContractError.None, LogCodec.TryDecodeFrame(frame, out var decoded, out var consumed));
                Assert.Equal(size, consumed);
                Assert.Equal(payload.MessageId, decoded!.MessageId);

                var entry = new IdentityEntry(Fingerprint.Compute(payload.MessageId), payload.GroupId, (ulong)i + 1);
                var bytes = new byte[OverviewDbLimits.IdentityEntryBytes];
                Assert.Equal(ContractError.None, IndexCodec.TryEncodeIdentityEntry(entry, bytes));
                Assert.Equal(ContractError.None, IndexCodec.TryDecodeIdentityEntry(bytes, out var roundTrip));
                Assert.Equal(entry, roundTrip);
            }
        }

        [Fact]
        public void Fuzz_RandomAndMutatedInputsDoNotThrow()
        {
            var random = new Random(99);
            for (var i = 0; i < 500; i++)
            {
                var length = random.Next(0, 600);
                var buffer = new byte[length];
                random.NextBytes(buffer);
                AssertNoThrow(buffer);
            }

            MutateAndDecode(GoldenVectors.Bytes("ingestion_batch"), random);
            MutateAndDecode(GoldenVectors.Bytes("log_frame"), random);
            MutateAndDecode(GoldenVectors.Bytes("identity_page"), random);
            MutateAndDecode(GoldenVectors.Bytes("manifest"), random);
            MutateAndDecode(GoldenVectors.Bytes("serving_block"), random);
        }

        private static void MutateAndDecode(byte[] golden, Random random)
        {
            for (var i = 0; i < 100; i++)
            {
                var copy = (byte[])golden.Clone();
                copy[random.Next(copy.Length)] ^= (byte)random.Next(1, 256);
                var cut = random.Next(0, copy.Length + 1);
                AssertNoThrow(copy.AsSpan(0, cut).ToArray());
            }
        }

        private static void AssertNoThrow(byte[] buffer)
        {
            var uncompressed = GoldenVectors.Bytes("serving_uncompressed");
            var exception = Record.Exception(() =>
            {
                _ = IngestionCodec.TryDecode(buffer, out _);
                _ = LogCodec.TryDecodeHeader(buffer, out _);
                _ = LogCodec.TryDecodeFrame(buffer, out _, out _);
                _ = IndexCodec.TryDecodeIdentityPage(buffer, out _);
                _ = IndexCodec.TryDecodeIdentityEntry(buffer, out _);
                _ = IndexCodec.TryDecodeSparseEntry(buffer, out _);
                _ = ServingCodec.TryDecodeRecord(buffer, out _, out _);
                _ = ServingCodec.TryDecodeBlock(buffer, uncompressed, out _);
                _ = ManifestCodec.TryDecode(buffer, out _);
            });
            Assert.Null(exception);
        }

        private static byte[] EncodingMessageId(int i) => System.Text.Encoding.ASCII.GetBytes($"<prop{i}@example.com>");

        private static byte[] RandomGroup(Random random)
        {
            var text = "g" + random.Next(0, 1000).ToString() + ".test";
            return System.Text.Encoding.ASCII.GetBytes(text);
        }

        private static byte[] RandomAscii(Random random, int min, int max)
        {
            var length = random.Next(min, max + 1);
            var bytes = new byte[length];
            for (var i = 0; i < length; i++)
            {
                bytes[i] = (byte)random.Next(0x21, 0x7F);
                if (bytes[i] == (byte)'\t')
                {
                    bytes[i] = (byte)'x';
                }
            }

            return bytes;
        }

        private static byte[] RandomBytes(Random random, int min, int max, bool allowHigh)
        {
            var length = random.Next(min, max + 1);
            var bytes = new byte[length];
            for (var i = 0; i < length; i++)
            {
                bytes[i] = allowHigh ? (byte)random.Next(0x21, 0xFF) : (byte)random.Next(0x21, 0x7F);
                if (bytes[i] is (byte)'\t' or (byte)'\r' or (byte)'\n' or 0)
                {
                    bytes[i] = (byte)'x';
                }
            }

            return bytes;
        }
    }
}
