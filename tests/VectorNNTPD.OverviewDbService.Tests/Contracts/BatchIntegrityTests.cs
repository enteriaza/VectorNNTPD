namespace VectorNNTPD.OverviewDbService.Tests.Contracts
{
    public sealed class BatchIntegrityTests
    {
        [Fact]
        public void Version2HeaderCorruption_IsRejectedEvenWhenPayloadIsIntact()
        {
            var batch = GoldenVectors.Bytes("ingestion_batch_v2");
            batch[8] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, IngestionCodec.TryDecode(batch, out _));

            var count = GoldenVectors.Bytes("ingestion_batch_v2");
            count[6] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, IngestionCodec.TryDecode(count, out _));

            var payloadCrc = GoldenVectors.Bytes("ingestion_batch_v2");
            payloadCrc[24] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, IngestionCodec.TryDecode(payloadCrc, out _));

            var headerCrc = GoldenVectors.Bytes("ingestion_batch_v2");
            headerCrc[28] ^= 0x01;
            Assert.Equal(ContractError.ChecksumMismatch, IngestionCodec.TryDecode(headerCrc, out _));
        }

        [Fact]
        public void Version1HeaderProducerIdCorruption_IsNotCoveredByPayloadCrc()
        {
            var batch = GoldenVectors.Bytes("ingestion_batch");
            batch[8] ^= 0x01;
            Assert.Equal(ContractError.None, IngestionCodec.TryDecode(batch, out var decoded));
            Assert.NotEqual(42UL, decoded!.ProducerId);
        }

        [Fact]
        public void SequenceGapDuplicateAndOverflow_AreRejected()
        {
            Assert.False(IngestionCodec.IsExpectedProducerSeq(ulong.MaxValue, 1, 0));
            Assert.True(IngestionCodec.IsExpectedProducerSeq(ulong.MaxValue, 0, ulong.MaxValue));

            var gap = new IngestionBatch
            {
                ProducerId = 1,
                FirstProducerSeq = 5,
                Records =
                [
                    Record(5),
                    Record(7),
                ],
            };
            Assert.Equal(ContractError.InvalidField, IngestionCodec.GetEncodedSize(gap, out _));

            var duplicate = new IngestionBatch
            {
                ProducerId = 1,
                FirstProducerSeq = 5,
                Records =
                [
                    Record(5),
                    Record(5),
                ],
            };
            Assert.Equal(ContractError.InvalidField, IngestionCodec.GetEncodedSize(duplicate, out _));

            var overflow = new IngestionBatch
            {
                ProducerId = 1,
                FirstProducerSeq = ulong.MaxValue,
                Records =
                [
                    Record(ulong.MaxValue),
                    Record(0),
                ],
            };
            Assert.Equal(ContractError.InvalidField, IngestionCodec.GetEncodedSize(overflow, out _));
        }

        [Fact]
        public void EmptyBatch_IsRejected()
        {
            var empty = new IngestionBatch
            {
                ProducerId = 1,
                FirstProducerSeq = 1,
                Records = [],
            };
            Assert.Equal(ContractError.InvalidLength, IngestionCodec.GetEncodedSize(empty, out _));
        }

        [Fact]
        public void ContiguousBoundarySequence_RoundTrips()
        {
            var batch = new IngestionBatch
            {
                ProducerId = 3,
                FirstProducerSeq = ulong.MaxValue,
                Records = [Record(ulong.MaxValue)],
            };
            Assert.Equal(ContractError.None, IngestionCodec.GetEncodedSize(batch, out var size));
            var encoded = new byte[size];
            Assert.Equal(ContractError.None, IngestionCodec.TryEncode(batch, encoded, out _));
            Assert.Equal(ContractError.None, IngestionCodec.TryDecode(encoded, out var decoded));
            Assert.Equal(ulong.MaxValue, decoded!.Records[0].ProducerSeq);
            Assert.Equal(OverviewDbLimits.BatchContractVersion2, decoded.ContractVersion);
        }

        private static IngestionRecord Record(ulong seq) =>
            new()
            {
                SourceKind = SourceKind.Live,
                DateMode = DateMode.Canonical,
                CanonicalUtc = 1798027200,
                Bytes = 1,
                Lines = 1,
                ProducerSeq = seq,
                MessageId = "<phase1@example.com>"u8.ToArray(),
                Subject = "s"u8.ToArray(),
                From = "f"u8.ToArray(),
                References = Array.Empty<byte>(),
                DateRaw = Array.Empty<byte>(),
                Newsgroups = ["alt.test"u8.ToArray()],
            };
    }
}
