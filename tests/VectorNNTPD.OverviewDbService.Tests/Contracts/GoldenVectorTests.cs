using System.Text;

namespace VectorNNTPD.OverviewDbService.Tests.Contracts
{
    public sealed class GoldenVectorTests
    {
        [Fact]
        public void Crc32C_MatchesIndependentCheckValue()
        {
            Assert.Equal(OverviewDbLimits.Crc32CCheckValue, Crc32C.Compute("123456789"u8));
            Assert.Equal(GoldenVectors.Text("crc32c_check_123456789"), Crc32C.Compute("123456789"u8).ToString("x8"));
        }

        [Fact]
        public void IngestionBatch_MatchesIndependentGoldenBytes()
        {
            var golden = GoldenVectors.Bytes("ingestion_batch");
            Assert.Equal(ContractError.None, IngestionCodec.TryDecode(golden, out var batch));
            Assert.NotNull(batch);
            Assert.Equal(42UL, batch.ProducerId);
            Assert.Equal(7UL, batch.FirstProducerSeq);
            Assert.Equal("<phase1@example.com>"u8.ToArray(), batch.Records[0].MessageId);
            Assert.Equal("alt.test"u8.ToArray(), batch.Records[0].Newsgroups[0]);
            Assert.Empty(batch.Records[0].References);
            Assert.Empty(batch.Records[0].DateRaw);

            var encoded = new byte[golden.Length];
            Assert.Equal(ContractError.None, IngestionCodec.TryEncode(batch, encoded, out var written));
            Assert.Equal(golden.Length, written);
            Assert.Equal(golden, encoded);
            Assert.Equal(OverviewDbLimits.BatchContractVersion1, batch.ContractVersion);
        }

        [Fact]
        public void IngestionBatchV2_MatchesIndependentGoldenBytes()
        {
            var golden = GoldenVectors.Bytes("ingestion_batch_v2");
            Assert.Equal(32 + (GoldenVectors.Bytes("ingestion_batch").Length - 28), golden.Length);
            Assert.Equal(ContractError.None, IngestionCodec.TryDecode(golden, out var batch));
            Assert.NotNull(batch);
            Assert.Equal(OverviewDbLimits.BatchContractVersion2, batch.ContractVersion);
            Assert.Equal("<phase1@example.com>"u8.ToArray(), batch.Records[0].MessageId);

            var encoded = new byte[golden.Length];
            Assert.Equal(ContractError.None, IngestionCodec.TryEncode(batch, encoded, out var written));
            Assert.Equal(golden.Length, written);
            Assert.Equal(golden, encoded);
        }

        [Fact]
        public void LogStructures_MatchIndependentGoldenBytes()
        {
            var headerBytes = GoldenVectors.Bytes("log_segment_header");
            Assert.Equal(64, headerBytes.Length);
            Assert.Equal(ContractError.None, LogCodec.TryDecodeHeader(headerBytes, out var header));
            var encodedHeader = new byte[64];
            Assert.Equal(ContractError.None, LogCodec.TryEncodeHeader(header!, encodedHeader));
            Assert.Equal(headerBytes, encodedHeader);

            var frame = GoldenVectors.Bytes("log_frame");
            Assert.Equal(ContractError.None, LogCodec.TryDecodeFrame(frame, out var payload, out var consumed));
            Assert.Equal(frame.Length, consumed);
            Assert.Equal("<phase1@example.com>"u8.ToArray(), payload!.MessageId);
            var encodedFrame = new byte[frame.Length];
            Assert.Equal(ContractError.None, LogCodec.TryEncodeFrame(payload, encodedFrame, out var written));
            Assert.Equal(frame, encodedFrame.AsSpan(0, written).ToArray());
        }

        [Fact]
        public void IdentityStructures_MatchIndependentGoldenBytes()
        {
            var messageId = Encoding.ASCII.GetBytes(GoldenVectors.Text("message_id"));
            Assert.Equal(Convert.ToUInt64(GoldenVectors.Text("fingerprint"), 16), Fingerprint.Compute(messageId));

            var entryBytes = GoldenVectors.Bytes("identity_entry");
            Assert.Equal(OverviewDbLimits.IdentityEntryBytes, entryBytes.Length);
            Assert.Equal(ContractError.None, IndexCodec.TryDecodeIdentityEntry(entryBytes, out var entry));
            Assert.Equal(10u, entry.GroupId);
            Assert.Equal(1UL, entry.ArticleNumber);
            var encodedEntry = new byte[OverviewDbLimits.IdentityEntryBytes];
            Assert.Equal(ContractError.None, IndexCodec.TryEncodeIdentityEntry(entry, encodedEntry));
            Assert.Equal(entryBytes, encodedEntry);

            var pageBytes = GoldenVectors.Bytes("identity_page");
            Assert.Equal(4096, pageBytes.Length);
            Assert.Equal(ContractError.None, IndexCodec.TryDecodeIdentityPage(pageBytes, out var page));
            Assert.Single(page!.Entries);
            var encodedPage = new byte[4096];
            Assert.Equal(ContractError.None, IndexCodec.TryEncodeIdentityPage(page, encodedPage));
            Assert.Equal(pageBytes, encodedPage);
        }

        [Fact]
        public void SparseFenceGroupAndServing_MatchIndependentGoldenBytes()
        {
            var sparseBytes = GoldenVectors.Bytes("sparse_entry");
            Assert.Equal(32, sparseBytes.Length);
            Assert.Equal(ContractError.None, IndexCodec.TryDecodeSparseEntry(sparseBytes, out var sparse));
            var encodedSparse = new byte[32];
            Assert.Equal(ContractError.None, IndexCodec.TryEncodeSparseEntry(sparse!, encodedSparse));
            Assert.Equal(sparseBytes, encodedSparse);

            var fenceBytes = GoldenVectors.Bytes("fence_entry");
            Assert.Equal(ContractError.None, IndexCodec.TryDecodeFenceEntry(fenceBytes, out var fence));
            var encodedFence = new byte[24];
            Assert.Equal(ContractError.None, IndexCodec.TryEncodeFenceEntry(fence!, encodedFence));
            Assert.Equal(fenceBytes, encodedFence);

            var groupBytes = GoldenVectors.Bytes("group_entry");
            Assert.Equal(ContractError.None, IndexCodec.TryDecodeGroupEntry(groupBytes, out var group));
            var encodedGroup = new byte[32];
            Assert.Equal(ContractError.None, IndexCodec.TryEncodeGroupEntry(group!, encodedGroup));
            Assert.Equal(groupBytes, encodedGroup);

            var uncompressed = GoldenVectors.Bytes("serving_uncompressed");
            Assert.Equal(ContractError.None, ServingCodec.TryDecodeRecord(uncompressed, out var record, out var consumed));
            Assert.Equal(uncompressed.Length, consumed);
            Assert.NotNull(record);
            var blockBytes = GoldenVectors.Bytes("serving_block");
            Assert.Equal(ContractError.None, ServingCodec.TryDecodeBlock(blockBytes, uncompressed, out var block));
            var encodedBlock = new byte[blockBytes.Length];
            Assert.Equal(ContractError.None, ServingCodec.TryEncodeBlock(block!, encodedBlock, out var written));
            Assert.Equal(blockBytes, encodedBlock.AsSpan(0, written).ToArray());
        }

        [Fact]
        public void Manifest_MatchesIndependentGoldenBytes()
        {
            var golden = GoldenVectors.Bytes("manifest");
            Assert.Equal(ContractError.None, ManifestCodec.TryDecode(golden, out var manifest));
            Assert.Equal(3UL, manifest!.PartitionId);
            Assert.Equal(4UL, manifest.Generation);
            Assert.Equal("log/0000000000000009.ovlg"u8.ToArray(), manifest.Files[0].Path);
            var encoded = new byte[golden.Length];
            Assert.Equal(ContractError.None, ManifestCodec.TryEncode(manifest, encoded, out var written));
            Assert.Equal(golden, encoded.AsSpan(0, written).ToArray());
        }

        [Fact]
        public void CanonicalDate_MatchesIndependentGoldenText()
        {
            Span<byte> date = stackalloc byte[31];
            Assert.True(CanonicalDate.TryFormat(GoldenVectors.Int64("canonical_utc"), date));
            Assert.Equal(GoldenVectors.Text("canonical_date"), Encoding.ASCII.GetString(date));
        }
    }
}
