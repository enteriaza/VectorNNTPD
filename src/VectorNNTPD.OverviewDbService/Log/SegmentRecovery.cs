using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Log
{
    /// <summary>How recovery classified one segment.</summary>
    public enum SegmentRecoveryKind
    {
        /// <summary>The segment ended on a valid frame boundary.</summary>
        Clean,

        /// <summary>An incomplete final frame was truncated.</summary>
        TornTailTruncated,
    }

    /// <summary>Result of scanning one segment.</summary>
    public sealed class SegmentRecoveryResult
    {
        /// <summary>Clean end or truncated torn tail.</summary>
        public SegmentRecoveryKind Kind { get; init; }

        /// <summary>Validated header.</summary>
        public required LogSegmentHeader Header { get; init; }

        /// <summary>Valid frames in log order.</summary>
        public required LogPayload[] Records { get; init; }

        /// <summary>Byte offset of each valid frame in the segment.</summary>
        public required long[] FrameOffsets { get; init; }

        /// <summary>Byte length of each valid frame.</summary>
        public required int[] FrameLengths { get; init; }

        /// <summary>File length after recovery.</summary>
        public long ValidLength { get; init; }

        /// <summary>Next log sequence after the last valid frame.</summary>
        public ulong NextLogSeq { get; init; }
    }

    /// <summary>
    /// Scans one OVLG segment and distinguishes a torn tail from corruption.
    /// </summary>
    public static class SegmentRecovery
    {
        /// <summary>
        /// Validates and optionally truncates one segment.
        /// </summary>
        /// <param name="path">Segment path.</param>
        /// <param name="partitionId">Expected partition.</param>
        /// <param name="segmentId">Expected segment identity.</param>
        /// <param name="allowTornTail">True only for the last segment.</param>
        /// <param name="storage">Used to flush a truncation.</param>
        /// <returns>Recovered records and the next sequence.</returns>
        public static SegmentRecoveryResult Recover(
            string path,
            ulong partitionId,
            ulong segmentId,
            bool allowTornTail,
            IDurableStorage storage)
        {
            using var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
            if (stream.Length < OverviewDbLimits.LogHeaderBytes)
            {
                throw new AppendLogException($"Segment '{path}' is shorter than the 64-byte header.");
            }

            Span<byte> headerBytes = stackalloc byte[OverviewDbLimits.LogHeaderBytes];
            ReadExactly(stream, headerBytes);
            var headerError = LogCodec.TryDecodeHeader(headerBytes, out var header);
            if (headerError != ContractError.None)
            {
                throw new AppendLogException($"Segment '{path}' has an invalid header: {headerError}.");
            }

            if (header!.PartitionId != partitionId || header.SegmentId != segmentId)
            {
                throw new AppendLogException($"Segment '{path}' identity does not match partition {partitionId} segment {segmentId}.");
            }

            var records = new List<LogPayload>();
            var offsets = new List<long>();
            var lengths = new List<int>();
            var expectedSeq = header.FirstLogSeq;
            var offset = (long)OverviewDbLimits.LogHeaderBytes;
            var prefix = new byte[OverviewDbLimits.LogFramePrefixBytes];

            while (offset < stream.Length)
            {
                var remaining = stream.Length - offset;
                if (remaining < OverviewDbLimits.LogFramePrefixBytes)
                {
                    return TruncateOrFail(stream, path, header, records, offsets, lengths, offset, allowTornTail, storage, "incomplete frame header");
                }

                stream.Position = offset;
                ReadExactly(stream, prefix);
                var payloadLength = BinaryPrimitivesReadUInt32(prefix);
                if (payloadLength == 0 || payloadLength > OverviewDbLimits.MaxLogPayloadBytes)
                {
                    throw new AppendLogException($"Segment '{path}' has a malformed frame length {payloadLength} at offset {offset}.");
                }

                var frameLength = OverviewDbLimits.LogFramePrefixBytes + (int)payloadLength;
                if (remaining < frameLength)
                {
                    return TruncateOrFail(stream, path, header, records, offsets, lengths, offset, allowTornTail, storage, "incomplete frame payload");
                }

                var frame = new byte[frameLength];
                prefix.CopyTo(frame, 0);
                ReadExactly(stream, frame.AsSpan(OverviewDbLimits.LogFramePrefixBytes));
                var decodeError = LogCodec.TryDecodeFrame(frame, out var payload, out _);
                if (decodeError != ContractError.None)
                {
                    throw new AppendLogException($"Segment '{path}' has a corrupt complete frame at offset {offset}: {decodeError}.");
                }

                if (payload!.LogSeq != expectedSeq)
                {
                    throw new AppendLogException($"Segment '{path}' sequence discontinuity at offset {offset}: expected {expectedSeq}, found {payload.LogSeq}.");
                }

                records.Add(payload);
                offsets.Add(offset);
                lengths.Add(frameLength);
                if (expectedSeq == ulong.MaxValue)
                {
                    throw new AppendLogException($"Segment '{path}' log sequence overflow.");
                }

                expectedSeq++;
                offset += frameLength;
            }

            return new SegmentRecoveryResult
            {
                Kind = SegmentRecoveryKind.Clean,
                Header = header,
                Records = [.. records],
                FrameOffsets = [.. offsets],
                FrameLengths = [.. lengths],
                ValidLength = offset,
                NextLogSeq = expectedSeq,
            };
        }

        /// <summary>Returns the segment file name for <paramref name="segmentId"/>.</summary>
        /// <param name="segmentId">Segment identity.</param>
        /// <returns>File name only.</returns>
        public static string FileName(ulong segmentId) => $"{segmentId:x16}.ovlg";

        private static SegmentRecoveryResult TruncateOrFail(
            FileStream stream,
            string path,
            LogSegmentHeader header,
            List<LogPayload> records,
            List<long> offsets,
            List<int> lengths,
            long validLength,
            bool allowTornTail,
            IDurableStorage storage,
            string reason)
        {
            if (!allowTornTail)
            {
                throw new AppendLogException($"Segment '{path}' has {reason} and is not the last segment. Recovery fails closed.");
            }

            stream.SetLength(validLength);
            storage.FlushFile(stream);
            return new SegmentRecoveryResult
            {
                Kind = SegmentRecoveryKind.TornTailTruncated,
                Header = header,
                Records = [.. records],
                FrameOffsets = [.. offsets],
                FrameLengths = [.. lengths],
                ValidLength = validLength,
                NextLogSeq = records.Count == 0 ? header.FirstLogSeq : records[^1].LogSeq + 1,
            };
        }

        private static void ReadExactly(FileStream stream, Span<byte> destination)
        {
            var read = 0;
            while (read < destination.Length)
            {
                var n = stream.Read(destination[read..]);
                if (n == 0)
                {
                    throw new AppendLogException("Unexpected end of segment while reading a previously measured range.");
                }

                read += n;
            }
        }

        private static uint BinaryPrimitivesReadUInt32(ReadOnlySpan<byte> prefix) =>
            System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(prefix);
    }
}
