using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>How locator recovery classified one segment.</summary>
    public enum LocatorSegmentRecoveryKind
    {
        /// <summary>The segment ended on a valid frame boundary.</summary>
        Clean,

        /// <summary>An incomplete final frame was truncated.</summary>
        TornTailTruncated,
    }

    /// <summary>Result of scanning one locator segment.</summary>
    public sealed class LocatorSegmentRecoveryResult
    {
        /// <summary>Clean end or truncated torn tail.</summary>
        public LocatorSegmentRecoveryKind Kind { get; init; }

        /// <summary>Validated header.</summary>
        public required LocatorSegmentHeader Header { get; init; }

        /// <summary>Valid frames in log order.</summary>
        public required LocatorMembershipReference[] Records { get; init; }

        /// <summary>File length after recovery.</summary>
        public long ValidLength { get; init; }

        /// <summary>Next implicit log sequence after the last valid frame.</summary>
        public ulong NextLogSeq { get; init; }
    }

    /// <summary>
    /// Scans one OVLL segment and distinguishes a torn tail from corruption.
    /// </summary>
    public static class LocatorSegmentRecovery
    {
        /// <summary>
        /// Validates and optionally truncates one locator segment.
        /// </summary>
        /// <param name="path">Segment path.</param>
        /// <param name="shardId">Expected shard identity.</param>
        /// <param name="segmentId">Expected segment identity.</param>
        /// <param name="allowTornTail">True only for the last segment.</param>
        /// <param name="storage">Used to flush a truncation.</param>
        /// <param name="committedWatermark">
        /// Sidecar watermark when present. A torn suffix is truncated only when doing so would not
        /// leave the recovered log behind this watermark.
        /// </param>
        /// <returns>Recovered records and the next sequence.</returns>
        /// <exception cref="LocatorShardException">Thrown when the segment is corrupt or structurally invalid.</exception>
        public static LocatorSegmentRecoveryResult Recover(
            string path,
            ulong shardId,
            ulong segmentId,
            bool allowTornTail,
            IDurableStorage storage,
            ulong? committedWatermark = null)
        {
            using var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
            if (stream.Length < LocatorLimits.SegmentHeaderBytes)
            {
                throw new LocatorShardException($"Locator segment '{path}' is shorter than the 64-byte header.");
            }

            Span<byte> headerBytes = stackalloc byte[LocatorLimits.SegmentHeaderBytes];
            ReadExactly(stream, headerBytes);
            var headerError = LocatorLogCodec.TryDecodeHeader(headerBytes, out var header);
            if (headerError != ContractError.None)
            {
                throw new LocatorShardException($"Locator segment '{path}' has an invalid header: {headerError}.");
            }

            if (header!.ShardId != shardId || header.SegmentId != segmentId)
            {
                throw new LocatorShardException($"Locator segment '{path}' identity does not match shard {shardId} segment {segmentId}.");
            }

            if (header.FirstLogSeq == 0)
            {
                throw new LocatorShardException($"Locator segment '{path}' has an invalid first_log_seq.");
            }

            var records = new List<LocatorMembershipReference>();
            var expectedSeq = header.FirstLogSeq;
            var offset = (long)LocatorLimits.SegmentHeaderBytes;
            var prefix = new byte[LocatorLimits.FramePrefixBytes];

            while (offset < stream.Length)
            {
                var remaining = stream.Length - offset;
                if (remaining < LocatorLimits.FramePrefixBytes)
                {
                    return TruncateOrFail(stream, path, header, records, offset, expectedSeq, allowTornTail, storage, committedWatermark, "incomplete frame header");
                }

                stream.Position = offset;
                ReadExactly(stream, prefix);
                var payloadLength = LittleEndian.ReadUInt32(prefix, 0);
                if (payloadLength == 0 || payloadLength > LocatorLimits.MaxPayloadBytes)
                {
                    throw new LocatorShardException($"Locator segment '{path}' has a malformed frame length {payloadLength} at offset {offset}.");
                }

                var frameLength = LocatorLimits.FramePrefixBytes + (int)payloadLength;
                if (remaining < frameLength)
                {
                    return TruncateOrFail(stream, path, header, records, offset, expectedSeq, allowTornTail, storage, committedWatermark, "incomplete frame payload");
                }

                var frame = new byte[frameLength];
                prefix.CopyTo(frame, 0);
                ReadExactly(stream, frame.AsSpan(LocatorLimits.FramePrefixBytes));
                var decodeError = LocatorRecordCodec.TryDecodeFrame(frame, out var reference);
                if (decodeError != ContractError.None)
                {
                    throw new LocatorShardException($"Locator segment '{path}' has a corrupt complete frame at offset {offset}: {decodeError}.");
                }

                records.Add(reference!);
                if (expectedSeq == ulong.MaxValue)
                {
                    throw new LocatorShardException($"Locator segment '{path}' log sequence overflow.");
                }

                expectedSeq++;
                offset += frameLength;
            }

            return new LocatorSegmentRecoveryResult
            {
                Kind = LocatorSegmentRecoveryKind.Clean,
                Header = header,
                Records = [.. records],
                ValidLength = offset,
                NextLogSeq = expectedSeq,
            };
        }

        /// <summary>Returns the locator segment file name for <paramref name="segmentId"/>.</summary>
        /// <param name="segmentId">Segment identity.</param>
        /// <returns>File name only.</returns>
        public static string FileName(ulong segmentId) => $"{segmentId:x16}.ovll";

        /// <summary>
        /// Truncates an incomplete last-segment suffix, or fails closed when truncation is not permitted.
        /// </summary>
        /// <param name="stream">Open segment stream.</param>
        /// <param name="path">Segment path used in failure messages.</param>
        /// <param name="header">Validated segment header.</param>
        /// <param name="records">Complete frames recovered before the torn suffix.</param>
        /// <param name="validLength">File length of the last valid frame boundary.</param>
        /// <param name="nextLogSeq">Next implicit sequence after the last complete frame.</param>
        /// <param name="allowTornTail">True only for the last segment.</param>
        /// <param name="storage">Used to flush a permitted truncation.</param>
        /// <param name="committedWatermark">Sidecar watermark when present.</param>
        /// <param name="reason">Incomplete-suffix description.</param>
        /// <returns>The truncated recovery result.</returns>
        /// <remarks>
        /// A complete CRC-invalid frame never reaches this method.
        /// When <paramref name="committedWatermark"/> is present, truncation is refused if the recovered
        /// log sequence would fall behind that watermark. The original bytes are left unchanged.
        /// </remarks>
        private static LocatorSegmentRecoveryResult TruncateOrFail(
            FileStream stream,
            string path,
            LocatorSegmentHeader header,
            List<LocatorMembershipReference> records,
            long validLength,
            ulong nextLogSeq,
            bool allowTornTail,
            IDurableStorage storage,
            ulong? committedWatermark,
            string reason)
        {
            if (!allowTornTail)
            {
                throw new LocatorShardException($"Locator segment '{path}' has {reason} and is not the last segment. Recovery fails closed.");
            }

            var recoveredLastSeq = nextLogSeq - 1;
            if (committedWatermark is ulong watermark && watermark > recoveredLastSeq)
            {
                throw new LocatorShardException(
                    $"Locator sidecar watermark {watermark} is ahead of recovered log sequence {recoveredLastSeq}. Recovery fails closed without truncating the torn acknowledged tail.");
            }

            stream.SetLength(validLength);
            storage.FlushFile(stream);
            return new LocatorSegmentRecoveryResult
            {
                Kind = LocatorSegmentRecoveryKind.TornTailTruncated,
                Header = header,
                Records = [.. records],
                ValidLength = validLength,
                NextLogSeq = nextLogSeq,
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
                    throw new LocatorShardException("Unexpected end of locator segment while reading a previously measured range.");
                }

                read += n;
            }
        }
    }
}
