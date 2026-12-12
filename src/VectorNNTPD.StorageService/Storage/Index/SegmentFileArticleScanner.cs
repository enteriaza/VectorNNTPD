using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>
    /// Scans one published <c>.hsg</c> file and returns article locators without mutating a shared index.
    /// </summary>
    /// <remarks>
    /// Used by explicit offline rebuild / maintenance import and by read-only discrepancy detection.
    /// Payload octets are treated as <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> under CRC.
    /// </remarks>
    internal static class SegmentFileArticleScanner
    {
        /// <summary>
        /// Reads validated records from <paramref name="path"/>. Incomplete trailing records are skipped.
        /// Mid-file corruption stops the scan and sets <paramref name="corrupt"/>.
        /// </summary>
        /// <param name="path">Absolute published segment path.</param>
        /// <param name="segmentId">Segment id from the file header when readable; otherwise zero.</param>
        /// <param name="fileLength">Observed file length.</param>
        /// <param name="corrupt">
        /// <see langword="true"/> when mid-file corruption was detected; incomplete trailing data alone
        /// does not set this flag.
        /// </param>
        /// <param name="note">Non-secret diagnostic note when short, corrupt, or truncated.</param>
        /// <returns>Validated article locators (may be empty).</returns>
        public static IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> Scan(
            string path,
            out uint segmentId,
            out long fileLength,
            out bool corrupt,
            out string? note)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(path);
            corrupt = false;
            note = null;
            segmentId = 0;
            fileLength = 0;
            var results = new List<(HashedMessageId, SegmentIndexEntry)>();

            using var stream = new FileStream(
                path,
                FileMode.Open,
                FileAccess.Read,
                FileShare.ReadWrite,
                bufferSize: 64 * 1024,
                FileOptions.SequentialScan);
            fileLength = stream.Length;
            if (stream.Length < SegmentRecordFormat.SegmentHeaderSize)
            {
                note = "Short segment file.";
                return results;
            }

            Span<byte> segHeader = stackalloc byte[SegmentRecordFormat.SegmentHeaderSize];
            if (stream.Read(segHeader) != SegmentRecordFormat.SegmentHeaderSize
                || !SegmentRecordFormat.TryReadSegmentHeader(segHeader, out segmentId, out _, out _))
            {
                note = "Invalid segment header.";
                corrupt = true;
                return results;
            }

            Span<byte> headerBuf = stackalloc byte[SegmentRecordFormat.RecordHeaderSize];
            Span<byte> digest = stackalloc byte[HashedMessageId.Length];
            Span<byte> trailerBuf = stackalloc byte[SegmentRecordFormat.RecordTrailerSize];
            var payloadBuffer = Array.Empty<byte>();
            var logicalEnd = stream.Length;
            var cursor = (long)SegmentRecordFormat.SegmentHeaderSize;

            while (cursor < logicalEnd)
            {
                var remaining = logicalEnd - cursor;
                if (remaining < SegmentRecordFormat.RecordHeaderSize)
                {
                    break;
                }

                stream.Position = cursor;
                if (stream.Read(headerBuf) != SegmentRecordFormat.RecordHeaderSize)
                {
                    break;
                }

                if (!SegmentRecordFormat.TryReadRecordHeader(headerBuf, digest, out var payloadLength, out var expectedCrc))
                {
                    if (IsAllZero(headerBuf) && cursor + SegmentRecordFormat.RecordHeaderSize >= logicalEnd)
                    {
                        break;
                    }

                    corrupt = true;
                    note = "Corrupt record header at offset " + cursor.ToString() + ".";
                    break;
                }

                var recordSize = SegmentRecordFormat.RecordSize(payloadLength);
                if (remaining < recordSize)
                {
                    break;
                }

                if (payloadLength > Array.MaxLength)
                {
                    corrupt = true;
                    note = "Payload length exceeds allocatable array at offset " + cursor.ToString() + ".";
                    break;
                }

                if (payloadBuffer.Length < Math.Max(payloadLength, 1))
                {
                    payloadBuffer = GC.AllocateUninitializedArray<byte>(Math.Max(payloadLength, 64 * 1024));
                }

                var payloadSpan = payloadBuffer.AsSpan(0, payloadLength);
                if (payloadLength > 0 && stream.Read(payloadSpan) != payloadLength)
                {
                    break;
                }

                if (stream.Read(trailerBuf) != SegmentRecordFormat.RecordTrailerSize
                    || !SegmentRecordFormat.IsValidTrailer(trailerBuf))
                {
                    break;
                }

                var actualCrc = SegmentRecordFormat.ComputePayloadCrc(payloadSpan);
                if (actualCrc != expectedCrc)
                {
                    if (payloadLength == 0 && expectedCrc == 0)
                    {
                        break;
                    }

                    corrupt = true;
                    note = "CRC mismatch at offset " + cursor.ToString() + ".";
                    break;
                }

                var key = HashedMessageId.FromDigest(digest);
                results.Add((key, new SegmentIndexEntry(segmentId, cursor, payloadLength)));
                cursor += recordSize;
            }

            return results;
        }

        /// <summary>Returns <see langword="true"/> when every octet in <paramref name="span"/> is zero.</summary>
        /// <param name="span">Bytes to inspect.</param>
        /// <returns><see langword="true"/> when all zeros.</returns>
        private static bool IsAllZero(ReadOnlySpan<byte> span)
        {
            foreach (var b in span)
            {
                if (b != 0)
                {
                    return false;
                }
            }

            return true;
        }
    }
}
