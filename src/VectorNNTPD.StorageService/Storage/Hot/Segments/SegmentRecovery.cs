using System.Diagnostics;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Scans segment files and rebuilds <see cref="SegmentArticleIndex"/>. Segment files are the
    /// source of truth; the index is derived and first-wins by scan order (segment id, then offset).
    /// </summary>
    internal static class SegmentRecovery
    {
        /// <summary>
        /// Discovers <c>*.hsg</c> files under <paramref name="storeRoot"/>, validates headers, scans
        /// records, and populates <paramref name="index"/>.
        /// </summary>
        /// <param name="storeRoot">Hot store root.</param>
        /// <param name="index">Target index.</param>
        /// <param name="clearIndex">
        /// When true (default), clears <paramref name="index"/> first. When false, merges with
        /// first-wins (used after loading a durable SQLite index).
        /// </param>
        public static SegmentRecoveryReport Recover(
            string storeRoot,
            SegmentArticleIndex index,
            bool clearIndex = true)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(storeRoot);
            ArgumentNullException.ThrowIfNull(index);

            var sw = Stopwatch.StartNew();
            if (clearIndex)
            {
                index.Clear();
            }

            var notes = new List<string>();
            var corrupt = new List<uint>();
            long accepted = 0;
            long duplicates = 0;
            long incompleteTrailing = 0;
            uint highest = 0;
            var files = DiscoverSegmentFiles(storeRoot);
            Span<byte> headerBuf = stackalloc byte[SegmentRecordFormat.RecordHeaderSize];
            Span<byte> digest = stackalloc byte[HashedMessageId.Length];
            Span<byte> trailerBuf = stackalloc byte[SegmentRecordFormat.RecordTrailerSize];
            Span<byte> segHeader = stackalloc byte[SegmentRecordFormat.SegmentHeaderSize];
            var payloadBuffer = Array.Empty<byte>();

            foreach (var path in files)
            {
                using var stream = new FileStream(
                    path,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.ReadWrite,
                    bufferSize: 64 * 1024,
                    FileOptions.SequentialScan);

                if (stream.Length < SegmentRecordFormat.SegmentHeaderSize)
                {
                    incompleteTrailing += stream.Length;
                    notes.Add("Short segment file ignored: " + Path.GetFileName(path));
                    continue;
                }

                var headerRead = stream.Read(segHeader);
                if (headerRead != SegmentRecordFormat.SegmentHeaderSize
                    || !SegmentRecordFormat.TryReadSegmentHeader(segHeader, out var segmentId, out _, out _))
                {
                    notes.Add("Invalid segment header: " + Path.GetFileName(path));
                    continue;
                }

                if (segmentId > highest)
                {
                    highest = segmentId;
                }

                var logicalEnd = stream.Length;
                var cursor = (long)SegmentRecordFormat.SegmentHeaderSize;
                while (cursor < logicalEnd)
                {
                    var remaining = logicalEnd - cursor;
                    if (remaining < SegmentRecordFormat.RecordHeaderSize)
                    {
                        incompleteTrailing += remaining;
                        break;
                    }

                    stream.Position = cursor;
                    if (stream.Read(headerBuf) != SegmentRecordFormat.RecordHeaderSize)
                    {
                        incompleteTrailing += remaining;
                        break;
                    }

                    if (!SegmentRecordFormat.TryReadRecordHeader(headerBuf, digest, out var payloadLength, out var expectedCrc))
                    {
                        // Distinguish incomplete zeroed provisional header at EOF from mid-file corruption.
                        if (IsAllZero(headerBuf) && cursor + SegmentRecordFormat.RecordHeaderSize >= logicalEnd)
                        {
                            incompleteTrailing += remaining;
                            break;
                        }

                        corrupt.Add(segmentId);
                        notes.Add(
                            "Corrupt record magic/header at offset " + cursor.ToString()
                            + " in segment " + segmentId.ToString() + ".");
                        break;
                    }

                    var recordSize = SegmentRecordFormat.RecordSize(payloadLength);
                    if (remaining < recordSize)
                    {
                        // Includes interrupted provisional headers (length still 0) without a trailer.
                        incompleteTrailing += remaining;
                        break;
                    }

                    // Technical bound: refuse to allocate a payload larger than remaining file octets
                    // (already covered) or Array.MaxLength — not an article-size policy.
                    if (payloadLength > Array.MaxLength)
                    {
                        corrupt.Add(segmentId);
                        notes.Add(
                            "Record payload length " + payloadLength.ToString()
                            + " exceeds allocatable array length at offset " + cursor.ToString()
                            + " in segment " + segmentId.ToString() + ".");
                        break;
                    }

                    if (payloadBuffer.Length < Math.Max(payloadLength, 1))
                    {
                        payloadBuffer = GC.AllocateUninitializedArray<byte>(Math.Max(payloadLength, 64 * 1024));
                    }

                    var payloadSpan = payloadBuffer.AsSpan(0, payloadLength);
                    if (payloadLength > 0 && stream.Read(payloadSpan) != payloadLength)
                    {
                        incompleteTrailing += remaining;
                        break;
                    }

                    if (stream.Read(trailerBuf) != SegmentRecordFormat.RecordTrailerSize
                        || !SegmentRecordFormat.IsValidTrailer(trailerBuf))
                    {
                        incompleteTrailing += remaining;
                        break;
                    }

                    var actualCrc = SegmentRecordFormat.ComputePayloadCrc(payloadSpan);
                    if (actualCrc != expectedCrc)
                    {
                        // Provisional header (len/CRC still 0) with trailing payload looks like a CRC miss;
                        // if CRC field is still zero and length is zero, treat as incomplete publish.
                        if (payloadLength == 0 && expectedCrc == 0)
                        {
                            incompleteTrailing += remaining;
                            break;
                        }

                        corrupt.Add(segmentId);
                        notes.Add(
                            "CRC mismatch at offset " + cursor.ToString()
                            + " in segment " + segmentId.ToString() + ".");
                        break;
                    }

                    var id = HashedMessageId.FromDigest(digest);
                    var entry = new SegmentIndexEntry(segmentId, cursor, payloadLength);
                    if (index.TryAdd(id, entry))
                    {
                        accepted++;
                    }
                    else
                    {
                        duplicates++;
                    }

                    cursor += recordSize;
                }
            }

            sw.Stop();
            return new SegmentRecoveryReport(
                SegmentFilesScanned: files.Count,
                RecordsAccepted: accepted,
                DuplicateRecordsSkipped: duplicates,
                IncompleteTrailingBytes: incompleteTrailing,
                CorruptSegments: corrupt,
                HighestSegmentId: highest,
                Elapsed: sw.Elapsed,
                Notes: notes);
        }

        /// <summary>Enumerates completed hot <c>.hsg</c> files under <paramref name="storeRoot"/> for recovery scan.</summary>
        private static List<string> DiscoverSegmentFiles(string storeRoot)
        {
            // Flat hot layout: {storeRoot}/seg-*.hsg only. Ascending id keeps first-wins deterministic.
            return SegmentPathLayout.EnumerateHotSegmentFiles(storeRoot)
                .Select(static path =>
                {
                    var name = Path.GetFileNameWithoutExtension(path);
                    uint id = 0;
                    if (name.StartsWith("seg-", StringComparison.Ordinal)
                        && uint.TryParse(name.AsSpan(4), out var parsed))
                    {
                        id = parsed;
                    }

                    return (Id: id, Path: path);
                })
                .OrderBy(static x => x.Id)
                .ThenBy(static x => x.Path, StringComparer.OrdinalIgnoreCase)
                .Select(static x => x.Path)
                .ToList();
        }

        /// <summary>True when every octet in <paramref name="data"/> is zero (incomplete trailing pad detection).</summary>
        private static bool IsAllZero(ReadOnlySpan<byte> data)
        {
            for (var i = 0; i < data.Length; i++)
            {
                if (data[i] != 0)
                {
                    return false;
                }
            }

            return true;
        }
    }
}
