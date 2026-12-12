using System.Buffers.Binary;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// On-disk layout for append-only hot segment files (format version 1).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Segment file header (64 octets, little-endian):
    /// magic <c>HSG1</c>, version, header size, segment id, writer partition, created unix-ms, reserved.
    /// </para>
    /// <para>
    /// Per-record layout:
    /// magic <c>REC1</c> (4) + version/flags/reserved (4) + BLAKE3 digest (32) + payload length (4) +
    /// IEEE CRC-32 of payload (4) + payload octets (<see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/>) +
    /// trailer magic <c>END1</c> (4). Fixed overhead is <see cref="RecordOverheadBytes"/> octets.
    /// </para>
    /// <para>
    /// Incomplete trailing records (truncated header, payload, or trailer) are ignored at recovery;
    /// a magic/CRC failure before the logical end is treated as fatal corruption for that segment.
    /// </para>
    /// </remarks>
    internal static class SegmentRecordFormat
    {
        /// <summary>Segment file magic <c>HSG1</c>.</summary>
        public const uint SegmentMagic = 0x31475348;

        /// <summary>Record header magic <c>REC1</c>.</summary>
        public const uint RecordMagic = 0x31434552;

        /// <summary>Record trailer magic <c>END1</c>.</summary>
        public const uint TrailerMagic = 0x31444E45;

        /// <summary>Current on-disk format version.</summary>
        public const byte FormatVersion = 1;

        /// <summary>Fixed segment file header size.</summary>
        public const int SegmentHeaderSize = 64;

        /// <summary>Fixed record prefix size before the payload.</summary>
        public const int RecordHeaderSize = 48;

        /// <summary>Fixed record trailer size after the payload.</summary>
        public const int RecordTrailerSize = 4;

        /// <summary>Octets added to each payload (<see cref="RecordHeaderSize"/> + <see cref="RecordTrailerSize"/>).</summary>
        public const int RecordOverheadBytes = RecordHeaderSize + RecordTrailerSize;

        /// <summary>Writes a new segment file header into <paramref name="destination"/>.</summary>
        public static void WriteSegmentHeader(
            Span<byte> destination,
            uint segmentId,
            uint writerPartition,
            long createdUnixMs)
        {
            if (destination.Length < SegmentHeaderSize)
            {
                throw new ArgumentException("Destination shorter than segment header.", nameof(destination));
            }

            destination.Clear();
            BinaryPrimitives.WriteUInt32LittleEndian(destination, SegmentMagic);
            destination[4] = FormatVersion;
            destination[5] = SegmentHeaderSize;
            BinaryPrimitives.WriteUInt32LittleEndian(destination[8..], segmentId);
            BinaryPrimitives.WriteUInt32LittleEndian(destination[12..], writerPartition);
            BinaryPrimitives.WriteInt64LittleEndian(destination[16..], createdUnixMs);
        }

        /// <summary>Validates a segment header; returns false when magic/version/size disagree.</summary>
        public static bool TryReadSegmentHeader(
            ReadOnlySpan<byte> source,
            out uint segmentId,
            out uint writerPartition,
            out long createdUnixMs)
        {
            segmentId = 0;
            writerPartition = 0;
            createdUnixMs = 0;
            if (source.Length < SegmentHeaderSize)
            {
                return false;
            }

            if (BinaryPrimitives.ReadUInt32LittleEndian(source) != SegmentMagic
                || source[4] != FormatVersion
                || source[5] != SegmentHeaderSize)
            {
                return false;
            }

            segmentId = BinaryPrimitives.ReadUInt32LittleEndian(source[8..]);
            writerPartition = BinaryPrimitives.ReadUInt32LittleEndian(source[12..]);
            createdUnixMs = BinaryPrimitives.ReadInt64LittleEndian(source[16..]);
            return true;
        }

        /// <summary>
        /// Encodes the fixed <c>REC1</c> record header (payload and <c>END1</c> trailer not included).
        /// <paramref name="payloadCrc32"/> must be the IEEE CRC-32 of the stored payload octets.
        /// </summary>
        /// <param name="destination">At least <see cref="RecordHeaderSize"/> octets.</param>
        /// <param name="digest32">32-octet BLAKE3 message-id digest.</param>
        /// <param name="payloadLength">Stuffed payload length in octets.</param>
        /// <param name="payloadCrc32">IEEE CRC-32 of the payload bytes that follow this header.</param>
        /// <exception cref="ArgumentException">Destination too short or digest length wrong.</exception>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="payloadLength"/> is negative.</exception>
        public static void WriteRecordHeader(
            Span<byte> destination,
            ReadOnlySpan<byte> digest32,
            int payloadLength,
            uint payloadCrc32)
        {
            if (destination.Length < RecordHeaderSize)
            {
                throw new ArgumentException("Destination shorter than record header.", nameof(destination));
            }

            if (digest32.Length != HashedMessageId.Length)
            {
                throw new ArgumentException("Digest must be 32 bytes.", nameof(digest32));
            }

            if (payloadLength < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(payloadLength));
            }

            destination.Clear();
            BinaryPrimitives.WriteUInt32LittleEndian(destination, RecordMagic);
            destination[4] = FormatVersion;
            digest32.CopyTo(destination[8..]);
            BinaryPrimitives.WriteUInt32LittleEndian(destination[40..], (uint)payloadLength);
            BinaryPrimitives.WriteUInt32LittleEndian(destination[44..], payloadCrc32);
        }

        /// <summary>Attempts to parse a record header. Does not validate payload CRC.</summary>
        public static bool TryReadRecordHeader(
            ReadOnlySpan<byte> source,
            Span<byte> digest32,
            out int payloadLength,
            out uint payloadCrc32)
        {
            payloadLength = 0;
            payloadCrc32 = 0;
            if (source.Length < RecordHeaderSize || digest32.Length < HashedMessageId.Length)
            {
                return false;
            }

            if (BinaryPrimitives.ReadUInt32LittleEndian(source) != RecordMagic || source[4] != FormatVersion)
            {
                return false;
            }

            source.Slice(8, HashedMessageId.Length).CopyTo(digest32);
            payloadLength = (int)BinaryPrimitives.ReadUInt32LittleEndian(source[40..]);
            payloadCrc32 = BinaryPrimitives.ReadUInt32LittleEndian(source[44..]);
            if (payloadLength < 0)
            {
                return false;
            }

            return true;
        }

        /// <summary>Writes the record trailer magic.</summary>
        public static void WriteTrailer(Span<byte> destination)
        {
            if (destination.Length < RecordTrailerSize)
            {
                throw new ArgumentException("Destination shorter than trailer.", nameof(destination));
            }

            BinaryPrimitives.WriteUInt32LittleEndian(destination, TrailerMagic);
        }

        /// <summary>Returns true when <paramref name="source"/> holds a valid trailer magic.</summary>
        public static bool IsValidTrailer(ReadOnlySpan<byte> source) =>
            source.Length >= RecordTrailerSize
            && BinaryPrimitives.ReadUInt32LittleEndian(source) == TrailerMagic;

        /// <summary>Computes the IEEE CRC-32 of <paramref name="payload"/>.</summary>
        public static uint ComputePayloadCrc(ReadOnlySpan<byte> payload) => IeeeCrc32.HashToUInt32(payload);

        /// <summary>Total on-disk size of a record with the given payload length.</summary>
        public static long RecordSize(int payloadLength) => RecordOverheadBytes + (long)payloadLength;
    }
}
