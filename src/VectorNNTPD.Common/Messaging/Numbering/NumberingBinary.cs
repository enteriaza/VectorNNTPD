using System.Buffers.Binary;

namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>Little-endian numbering wire and BLOB helpers.</summary>
    internal static class NumberingBinary
    {
        /// <summary>Writes an unsigned 16-bit little-endian value.</summary>
        /// <param name="destination">Buffer whose first two bytes receive <paramref name="value"/>.</param>
        /// <param name="value">Unsigned 16-bit value to write.</param>
        internal static void WriteUInt16(Span<byte> destination, ushort value) =>
            BinaryPrimitives.WriteUInt16LittleEndian(destination, value);

        /// <summary>Writes an unsigned 32-bit little-endian value.</summary>
        /// <param name="destination">Buffer whose first four bytes receive <paramref name="value"/>.</param>
        /// <param name="value">Unsigned 32-bit value to write.</param>
        internal static void WriteUInt32(Span<byte> destination, uint value) =>
            BinaryPrimitives.WriteUInt32LittleEndian(destination, value);

        /// <summary>Writes an unsigned 64-bit little-endian value.</summary>
        /// <param name="destination">Buffer whose first eight bytes receive <paramref name="value"/>.</param>
        /// <param name="value">Unsigned 64-bit value to write.</param>
        internal static void WriteUInt64(Span<byte> destination, ulong value) =>
            BinaryPrimitives.WriteUInt64LittleEndian(destination, value);

        /// <summary>Reads an unsigned 16-bit little-endian value.</summary>
        /// <param name="source">Buffer whose first two bytes are the encoded value.</param>
        /// <returns>The decoded unsigned 16-bit value.</returns>
        internal static ushort ReadUInt16(ReadOnlySpan<byte> source) =>
            BinaryPrimitives.ReadUInt16LittleEndian(source);

        /// <summary>Reads an unsigned 32-bit little-endian value.</summary>
        /// <param name="source">Buffer whose first four bytes are the encoded value.</param>
        /// <returns>The decoded unsigned 32-bit value.</returns>
        internal static uint ReadUInt32(ReadOnlySpan<byte> source) =>
            BinaryPrimitives.ReadUInt32LittleEndian(source);

        /// <summary>Reads an unsigned 64-bit little-endian value.</summary>
        /// <param name="source">Buffer whose first eight bytes are the encoded value.</param>
        /// <returns>The decoded unsigned 64-bit value.</returns>
        internal static ulong ReadUInt64(ReadOnlySpan<byte> source) =>
            BinaryPrimitives.ReadUInt64LittleEndian(source);

        /// <summary>Encodes <paramref name="value"/> as an 8-byte little-endian BLOB.</summary>
        /// <param name="value">Unsigned 64-bit value to encode.</param>
        /// <returns>A new <see cref="NumberingLimits.UInt64BlobLength"/>-byte array.</returns>
        internal static byte[] ToBlob(ulong value)
        {
            var blob = new byte[NumberingLimits.UInt64BlobLength];
            WriteUInt64(blob, value);
            return blob;
        }

        /// <summary>Decodes an 8-byte little-endian BLOB.</summary>
        /// <param name="blob">Exactly <see cref="NumberingLimits.UInt64BlobLength"/> bytes.</param>
        /// <returns>The decoded unsigned 64-bit value.</returns>
        /// <exception cref="InvalidOperationException">Thrown when <paramref name="blob"/> is not 8 bytes.</exception>
        internal static ulong FromBlob(ReadOnlySpan<byte> blob)
        {
            if (blob.Length != NumberingLimits.UInt64BlobLength)
            {
                throw new InvalidOperationException("Unsigned 64-bit BLOB must be 8 bytes.");
            }

            return ReadUInt64(blob);
        }
    }
}
