using System.Buffers.Binary;

namespace VectorNNTPD.NumberingService.Catalogue
{
    /// <summary>Big-endian 8-byte encoding for unsigned 64-bit SQLite values.</summary>
    /// <remarks>
    /// SQLite INTEGER is signed 64-bit. Article numbers and owner generations use the full unsigned
    /// 64-bit range, so they are stored as 8-byte BLOBs rather than INTEGER.
    /// </remarks>
    internal static class NumberingSqliteBinary
    {
        /// <summary>Encodes <paramref name="value"/> as 8 big-endian bytes.</summary>
        /// <param name="value">Unsigned value to store.</param>
        /// <returns>An 8-byte array owned by the caller.</returns>
        internal static byte[] EncodeUInt64(ulong value)
        {
            var bytes = new byte[8];
            BinaryPrimitives.WriteUInt64BigEndian(bytes, value);
            return bytes;
        }

        /// <summary>Decodes an 8-byte big-endian unsigned value.</summary>
        /// <param name="bytes">Stored blob. Must be exactly 8 bytes.</param>
        /// <returns>The decoded unsigned value.</returns>
        /// <exception cref="InvalidOperationException">Thrown when <paramref name="bytes"/> is not 8 bytes.</exception>
        internal static ulong DecodeUInt64(byte[] bytes)
        {
            if (bytes.Length != 8)
            {
                throw new InvalidOperationException("SQLite unsigned 64-bit blob must be 8 bytes.");
            }

            return BinaryPrimitives.ReadUInt64BigEndian(bytes);
        }
    }
}
