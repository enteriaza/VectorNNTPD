namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>CRC-32C (Castagnoli) used by numbering RabbitMQ frames and checkpoint records.</summary>
    internal static class Crc32C
    {
        /// <summary>256-entry Castagnoli lookup table using the reflected polynomial <c>0x82F63B78</c>.</summary>
        private static readonly uint[] Table = CreateTable();

        /// <summary>Computes CRC-32C over <paramref name="data"/>.</summary>
        /// <param name="data">Bytes covered by the checksum.</param>
        /// <returns>The finalized CRC-32C value.</returns>
        /// <remarks>
        /// The algorithm starts from <c>0xFFFFFFFF</c>, folds each byte through <see cref="Table"/>,
        /// and finalizes with XOR <c>0xFFFFFFFF</c>. The Castagnoli check value of ASCII
        /// <c>123456789</c> is <c>0xE3069283</c>.
        /// </remarks>
        internal static uint Compute(ReadOnlySpan<byte> data)
        {
            var crc = 0xFFFFFFFFu;
            foreach (var b in data)
            {
                crc = Table[(crc ^ b) & 0xFF] ^ (crc >> 8);
            }

            return crc ^ 0xFFFFFFFFu;
        }

        /// <summary>Builds the reflected Castagnoli table used by <see cref="Compute"/>.</summary>
        /// <returns>A 256-entry table indexed by the low CRC byte.</returns>
        private static uint[] CreateTable()
        {
            var table = new uint[256];
            for (uint i = 0; i < 256; i++)
            {
                var crc = i;
                for (var bit = 0; bit < 8; bit++)
                {
                    crc = (crc & 1) != 0 ? (crc >> 1) ^ 0x82F63B78u : crc >> 1;
                }

                table[i] = crc;
            }

            return table;
        }
    }
}
