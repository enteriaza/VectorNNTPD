namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>
    /// CRC-32C (Castagnoli) used by every OverviewDB checksum field.
    /// </summary>
    public static class Crc32C
    {
        private static readonly uint[] Table = CreateTable();

        /// <summary>
        /// Computes CRC-32C over <paramref name="data"/>.
        /// </summary>
        /// <param name="data">Bytes covered by the checksum.</param>
        /// <returns>The finalized CRC-32C value.</returns>
        public static uint Compute(ReadOnlySpan<byte> data)
        {
            var crc = 0xFFFFFFFFu;
            foreach (var b in data)
            {
                crc = Table[(crc ^ b) & 0xFF] ^ (crc >> 8);
            }

            return crc ^ 0xFFFFFFFFu;
        }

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
