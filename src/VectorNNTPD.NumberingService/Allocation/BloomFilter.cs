using System.Buffers.Binary;
using Blake3;

namespace VectorNNTPD.NumberingService.Allocation
{
    /// <summary>
    /// Fixed-size Bloom filter used only as a membership-index accelerator.
    /// </summary>
    /// <remarks>
    /// Bits are set with interlocked OR and never cleared individually. A negative result is definite
    /// only when every relevant committed identity has been added. A positive result is never authoritative.
    /// Memory is the configured bit-array size and does not grow with identity count.
    /// Bit indices are 64-bit so a 512 MiB budget (2^32 bits) does not overflow.
    /// </remarks>
    internal sealed class BloomFilter
    {
        /// <summary>Bit storage. Each element holds 64 bits.</summary>
        private readonly long[] _words;

        /// <summary>Number of bits in the filter.</summary>
        private readonly long _bitCount;

        /// <summary>Number of hash probes per identity.</summary>
        private readonly int _hashCount;

        /// <summary>Creates a filter whose bit array occupies <paramref name="memoryBytes"/>, rounded down to 64-bit words.</summary>
        /// <param name="memoryBytes">Configured memory budget in bytes. Must be at least 8.</param>
        /// <param name="falsePositiveRate">Target false-positive probability used to choose the hash count.</param>
        /// <exception cref="ArgumentOutOfRangeException">The memory budget or false-positive rate is outside the supported range.</exception>
        internal BloomFilter(long memoryBytes, double falsePositiveRate)
        {
            if (memoryBytes < 8)
            {
                throw new ArgumentOutOfRangeException(nameof(memoryBytes), "Bloom filter memory must be at least 8 bytes.");
            }

            if (falsePositiveRate is <= 0 or >= 1)
            {
                throw new ArgumentOutOfRangeException(nameof(falsePositiveRate), "Bloom filter false-positive rate must be between 0 and 1.");
            }

            var wordCount = memoryBytes / sizeof(long);
            if (wordCount > Array.MaxLength)
            {
                throw new ArgumentOutOfRangeException(nameof(memoryBytes), "Bloom filter memory exceeds the maximum bit-array length.");
            }

            _words = new long[(int)wordCount];
            _bitCount = wordCount * 64;
            var bitsPerKey = -Math.Log(falsePositiveRate) / (Math.Log(2) * Math.Log(2));
            _hashCount = Math.Max(1, (int)Math.Round(bitsPerKey * Math.Log(2)));
            MemoryBytes = wordCount * sizeof(long);
            HashCount = _hashCount;
            BitCount = _bitCount;
        }

        /// <summary>Gets the allocated bit-array size in bytes.</summary>
        internal long MemoryBytes { get; }

        /// <summary>Gets the number of bits in the filter.</summary>
        internal long BitCount { get; }

        /// <summary>Gets the number of hash probes per identity.</summary>
        internal int HashCount { get; }

        /// <summary>Adds an identity. Concurrent adds and lookups are safe. Bits are never cleared.</summary>
        /// <param name="identity">Bloom key. Typically the 64-byte numbering identity hash.</param>
        internal void Add(ReadOnlySpan<byte> identity)
        {
            Hash(identity, out var h1, out var h2);
            for (var i = 0; i < _hashCount; i++)
            {
                SetBit(BitIndex(h1, h2, i));
            }
        }

        /// <summary>Returns whether every probed bit is set.</summary>
        /// <param name="identity">Bloom key.</param>
        /// <returns>
        /// <see langword="false"/> when the identity is definitely absent from this filter;
        /// <see langword="true"/> when the identity may be present.
        /// </returns>
        internal bool MayContain(ReadOnlySpan<byte> identity)
        {
            Hash(identity, out var h1, out var h2);
            for (var i = 0; i < _hashCount; i++)
            {
                if (!GetBit(BitIndex(h1, h2, i)))
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>Computes two independent 64-bit hashes from a BLAKE3 digest of <paramref name="identity"/>.</summary>
        /// <param name="identity">Bloom key.</param>
        /// <param name="h1">First hash.</param>
        /// <param name="h2">Second hash, forced odd so the probe sequence covers the bit space.</param>
        private static void Hash(ReadOnlySpan<byte> identity, out ulong h1, out ulong h2)
        {
            Span<byte> digest = stackalloc byte[32];
            var hasher = Hasher.New();
            hasher.Update(identity);
            hasher.Finalize(digest);
            h1 = BinaryPrimitives.ReadUInt64LittleEndian(digest);
            h2 = BinaryPrimitives.ReadUInt64LittleEndian(digest[8..]) | 1UL;
        }

        /// <summary>Maps a probe index onto the bit array.</summary>
        /// <param name="h1">First hash.</param>
        /// <param name="h2">Second hash.</param>
        /// <param name="probe">Zero-based probe number.</param>
        /// <returns>A bit index in <c>0 .. BitCount-1</c>.</returns>
        private long BitIndex(ulong h1, ulong h2, int probe)
        {
            var combined = h1 + ((ulong)probe * h2);
            return (long)(combined % (ulong)_bitCount);
        }

        /// <summary>Sets one bit with an interlocked OR. Concurrent setters are safe.</summary>
        /// <param name="bitIndex">Bit to set.</param>
        private void SetBit(long bitIndex)
        {
            var word = (int)(bitIndex >> 6);
            var mask = 1L << (int)(bitIndex & 63);
            var current = Volatile.Read(ref _words[word]);
            while ((current & mask) == 0)
            {
                var updated = Interlocked.CompareExchange(ref _words[word], current | mask, current);
                if (updated == current)
                {
                    return;
                }

                current = updated;
            }
        }

        /// <summary>Reads one bit. A concurrent setter may race; bits only transition from 0 to 1.</summary>
        /// <param name="bitIndex">Bit to read.</param>
        /// <returns><see langword="true"/> when the bit is set.</returns>
        private bool GetBit(long bitIndex)
        {
            var word = Volatile.Read(ref _words[(int)(bitIndex >> 6)]);
            return (word & (1L << (int)(bitIndex & 63))) != 0;
        }
    }
}
