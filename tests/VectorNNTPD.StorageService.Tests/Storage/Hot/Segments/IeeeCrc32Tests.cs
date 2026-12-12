using System.IO.Hashing;
using System.Text;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// IEEE CRC-32 compatibility: <see cref="IeeeCrc32"/> must match <see cref="Crc32"/> exactly.
    /// </summary>
    public sealed class IeeeCrc32Tests
    {
        /// <summary>
        /// Verifies known vector 123456789 matches iso3309.
        /// </summary>
        [Fact]
        public void KnownVector_123456789_MatchesIso3309()
        {
            // Classic IEEE CRC-32 check value.
            var input = Encoding.ASCII.GetBytes("123456789");
            Assert.Equal(0xCBF43926u, IeeeCrc32.HashToUInt32(input));
            Assert.Equal(Crc32.HashToUInt32(input), IeeeCrc32.HashToUInt32(input));
        }

        /// <summary>
        /// Verifies <see cref="IeeeCrc32.HashToUInt32(ReadOnlySpan{byte})"/> matches
        /// <see cref="Crc32.HashToUInt32(ReadOnlySpan{byte})"/> across representative payload lengths.
        /// </summary>
        /// <param name="length">Payload length in bytes.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        [InlineData(7)]
        [InlineData(8)]
        [InlineData(15)]
        [InlineData(16)]
        [InlineData(17)]
        [InlineData(31)]
        [InlineData(32)]
        [InlineData(33)]
        [InlineData(63)]
        [InlineData(64)]
        [InlineData(65)]
        [InlineData(127)]
        [InlineData(128)]
        [InlineData(129)]
        [InlineData(255)]
        [InlineData(256)]
        [InlineData(257)]
        [InlineData(750 * 1024)]
        public void MatchesSystemIoHashing_ForLength(int length)
        {
            var data = new byte[length];
            if (length > 0)
            {
                Random.Shared.NextBytes(data);
            }

            Assert.Equal(Crc32.HashToUInt32(data), IeeeCrc32.HashToUInt32(data));
        }

        /// <summary>
        /// Verifies empty all zero all ff match system io hashing.
        /// </summary>
        [Fact]
        public void Empty_AllZero_AllFf_MatchSystemIoHashing()
        {
            Assert.Equal(Crc32.HashToUInt32(ReadOnlySpan<byte>.Empty), IeeeCrc32.HashToUInt32(ReadOnlySpan<byte>.Empty));

            var zeros = new byte[4096];
            Assert.Equal(Crc32.HashToUInt32(zeros), IeeeCrc32.HashToUInt32(zeros));

            var ones = new byte[4096];
            ones.AsSpan().Fill(0xFF);
            Assert.Equal(Crc32.HashToUInt32(ones), IeeeCrc32.HashToUInt32(ones));
        }

        /// <summary>
        /// Verifies unaligned slices match system io hashing.
        /// </summary>
        [Fact]
        public void UnalignedSlices_MatchSystemIoHashing()
        {
            var buf = new byte[750 * 1024 + 64];
            Random.Shared.NextBytes(buf);
            for (var align = 0; align < 17; align++)
            {
                var slice = buf.AsSpan(align, 750 * 1024);
                Assert.Equal(Crc32.HashToUInt32(slice), IeeeCrc32.HashToUInt32(slice));
            }
        }

        /// <summary>
        /// Verifies copy then hash matches hash of destination.
        /// </summary>
        [Fact]
        public void CopyThenHash_MatchesHashOfDestination()
        {
            var src = new byte[750 * 1024];
            Random.Shared.NextBytes(src);
            var dest = new byte[src.Length];
            var crc = IeeeCrc32.CopyThenHash(src, dest);
            Assert.Equal(src, dest);
            Assert.Equal(Crc32.HashToUInt32(dest), crc);
            Assert.Equal(IeeeCrc32.HashToUInt32(src), crc);
        }

        /// <summary>
        /// Verifies hash then copy matches stored bytes and crc.
        /// </summary>
        [Fact]
        public void HashThenCopy_MatchesStoredBytesAndCrc()
        {
            var src = new byte[750 * 1024];
            Random.Shared.NextBytes(src);
            var dest = new byte[src.Length];
            var crc = IeeeCrc32.HashThenCopy(src, dest);
            Assert.Equal(src, dest);
            Assert.Equal(Crc32.HashToUInt32(dest), crc);
            Assert.Equal(IeeeCrc32.CopyThenHash(src, new byte[src.Length]), crc);
        }

        /// <summary>
        /// Verifies randomized lengths around vector boundaries match.
        /// </summary>
        [Fact]
        public void RandomizedLengths_AroundVectorBoundaries_Match()
        {
            foreach (var length in new[] { 60, 61, 62, 63, 64, 65, 66, 127, 128, 129, 191, 192, 193, 255, 256, 257 })
            {
                for (var trial = 0; trial < 8; trial++)
                {
                    var data = new byte[length];
                    Random.Shared.NextBytes(data);
                    Assert.Equal(Crc32.HashToUInt32(data), IeeeCrc32.HashToUInt32(data));
                }
            }
        }

        /// <summary>
        /// Verifies describe acceleration is non empty and reports pclmul when present.
        /// </summary>
        [Fact]
        public void DescribeAcceleration_IsNonEmpty_AndReportsPclmulWhenPresent()
        {
            var text = IeeeCrc32.DescribeAcceleration();
            Assert.False(string.IsNullOrWhiteSpace(text));
            Assert.Contains("IEEE", text, StringComparison.Ordinal);
            if (IeeeCrc32.IsPclmulqdqSupported)
            {
                Assert.Contains("PCLMULQDQ=supported", text, StringComparison.Ordinal);
            }
        }

        /// <summary>
        /// Verifies does not claim crc32 c.
        /// </summary>
        [Fact]
        public void DoesNotClaimCrc32C()
        {
            // Sanity: Castagnoli check value for "123456789" is 0xE3069283 — we must not produce that.
            var input = Encoding.ASCII.GetBytes("123456789");
            Assert.NotEqual(0xE3069283u, IeeeCrc32.HashToUInt32(input));
            Assert.Equal(0xCBF43926u, IeeeCrc32.HashToUInt32(input));
        }
    }
}