using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Tests.Placement
{
    public sealed class OverviewDbUnsigned64Tests
    {
        [Fact]
        public void ProviderUlong_RoundTripsFullRange()
        {
            Assert.Equal(1UL, OverviewDbUnsigned64.FromProviderValue(1UL, "v"));
            Assert.Equal((ulong)long.MaxValue, OverviewDbUnsigned64.FromProviderValue((ulong)long.MaxValue, "v"));
            Assert.Equal((ulong)long.MaxValue + 1UL, OverviewDbUnsigned64.FromProviderValue((ulong)long.MaxValue + 1UL, "v"));
            Assert.Equal(ulong.MaxValue, OverviewDbUnsigned64.FromProviderValue(ulong.MaxValue, "v"));
        }

        [Fact]
        public void SignedLongAboveMax_IsRejected()
        {
            Assert.Throws<OverviewDbPlacementException>(() => OverviewDbUnsigned64.FromProviderValue(-1L, "v"));
        }

        [Fact]
        public void GrantRange_NearMaxValue_ExhaustsWithoutOverflow()
        {
            OverviewDbUnsigned64.ComputeGrantRange(
                ulong.MaxValue - 2UL,
                10,
                allocationExhausted: false,
                out var low,
                out var high,
                out var next,
                out var exhausted);
            Assert.Equal(ulong.MaxValue - 2UL, low);
            Assert.Equal(ulong.MaxValue, high);
            Assert.Equal(0UL, next);
            Assert.True(exhausted);
        }

        [Fact]
        public void GrantRange_Exhausted_FailsClosed()
        {
            Assert.Throws<OverviewDbPlacementException>(
                () => OverviewDbUnsigned64.ComputeGrantRange(0, 10, true, out _, out _, out _, out _));
        }
    }
}
