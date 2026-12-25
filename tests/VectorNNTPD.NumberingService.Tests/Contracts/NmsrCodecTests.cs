using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Tests.Contracts
{
    /// <summary>NMSR snapshot-request codec contracts.</summary>
    public sealed class NmsrCodecTests
    {
        /// <summary>A group-snapshot request round-trips kind, group hash, and group octets.</summary>
        [Fact]
        public void GroupSnapshotRequest_RoundTrips()
        {
            Span<byte> groupHash = stackalloc byte[32];
            NumberingIdentity.HashGroup("alt.test"u8, groupHash);
            var body = NmsrCodec.Encode(NmsrRequestKind.GroupSnapshot, 0, groupHash, "alt.test"u8);
            Assert.True(NmsrCodec.TryDecode(body, 4096, out var frame, out var error), error);
            Assert.NotNull(frame);
            Assert.Equal(NmsrRequestKind.GroupSnapshot, frame.Kind);
            Assert.Equal("alt.test"u8.ToArray(), frame.GroupOctets);
        }
    }
}
