using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorMoveVerifierTests
    {
        [Fact]
        public void ExactIdentityAndAssignment_Match()
        {
            var source = new[]
            {
                Ref("<one@example.com>", "alt.test", 3, 10),
                Ref("<two@example.com>", "alt.binary", 4, ulong.MaxValue),
            };
            var destination = new[]
            {
                Ref("<two@example.com>", "alt.binary", 4, ulong.MaxValue),
                Ref("<one@example.com>", "alt.test", 3, 10),
            };
            Assert.Equal(2, LocatorMoveVerifier.VerifyExact(source, destination));
            Assert.True(LocatorMoveVerifier.Fingerprint(source).AsSpan().SequenceEqual(LocatorMoveVerifier.Fingerprint(destination)));
        }

        [Fact]
        public void ConflictingAssignment_IsRejected()
        {
            var source = new[] { Ref("<one@example.com>", "alt.test", 3, 10) };
            var destination = new[] { Ref("<one@example.com>", "alt.test", 3, 11) };
            var error = Assert.Throws<OverviewDbPlacementException>(() => LocatorMoveVerifier.VerifyExact(source, destination));
            Assert.Contains("conflict", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void DestinationOnlyMembership_IsRejected()
        {
            var source = new[] { Ref("<one@example.com>", "alt.test", 3, 10) };
            var destination = new[]
            {
                Ref("<one@example.com>", "alt.test", 3, 10),
                Ref("<extra@example.com>", "alt.test", 3, 12),
            };
            var error = Assert.Throws<OverviewDbPlacementException>(() => LocatorMoveVerifier.VerifyExact(source, destination));
            Assert.Contains("count", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void ExactMessageIdOctets_AreIdentity()
        {
            var source = new[] { Ref("<Case@example.com>", "alt.test", 3, 10) };
            var destination = new[] { Ref("<case@example.com>", "alt.test", 3, 10) };
            Assert.Throws<OverviewDbPlacementException>(() => LocatorMoveVerifier.VerifyExact(source, destination));
        }

        [Fact]
        public void IdenticalDuplicateRecords_AreAccepted()
        {
            var source = new[]
            {
                Ref("<one@example.com>", "alt.test", 3, 10),
                Ref("<one@example.com>", "alt.test", 3, 10),
            };
            var destination = new[] { Ref("<one@example.com>", "alt.test", 3, 10) };
            Assert.Equal(1, LocatorMoveVerifier.VerifyExact(source, destination));
        }

        [Fact]
        public void MissingSourceMembership_IsRejected()
        {
            var source = new[]
            {
                Ref("<one@example.com>", "alt.test", 3, 10),
                Ref("<two@example.com>", "alt.binary", 4, ulong.MaxValue),
            };
            var destination = new[] { Ref("<one@example.com>", "alt.test", 3, 10) };
            var error = Assert.Throws<OverviewDbPlacementException>(() => LocatorMoveVerifier.VerifyExact(source, destination));
            Assert.Contains("count", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        private static LocatorMembershipReference Ref(string messageId, string group, ulong partitionId, ulong articleNumber) =>
            new(System.Text.Encoding.ASCII.GetBytes(messageId), System.Text.Encoding.ASCII.GetBytes(group), partitionId, articleNumber);
    }
}
