using System.Security.Cryptography;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>Exact membership identity and assignment comparison for locator-shard movement.</summary>
    internal static class LocatorMoveVerifier
    {
        /// <summary>
        /// Verifies that <paramref name="destination"/> contains exactly the same identities and assignments as
        /// <paramref name="source"/>. Destination-only or conflicting references fail closed.
        /// </summary>
        /// <param name="source">Quiesced source membership references.</param>
        /// <param name="destination">Destination staging membership references.</param>
        /// <returns>The verified membership count.</returns>
        public static int VerifyExact(LocatorMembershipReference[] source, LocatorMembershipReference[] destination)
        {
            ArgumentNullException.ThrowIfNull(source);
            ArgumentNullException.ThrowIfNull(destination);
            var expected = Index(source);
            var actual = Index(destination);
            if (expected.Count != actual.Count)
            {
                throw new OverviewDbPlacementException("Destination staging membership count does not match the source. Movement fails closed.");
            }

            foreach (var pair in expected)
            {
                if (!actual.TryGetValue(pair.Key, out var found))
                {
                    throw new OverviewDbPlacementException("Destination staging is missing a committed source membership. Movement fails closed.");
                }

                if (found.PartitionId != pair.Value.PartitionId || found.ArticleNumber != pair.Value.ArticleNumber)
                {
                    throw new OverviewDbPlacementException("Destination staging has a conflicting membership assignment. Movement fails closed.");
                }
            }

            foreach (var pair in actual)
            {
                if (!expected.ContainsKey(pair.Key))
                {
                    throw new OverviewDbPlacementException("Destination staging contains a destination-only membership. Movement fails closed.");
                }
            }

            return expected.Count;
        }

        /// <summary>Computes a SHA-256 fingerprint of sorted identity and assignment octets.</summary>
        /// <param name="memberships">Membership references to fingerprint.</param>
        /// <returns>The 32-byte fingerprint.</returns>
        public static byte[] Fingerprint(LocatorMembershipReference[] memberships)
        {
            ArgumentNullException.ThrowIfNull(memberships);
            var ordered = memberships
                .Select(static membership => membership.Clone())
                .OrderBy(static membership => Convert.ToHexString(membership.NewsgroupBytes), StringComparer.Ordinal)
                .ThenBy(static membership => Convert.ToHexString(membership.MessageIdBytes), StringComparer.Ordinal)
                .ToArray();
            using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            var numbers = new byte[16];
            foreach (var membership in ordered)
            {
                hash.AppendData(membership.NewsgroupSpan);
                hash.AppendData([0]);
                hash.AppendData(membership.MessageIdSpan);
                hash.AppendData([0]);
                BitConverter.TryWriteBytes(numbers.AsSpan(0, 8), membership.PartitionId);
                BitConverter.TryWriteBytes(numbers.AsSpan(8, 8), membership.ArticleNumber);
                hash.AppendData(numbers);
            }

            return hash.GetHashAndReset();
        }

        private static Dictionary<string, LocatorMembershipReference> Index(LocatorMembershipReference[] memberships)
        {
            var map = new Dictionary<string, LocatorMembershipReference>(StringComparer.Ordinal);
            foreach (var membership in memberships)
            {
                var key = Convert.ToHexString(membership.NewsgroupBytes) + ":" + Convert.ToHexString(membership.MessageIdBytes);
                if (!map.TryAdd(key, membership))
                {
                    var existing = map[key];
                    if (existing.PartitionId != membership.PartitionId || existing.ArticleNumber != membership.ArticleNumber)
                    {
                        throw new OverviewDbPlacementException("Locator shard contains a conflicting membership assignment. Movement fails closed.");
                    }
                }
            }

            return map;
        }
    }
}
