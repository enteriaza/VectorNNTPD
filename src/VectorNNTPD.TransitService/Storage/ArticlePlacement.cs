using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Validation;

namespace VectorNNTPD.TransitService.Storage
{
    /// <summary>Observable result of one single-copy placement attempt.</summary>
    public enum ArticlePlacementKind : byte
    {
        /// <summary>Storage accepted the article (<c>239</c>), or a local path recorded accept.</summary>
        Accepted = 1,

        /// <summary>Identical article already represented. Wire <c>239</c> cannot distinguish this; used by local recording.</summary>
        Duplicate = 2,

        /// <summary>Conflicting ArtHash or ArtSize. Not produced by Storage NNTP; used by local recording.</summary>
        Conflict = 3,

        /// <summary>Journal pressure rejection. Not produced by Storage NNTP; used by local recording and retry.</summary>
        RejectedPressure = 4,

        /// <summary>Canonical, integrity, or Storage <c>439</c> rejection.</summary>
        RejectedInvalid = 5,

        /// <summary>Capacity rejection. Not produced by Storage NNTP; used by local recording.</summary>
        RejectedCapacity = 6,

        /// <summary>No eligible registry entry. No dial.</summary>
        NoActiveServer = 7,

        /// <summary>Connect, TLS, greeting, I/O, or unexpected status before the article was fully written.</summary>
        TransportFailure = 8,

        /// <summary>Caller cancelled before the server could accept.</summary>
        Cancelled = 9,

        /// <summary>
        /// The stuffed article and terminator were written and no <c>239</c>/<c>439</c> was observed.
        /// Storage may already hold the article.
        /// </summary>
        AcknowledgementNotObserved = 10,
    }

    /// <summary>One finished placement attempt.</summary>
    /// <param name="Kind">Classification.</param>
    /// <param name="Failure">Transport or protocol failure name. Never article bytes.</param>
    public readonly record struct ArticlePlacementResult(ArticlePlacementKind Kind, string? Failure = null)
    {
        /// <summary>Gets whether the StorageServer accepted responsibility or already held the same article.</summary>
        public bool Succeeded => Kind is ArticlePlacementKind.Accepted or ArticlePlacementKind.Duplicate;

        /// <summary>
        /// Maps a Storage TAKETHIS status code.
        /// <c>239</c> is <see cref="ArticlePlacementKind.Accepted"/> (Storage also returns <c>239</c> for
        /// already-present articles; the wire cannot separate Duplicate).
        /// <c>439</c> is <see cref="ArticlePlacementKind.RejectedInvalid"/>.
        /// </summary>
        public static ArticlePlacementResult FromTakeThisStatus(int code) => code switch
        {
            239 => new(ArticlePlacementKind.Accepted),
            439 => new(ArticlePlacementKind.RejectedInvalid),
            _ => new(ArticlePlacementKind.TransportFailure, "status"),
        };
    }

    /// <summary>Selects one placement target from an already-active registry snapshot.</summary>
    public static class StorageServerPlacementSelector
    {
        /// <summary>
        /// Selects the eligible entry with the greatest <see cref="StorageServerFleetEntry.AvailableBytes"/>,
        /// then the lowest <see cref="StorageServerFleetEntry.ServerId"/>, then ordinal FQDN.
        /// </summary>
        public static bool TrySelect(IReadOnlyList<StorageServerFleetEntry> active, out StorageServerFleetEntry selected)
        {
            ArgumentNullException.ThrowIfNull(active);
            selected = default;
            var found = false;
            foreach (var entry in active)
            {
                if (entry.ListenerPort is not (>= 1 and <= 65535))
                {
                    continue;
                }

                if (!found || Prefer(entry, selected))
                {
                    selected = entry;
                    found = true;
                }
            }

            return found;
        }

        private static bool Prefer(in StorageServerFleetEntry candidate, in StorageServerFleetEntry current)
        {
            if (candidate.AvailableBytes != current.AvailableBytes)
            {
                return candidate.AvailableBytes > current.AvailableBytes;
            }

            if (candidate.ServerId != current.ServerId)
            {
                return candidate.ServerId < current.ServerId;
            }

            return string.CompareOrdinal(candidate.Fqdn, current.Fqdn) < 0;
        }
    }

    /// <summary>Validates a CanonicalV1 record for NNTP TAKETHIS placement.</summary>
    public static class ArticlePlacementWire
    {
        /// <summary>
        /// Requires CanonicalV1, a valid Message-ID header, positive size, and frameable ArtData
        /// (CRLF lines, no NUL, header stuffing rules from <see cref="CanonicalArticleDeliveryFraming"/>).
        /// </summary>
        public static bool TryValidate(in ArticleRecord record)
        {
            if (record.ParseStatus != ArticleParseStatus.CanonicalV1 || record.ArtSize <= 0)
            {
                return false;
            }

            var messageId = record.MessageId;
            if (messageId.IsEmpty || !NntpMessageIdValidation.IsValidMessageId(messageId))
            {
                return false;
            }

            return record.Framing.IsFrameable;
        }
    }
}
