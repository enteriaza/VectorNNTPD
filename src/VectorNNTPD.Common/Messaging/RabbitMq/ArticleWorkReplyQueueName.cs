using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.Common.Messaging.RabbitMq
{
    /// <summary>
    /// Article Work RPC reply queue name contract shared by the Reader/Transit publishers and the BackFiller consumer.
    /// </summary>
    /// <remarks>
    /// Reader and Transit declare one non-durable, exclusive, auto-delete reply queue per RPC session named
    /// <c>nntpd.{ServerId:00}.{instance:N}.rpc</c> and send that name as AMQP <c>ReplyTo</c>. BackFiller
    /// publishes the response to that name on the default exchange. <see cref="IsValid"/> accepts exactly the
    /// names <see cref="Create"/> can produce, so BackFiller never publishes an Article Work response into any
    /// other queue in the shared vhost, including the Reader/Transit <c>.cache.lookup</c> reply queues and the
    /// <c>backfiller.*</c> work queues. Matching is ordinal and case-sensitive because RabbitMQ queue names are;
    /// a value is never trimmed or rewritten.
    /// </remarks>
    internal static class ArticleWorkReplyQueueName
    {
        private const string Prefix = "nntpd.";
        private const string Suffix = ".rpc";
        private const int InstanceIdLength = 32;
        private const int MinimumLength = 6 + 2 + 1 + InstanceIdLength + 4;
        private const int MaximumLength = MinimumLength + 1;

        /// <summary>Builds the reply queue name for one RPC publisher instance.</summary>
        /// <param name="serverId">Configured NNTPD <c>ServerId</c>, 1–255.</param>
        /// <param name="instanceId">Per-process publisher instance id.</param>
        /// <returns>The reply queue name; always accepted by <see cref="IsValid"/>.</returns>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="serverId"/> is outside 1–255.</exception>
        internal static string Create(int serverId, Guid instanceId)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(serverId, ServerIdRules.MinimumInclusive);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(serverId, ServerIdRules.MaximumInclusive);
            return string.Create(CultureInfo.InvariantCulture, $"{Prefix}{serverId:00}.{instanceId:N}{Suffix}");
        }

        /// <summary>Returns whether <paramref name="replyTo"/> is a name <see cref="Create"/> can produce.</summary>
        /// <param name="replyTo">AMQP <c>ReplyTo</c> value as received.</param>
        /// <returns><see langword="true"/> only for an exact Article Work reply queue name.</returns>
        internal static bool IsValid([NotNullWhen(true)] string? replyTo)
        {
            if (replyTo is null
                || replyTo.Length is < MinimumLength or > MaximumLength
                || !replyTo.StartsWith(Prefix, StringComparison.Ordinal)
                || !replyTo.EndsWith(Suffix, StringComparison.Ordinal))
            {
                return false;
            }

            var body = replyTo.AsSpan(Prefix.Length, replyTo.Length - Prefix.Length - Suffix.Length);
            var serverIdLength = body.Length - 1 - InstanceIdLength;
            if (body[serverIdLength] != '.')
            {
                return false;
            }

            var serverIdText = body[..serverIdLength];
            foreach (var c in serverIdText)
            {
                if (!char.IsAsciiDigit(c))
                {
                    return false;
                }
            }

            var serverId = int.Parse(serverIdText, NumberStyles.None, CultureInfo.InvariantCulture);
            if (!ServerIdRules.IsInRange(serverId) || serverIdLength != (serverId < 100 ? 2 : 3))
            {
                return false;
            }

            foreach (var c in body[(serverIdLength + 1)..])
            {
                if (!char.IsAsciiHexDigitLower(c))
                {
                    return false;
                }
            }

            return true;
        }
    }
}
