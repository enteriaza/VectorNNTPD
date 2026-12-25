using System.Globalization;
using System.Text;
using RabbitMQ.Client;

namespace VectorNNTPD.NumberingService.Publication
{
    /// <summary>
    /// Recovers the Common publish-sequence header from Basic.Return properties.
    /// </summary>
    /// <remarks>
    /// Matches RabbitMQ.Client 7.3.1 representations: <c>long</c>, decimal <c>string</c>, and longstr <c>byte[]</c>.
    /// Arrival order is never used. Mandatory returns that cannot be correlated retire the publisher-channel generation.
    /// </remarks>
    internal static class PublishSequenceHeader
    {
        /// <summary>Reads the publish sequence from returned AMQP properties.</summary>
        /// <param name="properties">Basic.Return properties, which may be <see langword="null"/>.</param>
        /// <param name="sequence">Parsed channel-local publish sequence, or 0 when parsing fails.</param>
        /// <returns>
        /// <see langword="true"/> when the Common publish-sequence header is present and parses as an unsigned sequence.
        /// </returns>
        internal static bool TryRead(IReadOnlyBasicProperties? properties, out ulong sequence)
        {
            sequence = 0;
            if (properties?.Headers is null
                || !properties.Headers.TryGetValue(Constants.PublishSequenceNumberHeader, out var raw)
                || raw is null)
            {
                return false;
            }

            return TryParse(raw, out sequence);
        }

        /// <summary>Parses an AMQP table value written for the publish-sequence header.</summary>
        /// <param name="raw">Header value as delivered by RabbitMQ.Client. Negative integers are rejected.</param>
        /// <param name="sequence">Parsed sequence, or 0 when parsing fails.</param>
        /// <returns>
        /// <see langword="true"/> for a non-negative <see cref="long"/> or <see cref="int"/>, an invariant decimal
        /// <see cref="string"/>, or ASCII longstr bytes that parse as <see cref="ulong"/>.
        /// </returns>
        internal static bool TryParse(object raw, out ulong sequence)
        {
            switch (raw)
            {
                case long l when l >= 0:
                    sequence = (ulong)l;
                    return true;
                case int i when i >= 0:
                    sequence = (ulong)i;
                    return true;
                case string s:
                    return ulong.TryParse(s, NumberStyles.None, CultureInfo.InvariantCulture, out sequence);
                case byte[] bytes:
                    return ulong.TryParse(
                        Encoding.ASCII.GetString(bytes),
                        NumberStyles.None,
                        CultureInfo.InvariantCulture,
                        out sequence);
                default:
                    sequence = 0;
                    return false;
            }
        }
    }
}
