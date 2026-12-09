using System.Text;

namespace VectorNNTPD.BackFillerService.ArticleWork
{
    /// <summary>
    /// Validated v1 Article Work application payload.
    /// </summary>
    /// <remarks>
    /// <see cref="MessageIdOctets"/> is the owned source of truth for the NNTP ARTICLE argument.
    /// <see cref="MessageId"/> is derived for consumers that require a string (retention keys, logging, reply JSON).
    /// </remarks>
    internal sealed class ArticleWorkRequest
    {
        /// <summary>Cached ASCII decode of <see cref="MessageIdOctets"/>. Null until first <see cref="MessageId"/> access when not supplied at construction.</summary>
        private string? _messageId;

        /// <summary>
        /// Creates a request that owns <paramref name="messageIdOctets"/> and optionally a precomputed string form.
        /// </summary>
        /// <param name="version">Application protocol version. Always <c>1</c> for accepted work.</param>
        /// <param name="requestId">Logical lookup identity. Distinct from AMQP <c>CorrelationId</c> and delivery tag.</param>
        /// <param name="messageIdOctets">
        /// Owned validated Message-ID octets, including angle brackets. The request retains this array for its lifetime.
        /// </param>
        /// <param name="backbone">JSON backbone value as supplied (not case-folded).</param>
        /// <param name="messageId">
        /// Optional ASCII string already decoded from <paramref name="messageIdOctets"/>.
        /// When null, <see cref="MessageId"/> decodes on first access.
        /// </param>
        /// <exception cref="ArgumentNullException"><paramref name="messageIdOctets"/> is null.</exception>
        /// <exception cref="ArgumentException"><paramref name="messageIdOctets"/> is empty or <paramref name="backbone"/> is null or whitespace.</exception>
        internal ArticleWorkRequest(
            int version,
            Guid requestId,
            byte[] messageIdOctets,
            string backbone,
            string? messageId = null)
        {
            ArgumentNullException.ThrowIfNull(messageIdOctets);
            ArgumentException.ThrowIfNullOrWhiteSpace(backbone);
            if (messageIdOctets.Length == 0)
            {
                throw new ArgumentException("Message-ID octets must not be empty.", nameof(messageIdOctets));
            }

            Version = version;
            RequestId = requestId;
            MessageIdOctets = messageIdOctets;
            Backbone = backbone;
            _messageId = messageId;
        }

        /// <summary>
        /// Creates a request from a string Message-ID. Encodes and owns the ASCII octets once.
        /// </summary>
        /// <param name="version">Application protocol version.</param>
        /// <param name="requestId">Logical lookup identity.</param>
        /// <param name="messageId">
        /// Exact Message-ID, including angle brackets. Empty or whitespace is retained for diagnostic helpers;
        /// the Article Work parser never constructs a valid request that way.
        /// </param>
        /// <param name="backbone">
        /// JSON backbone value as supplied (not case-folded). Empty values are allowed only for diagnostic helpers;
        /// the parser never accepts a blank backbone on a valid request.
        /// </param>
        /// <remarks>
        /// Used by tests and helpers that already hold a string. The Article Work parser constructs via the octet overload so it does not encode then decode.
        /// </remarks>
        internal ArticleWorkRequest(
            int version,
            Guid requestId,
            string messageId,
            string backbone)
        {
            Version = version;
            RequestId = requestId;
            Backbone = backbone ?? string.Empty;
            if (string.IsNullOrWhiteSpace(messageId))
            {
                MessageIdOctets = [];
                _messageId = messageId ?? string.Empty;
                return;
            }

            MessageIdOctets = Encoding.ASCII.GetBytes(messageId);
            _messageId = messageId;
        }

        /// <summary>Application protocol version. Always <c>1</c> for accepted work.</summary>
        internal int Version { get; }

        /// <summary>Logical lookup identity. Distinct from AMQP <c>CorrelationId</c> and delivery tag.</summary>
        internal Guid RequestId { get; }

        /// <summary>
        /// Owned validated Message-ID octets, including angle brackets.
        /// Byte-identical to the ARTICLE argument the current path would have re-encoded from <see cref="MessageId"/>.
        /// </summary>
        internal byte[] MessageIdOctets { get; }

        /// <summary>Exact accepted Message-ID, including angle brackets. Decoded from <see cref="MessageIdOctets"/> at most once.</summary>
        internal string MessageId => _messageId ??= Encoding.ASCII.GetString(MessageIdOctets);

        /// <summary>JSON backbone value as supplied (not case-folded).</summary>
        internal string Backbone { get; }

    }
}
