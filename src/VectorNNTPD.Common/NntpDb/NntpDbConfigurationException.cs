using System.Text;

namespace VectorNNTPD.Common.NntpDb
{
    /// <summary>
    /// Invalid NntpDB configuration that must fail startup immediately.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The message is always fixed text. MySqlConnector parser messages echo supplied connection-string
    /// content (for example <c>Option 'cd' not supported.</c> for <c>Password=ab;cd=ef</c>, or
    /// <c>Invalid value '…' for 'Port'</c>), and so do their own inner <see cref="FormatException"/> messages.
    /// </para>
    /// <para>
    /// The parser exception is kept as <see cref="Exception.InnerException"/> so callers can inspect its type.
    /// <see cref="ToString"/> renders inner exception types and stack traces but withholds their messages, so log
    /// formatters and host crash output never render parser text, including when this exception is itself wrapped.
    /// <see cref="GetBaseException"/> returns this instance, and <see cref="AggregateException.GetBaseException"/> stops here.
    /// </para>
    /// <para>
    /// <see cref="Exception.GetBaseException"/> on an ordinary wrapper walks <see cref="Exception.InnerException"/>
    /// itself and reaches the parser exception. Do not render the message of that result, or of
    /// <see cref="Exception.InnerException"/>; log <see cref="ParserExceptionType"/> instead.
    /// </para>
    /// </remarks>
    internal sealed class NntpDbConfigurationException : Exception
    {
        /// <summary>Fixed diagnostic for a connection string that MySqlConnector rejects.</summary>
        internal const string MalformedMessage = "NntpDB connection string is malformed.";

        /// <summary>Upper bound on inner exceptions named by <see cref="ToString"/>.</summary>
        private const int MaximumRenderedInnerDepth = 8;

        /// <summary>Initializes a new instance with fixed, non-sensitive configuration text.</summary>
        /// <param name="message">Fixed text that never contains connection-string content or parser output.</param>
        internal NntpDbConfigurationException(string message)
            : base(message)
        {
        }

        /// <summary>Initializes a new instance carrying the parser exception without exposing its message.</summary>
        /// <param name="parserException">Exception thrown while MySqlConnector parsed the connection string.</param>
        private NntpDbConfigurationException(Exception parserException)
            : base(MalformedMessage, parserException)
        {
        }

        /// <summary>
        /// Gets the full type name of the parser exception, or <see langword="null"/> when there is none.
        /// Safe to log.
        /// </summary>
        internal string? ParserExceptionType => InnerException?.GetType().FullName;

        /// <summary>Creates the fixed <see cref="MalformedMessage"/> failure for a rejected connection string.</summary>
        /// <param name="parserException">Exception from MySqlConnector. Kept as the inner exception; its message is never rendered.</param>
        /// <returns>The configuration exception to throw.</returns>
        /// <exception cref="ArgumentNullException"><paramref name="parserException"/> is null.</exception>
        internal static NntpDbConfigurationException Malformed(Exception parserException)
        {
            ArgumentNullException.ThrowIfNull(parserException);
            return new NntpDbConfigurationException(parserException);
        }

        /// <summary>Returns this instance so unwrapping stops at the sanitized boundary.</summary>
        /// <returns>This exception.</returns>
        public override Exception GetBaseException() => this;

        /// <summary>
        /// Renders the type, fixed message, inner exception types, and stack traces. Inner exception messages are withheld.
        /// </summary>
        /// <returns>Diagnostic text that contains no connection-string content.</returns>
        public override string ToString()
        {
            var builder = new StringBuilder();
            builder.Append(GetType().FullName).Append(": ").Append(Message);
            var depth = 0;
            for (var inner = InnerException; inner is not null && depth < MaximumRenderedInnerDepth; inner = inner.InnerException)
            {
                builder.Append(" ---> ").Append(inner.GetType().FullName).Append(" (message withheld)");
                depth++;
            }

            if (InnerException?.StackTrace is { } innerStack)
            {
                builder.AppendLine().Append(innerStack).AppendLine().Append("   --- End of inner exception stack trace ---");
            }

            if (StackTrace is { } stack)
            {
                builder.AppendLine().Append(stack);
            }

            return builder.ToString();
        }
    }
}
