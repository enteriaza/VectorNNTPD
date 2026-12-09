using MySqlConnector;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.Common.NntpDb
{
    /// <summary>
    /// Validates <c>ConnectionStrings:NntpDB</c> with MySqlConnector's parser.
    /// </summary>
    /// <remarks>
    /// Does not implement connection-string parsing rules and never logs the string.
    /// Parser failures become <see cref="NntpDbConfigurationException.Malformed"/>, because parser messages echo
    /// supplied content, including password fragments.
    /// </remarks>
    internal static class NntpDbConnectionString
    {
        /// <summary>
        /// Verifies that <paramref name="connectionString"/> is accepted by
        /// <see cref="MySqlConnectionStringBuilder"/>.
        /// </summary>
        /// <param name="connectionString">Configured <c>ConnectionStrings:NntpDB</c> value.</param>
        /// <exception cref="NntpDbConfigurationException">
        /// The value is missing or rejected by MySqlConnector. The message is fixed text.
        /// </exception>
        internal static void Validate(string connectionString) => _ = Parse(connectionString);

        /// <summary>
        /// Parses <paramref name="connectionString"/> with <see cref="MySqlConnectionStringBuilder"/>.
        /// </summary>
        /// <param name="connectionString">Configured <c>ConnectionStrings:NntpDB</c> value.</param>
        /// <returns>The parsed builder. Its contents are secret.</returns>
        /// <exception cref="NntpDbConfigurationException">
        /// The value is missing or rejected by MySqlConnector. The message is fixed text and the parser
        /// exception is kept only as the inner exception.
        /// </exception>
        internal static MySqlConnectionStringBuilder Parse(string connectionString)
        {
            if (string.IsNullOrWhiteSpace(connectionString))
            {
                throw new NntpDbConfigurationException(
                    $"ConnectionStrings:{NntpDbOptions.ConnectionStringName} must be configured.");
            }

            try
            {
                return new MySqlConnectionStringBuilder(connectionString);
            }
            catch (Exception ex) when (IsParserFailure(ex))
            {
                throw NntpDbConfigurationException.Malformed(ex);
            }
        }

        /// <summary>Reports whether <paramref name="exception"/> is a MySqlConnector connection-string parse or conversion failure.</summary>
        /// <param name="exception">Exception thrown while parsing.</param>
        /// <returns>
        /// <see langword="true"/> for <see cref="ArgumentException"/> (MySqlConnector's parse failure, which wraps value conversion
        /// errors) and for the conversion exceptions it could surface directly.
        /// </returns>
        internal static bool IsParserFailure(Exception exception) =>
            exception is ArgumentException or FormatException or OverflowException or InvalidCastException;
    }
}
