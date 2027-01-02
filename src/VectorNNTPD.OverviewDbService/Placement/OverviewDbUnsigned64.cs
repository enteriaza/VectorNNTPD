using System.Globalization;
using MySqlConnector;

namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>
    /// Maps MySQL <c>BIGINT UNSIGNED</c> values to <see cref="ulong"/> without a signed narrowing conversion.
    /// </summary>
    /// <remarks>
    /// MySqlConnector returns <c>BIGINT UNSIGNED</c> as CLR <see cref="ulong"/>. A signed <see cref="long"/>
    /// mapping cannot represent values above <see cref="long.MaxValue"/>. This helper rejects any other type.
    /// </remarks>
    public static class OverviewDbUnsigned64
    {
        /// <summary>
        /// Converts a provider value to <see cref="ulong"/>.
        /// </summary>
        /// <param name="value">Value returned by MySqlConnector.</param>
        /// <param name="column">Column name used in the failure message.</param>
        /// <returns>The unsigned 64-bit value.</returns>
        /// <exception cref="OverviewDbPlacementException">The provider type cannot carry the full unsigned range.</exception>
        public static ulong FromProviderValue(object? value, string column)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(column);
            return value switch
            {
                ulong unsigned64 => unsigned64,
                uint unsigned32 => unsigned32,
                ushort unsigned16 => unsigned16,
                byte unsigned8 => unsigned8,
                long signed64 when signed64 >= 0 => (ulong)signed64,
                int signed32 when signed32 >= 0 => (ulong)signed32,
                short signed16 when signed16 >= 0 => (ulong)signed16,
                sbyte signed8 when signed8 >= 0 => (ulong)signed8,
                _ => throw new OverviewDbPlacementException(
                    "MySQL column " + column + " is not an unsigned 64-bit integer. Type="
                    + (value?.GetType().FullName ?? "null") + "."),
            };
        }

        /// <summary>Reads a non-null unsigned 64-bit column.</summary>
        /// <param name="reader">Open reader.</param>
        /// <param name="ordinal">Column ordinal.</param>
        /// <param name="column">Column name used in the failure message.</param>
        /// <returns>The unsigned 64-bit value.</returns>
        public static ulong ReadRequired(MySqlDataReader reader, int ordinal, string column)
        {
            ArgumentNullException.ThrowIfNull(reader);
            if (reader.IsDBNull(ordinal))
            {
                throw new OverviewDbPlacementException("MySQL column " + column + " is NULL.");
            }

            return FromProviderValue(reader.GetValue(ordinal), column);
        }

        /// <summary>Reads a nullable unsigned 64-bit column.</summary>
        /// <param name="reader">Open reader.</param>
        /// <param name="ordinal">Column ordinal.</param>
        /// <param name="column">Column name used in the failure message.</param>
        /// <returns>The value, or <see langword="null"/> when the column is NULL.</returns>
        public static ulong? ReadOptional(MySqlDataReader reader, int ordinal, string column)
        {
            ArgumentNullException.ThrowIfNull(reader);
            return reader.IsDBNull(ordinal) ? null : FromProviderValue(reader.GetValue(ordinal), column);
        }

        /// <summary>Adds a <c>BIGINT UNSIGNED</c> parameter.</summary>
        /// <param name="command">Command receiving the parameter.</param>
        /// <param name="name">Parameter name.</param>
        /// <param name="value">Unsigned 64-bit value.</param>
        public static void Add(MySqlCommand command, string name, ulong value)
        {
            ArgumentNullException.ThrowIfNull(command);
            command.Parameters.Add(new MySqlParameter(name, MySqlDbType.UInt64) { Value = value });
        }

        /// <summary>Adds a nullable <c>BIGINT UNSIGNED</c> parameter.</summary>
        /// <param name="command">Command receiving the parameter.</param>
        /// <param name="name">Parameter name.</param>
        /// <param name="value">Unsigned 64-bit value, or <see langword="null"/> for SQL NULL.</param>
        public static void AddOptional(MySqlCommand command, string name, ulong? value)
        {
            ArgumentNullException.ThrowIfNull(command);
            command.Parameters.Add(new MySqlParameter(name, MySqlDbType.UInt64)
            {
                Value = value.HasValue ? value.Value : DBNull.Value,
            });
        }

        /// <summary>
        /// Computes the next grant range from the newsgroup watermark.
        /// </summary>
        /// <param name="nextUnallocated">First number not yet granted. Zero means exhausted.</param>
        /// <param name="grantSize">Requested contiguous block size.</param>
        /// <param name="allocationExhausted">Whether the newsgroup is already exhausted.</param>
        /// <param name="grantLow">Inclusive grant start.</param>
        /// <param name="grantHigh">Inclusive grant end.</param>
        /// <param name="nextAfter">Watermark after the grant. Zero when the grant consumed <see cref="ulong.MaxValue"/>.</param>
        /// <param name="exhaustedAfter">Whether allocation is exhausted after the grant.</param>
        /// <exception cref="OverviewDbPlacementException">Allocation is exhausted or the range is ambiguous.</exception>
        public static void ComputeGrantRange(
            ulong nextUnallocated,
            ulong grantSize,
            bool allocationExhausted,
            out ulong grantLow,
            out ulong grantHigh,
            out ulong nextAfter,
            out bool exhaustedAfter)
        {
            if (allocationExhausted || nextUnallocated == 0)
            {
                throw new OverviewDbPlacementException("Article-number allocation is exhausted.");
            }

            if (grantSize == 0)
            {
                throw new OverviewDbPlacementException("Grant size must be at least 1.");
            }

            grantLow = nextUnallocated;
            if (grantLow > ulong.MaxValue - (grantSize - 1UL))
            {
                grantHigh = ulong.MaxValue;
                nextAfter = 0;
                exhaustedAfter = true;
                return;
            }

            grantHigh = grantLow + grantSize - 1UL;
            if (grantHigh == ulong.MaxValue)
            {
                nextAfter = 0;
                exhaustedAfter = true;
                return;
            }

            nextAfter = grantHigh + 1UL;
            exhaustedAfter = false;
        }

        /// <summary>Formats an unsigned value with invariant culture.</summary>
        /// <param name="value">Value to format.</param>
        /// <returns>Decimal text.</returns>
        public static string Format(ulong value) => value.ToString(CultureInfo.InvariantCulture);
    }
}
