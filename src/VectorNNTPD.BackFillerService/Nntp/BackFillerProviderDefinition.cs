using System.Text;
using VectorNNTPD.Common.Core;

namespace VectorNNTPD.BackFillerService.Nntp
{
    /// <summary>
    /// Explicit provider identity and session-capacity for one backbone.
    /// Phase 8 publishes these from MySQL <c>nntpbackfilleraccounts</c>. Tests may construct them directly.
    /// </summary>
    /// <param name="Backbone">Provider backbone label (queue context).</param>
    /// <param name="Host">Upstream NNTP hostname or address.</param>
    /// <param name="Port">Upstream NNTP port.</param>
    /// <param name="UseTls">Whether the session uses implicit TLS from connect (old <c>usessl</c>).</param>
    /// <param name="Username">AUTHINFO USER value, or null when authentication is not configured.</param>
    /// <param name="Password">AUTHINFO PASS value, or null when authentication is not configured.</param>
    /// <param name="MinSessions">
    /// Unused leftover. Not used to decide how many sessions to spawn; <see cref="MaxSessions"/> is the eager desired count.
    /// The session pool rejects values outside <c>0</c> through <see cref="MaxSessions"/>.
    /// </param>
    /// <param name="MaxSessions">Desired eager NNTP session count and hard concurrent bound (MySQL maxconnections).</param>
    /// <param name="KeepAliveSeconds">
    /// Per-account idle interval from MySQL <c>nntpbackfilleraccounts.keepalive</c>.
    /// When greater than zero, an idle pooled session issues RFC 3977 DATE on that cadence.
    /// Zero disables DATE keepalive.
    /// </param>
    internal sealed record BackFillerProviderDefinition(
        string Backbone,
        string Host,
        int Port,
        bool UseTls,
        string? Username,
        string? Password,
        int MinSessions,
        int MaxSessions,
        byte KeepAliveSeconds = 0)
    {
        /// <summary>Returns whether AUTHINFO should be attempted.</summary>
        internal bool RequiresAuthentication =>
            !string.IsNullOrWhiteSpace(Username) || !string.IsNullOrWhiteSpace(Password);

        /// <summary>Returns whether idle DATE keepalive is enabled for this provider.</summary>
        internal bool DateKeepAliveEnabled => KeepAliveSeconds > 0;

        /// <summary>
        /// Writes the generated record members with <see cref="Password"/> replaced by <see cref="SecretRedaction.Marker"/>.
        /// </summary>
        /// <param name="builder">Builder used by the generated <c>ToString</c>.</param>
        /// <returns><see langword="true"/>; members were written.</returns>
        private bool PrintMembers(StringBuilder builder)
        {
            builder.Append("Backbone = ").Append(Backbone)
                .Append(", Host = ").Append(Host)
                .Append(", Port = ").Append(Port)
                .Append(", UseTls = ").Append(UseTls)
                .Append(", Username = ").Append(Username)
                .Append(", Password = ").AppendSecret(Password)
                .Append(", MinSessions = ").Append(MinSessions)
                .Append(", MaxSessions = ").Append(MaxSessions)
                .Append(", KeepAliveSeconds = ").Append(KeepAliveSeconds);
            return true;
        }

        /// <summary>
        /// Returns whether <paramref name="previous"/> differs only by a lower <see cref="MaxSessions"/>.
        /// Host, port, TLS, credentials, and keepalive still require pool replacement.
        /// </summary>
        /// <param name="previous">Earlier definition to compare.</param>
        /// <returns>
        /// <see langword="true"/> when this <see cref="MaxSessions"/> is positive, strictly less than
        /// <paramref name="previous"/>'s <see cref="MaxSessions"/>, and <see cref="HasSameConnectionIdentity"/> is true.
        /// </returns>
        /// <exception cref="ArgumentNullException"><paramref name="previous"/> is null.</exception>
        internal bool IsMaxSessionsShrinkOf(BackFillerProviderDefinition previous)
        {
            ArgumentNullException.ThrowIfNull(previous);
            return MaxSessions > 0
                && MaxSessions < previous.MaxSessions
                && HasSameConnectionIdentity(previous);
        }

        /// <summary>
        /// Returns whether <paramref name="previous"/> differs only by a higher <see cref="MaxSessions"/>.
        /// A different <see cref="MinSessions"/> still replaces the pool.
        /// </summary>
        /// <param name="previous">Earlier definition to compare.</param>
        /// <returns>
        /// <see langword="true"/> when this <see cref="MaxSessions"/> is greater than <paramref name="previous"/>'s,
        /// <see cref="MinSessions"/> is unchanged, and <see cref="HasSameConnectionIdentity"/> is true.
        /// </returns>
        /// <exception cref="ArgumentNullException"><paramref name="previous"/> is null.</exception>
        internal bool IsMaxSessionsGrowthOf(BackFillerProviderDefinition previous)
        {
            ArgumentNullException.ThrowIfNull(previous);
            return MaxSessions > previous.MaxSessions
                && MinSessions == previous.MinSessions
                && HasSameConnectionIdentity(previous);
        }

        /// <summary>
        /// Returns whether upstream connection identity matches <paramref name="other"/>.
        /// <see cref="MinSessions"/> and <see cref="MaxSessions"/> are ignored.
        /// </summary>
        /// <param name="other">Definition to compare.</param>
        /// <returns>
        /// <see langword="true"/> when backbone, host, port, TLS, username, password, and keepalive match.
        /// </returns>
        /// <exception cref="ArgumentNullException"><paramref name="other"/> is null.</exception>
        /// <remarks>
        /// Backbone comparison is <see cref="StringComparison.OrdinalIgnoreCase"/>.
        /// Host, username, and password use <see cref="StringComparison.Ordinal"/>.
        /// </remarks>
        internal bool HasSameConnectionIdentity(BackFillerProviderDefinition other)
        {
            ArgumentNullException.ThrowIfNull(other);
            return string.Equals(Backbone, other.Backbone, StringComparison.OrdinalIgnoreCase)
                && string.Equals(Host, other.Host, StringComparison.Ordinal)
                && Port == other.Port
                && UseTls == other.UseTls
                && string.Equals(Username, other.Username, StringComparison.Ordinal)
                && string.Equals(Password, other.Password, StringComparison.Ordinal)
                && KeepAliveSeconds == other.KeepAliveSeconds;
        }
    }
}
