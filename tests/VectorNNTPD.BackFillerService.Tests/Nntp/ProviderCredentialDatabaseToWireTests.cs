using System.Text;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.Nntp
{
    /// <summary>
    /// Provider credentials from a database row through to the AUTHINFO bytes on the wire.
    /// </summary>
    /// <remarks>
    /// Each test feeds a row through <see cref="MySqlProviderAccountSource.ReadRowsAsync"/> and <see cref="ProviderAccountMapper.Map"/>,
    /// then authenticates the mapped definition with <see cref="NntpProviderSession"/> against a scripted peer.
    /// The row comes from an in-memory <see cref="System.Data.Common.DbDataReader"/>, not MySQL, so MySqlConnector's
    /// character decoding is not exercised here.
    /// The wire contract is ASCII only: <see cref="NntpProtocolIo.TryEncodeAscii"/> refuses any UTF-16 code unit above 127
    /// before it allocates, and authentication then fails closed without writing AUTHINFO.
    /// Credentials are synthetic and unique per run. Assertions report labels and lengths, never credential text or bytes.
    /// </remarks>
    public sealed class ProviderCredentialDatabaseToWireTests
    {
        /// <summary>Column names in <see cref="MySqlProviderAccountSource.AccountsQuery"/> order.</summary>
        private static readonly string[] Columns =
            ["backbone", "hostname", "keepalive", "maxconnections", "password", "port", "username", "usessl"];

        /// <summary>Which credential cells carry non-ASCII text.</summary>
        public enum NonAsciiCase
        {
            /// <summary>ASCII user; password mixes ASCII, precomposed Latin, a combining sequence, and a supplementary character.</summary>
            MixedPassword,

            /// <summary>ASCII user; password uses precomposed Latin-1 letters only, which ASCII cannot represent either.</summary>
            LatinOnlyPassword,

            /// <summary>Non-ASCII user; ASCII password. Encoding stops at the user, so neither array holds credential bytes.</summary>
            MixedUser,

            /// <summary>Both credentials are non-ASCII.</summary>
            Both,
        }

        /// <summary>
        /// ASCII credentials keep their exact value from row to definition, and AUTHINFO USER and PASS carry exactly
        /// those bytes with CRLF. Both temporary arrays are zeroed afterwards and the definition strings are unchanged.
        /// </summary>
        [Fact]
        public async Task Ascii_database_credentials_reach_the_wire_unchanged_and_arrays_are_zeroed()
        {
            var user = "bf11-user-" + Unique();
            var password = "bf11-pass-" + Unique();
            var provider = await MapSingleProviderAsync(user, password);
            AssertSameText(user, provider.Username, "Username");
            AssertSameText(password, provider.Password, "Password");

            var logger = new CollectingLogger<NntpProviderSession>();
            var factory = new ScriptedNntpTransportFactory();
            var server = new ScriptedNntpServer();
            server.Respond(static command => command.StartsWith("AUTHINFO USER", StringComparison.Ordinal)
                ? "381 password required\r\n"
                : "281 ok\r\n");
            factory.Enqueue(server);
            var session = CreateSession(provider, logger);
            var credentials = CredentialArrayCapture.Install(session);
            try
            {
                Assert.Null(await session.ConnectAsync(factory, CancellationToken.None));

                var lines = server.CommandLineBytes;
                Assert.Equal(3, lines.Count);
                Assert.True("CAPABILITIES\r\n"u8.SequenceEqual(lines[0]), "CAPABILITIES line differs.");
                Assert.True(
                    Line(NntpProtocolIo.AuthInfoUserPrefix, Encoding.ASCII.GetBytes(user)).AsSpan().SequenceEqual(lines[1]),
                    "AUTHINFO USER wire bytes differ from the ASCII user with CRLF.");
                Assert.True(
                    Line(NntpProtocolIo.AuthInfoPassPrefix, Encoding.ASCII.GetBytes(password)).AsSpan().SequenceEqual(lines[2]),
                    "AUTHINFO PASS wire bytes differ from the ASCII password with CRLF.");

                credentials.AssertZeroed(user, password);
                AssertSameText(user, provider.Username, "Username after authentication");
                AssertSameText(password, provider.Password, "Password after authentication");
                AssertPasswordNotLogged(logger, password);
            }
            finally
            {
                await session.DisposeAsync();
            }
        }

        /// <summary>
        /// Non-ASCII credentials keep their exact UTF-16 value from row to definition: no replacement character,
        /// no truncation, no normalization, and the supplementary pair intact. Authentication then fails closed
        /// with the existing non-ASCII result, writes no AUTHINFO line, zeroes whatever was encoded, and leaves
        /// the definition strings unchanged.
        /// </summary>
        /// <param name="nonAsciiCase">Which credential cells carry non-ASCII text.</param>
        [Theory]
        [InlineData(NonAsciiCase.MixedPassword)]
        [InlineData(NonAsciiCase.LatinOnlyPassword)]
        [InlineData(NonAsciiCase.MixedUser)]
        [InlineData(NonAsciiCase.Both)]
        public async Task Non_ascii_database_credentials_are_preserved_then_fail_closed_without_authinfo(NonAsciiCase nonAsciiCase)
        {
            var (user, password) = Credentials(nonAsciiCase);
            var provider = await MapSingleProviderAsync(user, password);
            Assert.True(provider.RequiresAuthentication);
            AssertSameText(user, provider.Username, "Username");
            AssertSameText(password, provider.Password, "Password");

            var logger = new CollectingLogger<NntpProviderSession>();
            var factory = new ScriptedNntpTransportFactory();
            var server = new ScriptedNntpServer();
            server.Respond(static _ => "281 ok\r\n");
            factory.Enqueue(server);
            var session = CreateSession(provider, logger);
            var credentials = CredentialArrayCapture.Install(session);
            try
            {
                var result = await session.ConnectAsync(factory, CancellationToken.None);

                Assert.NotNull(result);
                Assert.Equal(ArticleRetrievalKind.AuthenticationFailure, result.Kind);
                Assert.Null(result.StatusCode);
                Assert.Equal("Provider credentials contain non-ASCII bytes.", result.Reason);
                Assert.False(result.SessionReusable);
                Assert.Equal(NntpSessionState.Retiring, session.State);
                Assert.False(
                    server.CommandLineBytes.Any(static line => line.AsSpan().StartsWith("AUTHINFO"u8)),
                    "An AUTHINFO line reached the server for a credential ASCII cannot represent.");
                Assert.True(
                    server.CommandLineBytes.All(static line => line.AsSpan().IndexOfAnyInRange((byte)0x80, (byte)0xFF) < 0),
                    "A non-ASCII byte reached the server.");

                var userIsAscii = IsAscii(user);
                credentials.AssertZeroed(userIsAscii ? user.Length : 0, 0);
                AssertSameText(user, provider.Username, "Username after authentication");
                AssertSameText(password, provider.Password, "Password after authentication");
                AssertPasswordNotLogged(logger, password);
            }
            finally
            {
                await session.DisposeAsync();
            }
        }

        /// <summary>Builds the user and password for <paramref name="nonAsciiCase"/>, each unique to this run.</summary>
        /// <param name="nonAsciiCase">Which cells are non-ASCII.</param>
        /// <returns>The credential pair.</returns>
        private static (string User, string Password) Credentials(NonAsciiCase nonAsciiCase)
        {
            var asciiUser = "bf11-user-" + Unique();
            var asciiPassword = "bf11-pass-" + Unique();

            // é and ü precomposed; ñ; U+10348 GOTHIC LETTER HWAIR as a surrogate pair; e + U+0301 decomposed.
            var mixedPassword = "bf11-" + Unique() + "-\u00E9\u00FC\u00F1-\U00010348-e\u0301";
            var latinPassword = "bf11-" + Unique() + "-\u00E9\u00FC\u00F1";
            var mixedUser = "bf11-\u00FC-" + Unique() + "-\U00010348";
            return nonAsciiCase switch
            {
                NonAsciiCase.MixedPassword => (asciiUser, mixedPassword),
                NonAsciiCase.LatinOnlyPassword => (asciiUser, latinPassword),
                NonAsciiCase.MixedUser => (mixedUser, asciiPassword),
                NonAsciiCase.Both => (mixedUser, mixedPassword),
                _ => throw new ArgumentOutOfRangeException(nameof(nonAsciiCase)),
            };
        }

        /// <summary>Reads one row through the production reader and mapper and returns the single published definition.</summary>
        /// <param name="user">Username cell.</param>
        /// <param name="password">Password cell.</param>
        /// <returns>The mapped definition.</returns>
        private static async Task<BackFillerProviderDefinition> MapSingleProviderAsync(string user, string password)
        {
            await using var reader = new SequenceDbDataReader(
                Columns,
                ["Giganews", "news.example.test", (byte)0, 1, password, 119, user, "n"]);
            var rows = await MySqlProviderAccountSource.ReadRowsAsync(reader, CancellationToken.None);
            var row = Assert.Single(rows);
            AssertSameText(user, row.Username, "Row username");
            AssertSameText(password, row.Password, "Row password");

            var mapped = ProviderAccountMapper.Map(rows);
            Assert.Empty(mapped.Rejected);
            return Assert.Single(mapped.Providers);
        }

        /// <summary>
        /// Asserts ordinal equality without printing either value, and that no U+FFFD replacement character appeared.
        /// When <paramref name="expected"/> is not NFC, equality also proves no normalization was applied.
        /// </summary>
        /// <param name="expected">Original synthetic credential.</param>
        /// <param name="actual">Value observed at a later layer.</param>
        /// <param name="label">Non-secret label used in the failure message.</param>
        private static void AssertSameText(string expected, string? actual, string label)
        {
            Assert.NotNull(actual);
            Assert.True(actual.Length == expected.Length, label + " length changed.");
            Assert.True(actual.IndexOf('\uFFFD', StringComparison.Ordinal) < 0, label + " contains U+FFFD.");
            Assert.True(string.Equals(expected, actual, StringComparison.Ordinal), label + " is not ordinal-equal to the original.");
            if (expected.Contains('\u0301', StringComparison.Ordinal))
            {
                Assert.False(actual.IsNormalized(NormalizationForm.FormC), label + " was normalized to NFC.");
            }

            if (expected.Contains("\U00010348", StringComparison.Ordinal))
            {
                Assert.True(actual.Contains("\U00010348", StringComparison.Ordinal), label + " lost its supplementary character.");
            }
        }

        /// <summary>Asserts no captured log message contains the password, without printing it.</summary>
        /// <param name="logger">Logger passed to the session.</param>
        /// <param name="password">Synthetic password.</param>
        /// <remarks>The user name is part of the session's wire-log identity by design and is not checked here.</remarks>
        private static void AssertPasswordNotLogged(CollectingLogger<NntpProviderSession> logger, string password) =>
            Assert.False(
                logger.Messages.Any(message => message.Contains(password, StringComparison.Ordinal)),
                "A log message contains the password.");

        /// <summary>Concatenates a command prefix, an argument, and CRLF.</summary>
        /// <param name="prefix">Command prefix with its trailing space.</param>
        /// <param name="argument">ASCII argument bytes.</param>
        /// <returns>The expected wire line.</returns>
        private static byte[] Line(ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> argument) =>
            [.. prefix, .. argument, .. "\r\n"u8];

        /// <summary>Returns whether every UTF-16 code unit is 127 or below, matching <see cref="NntpProtocolIo.TryEncodeAscii"/>.</summary>
        /// <param name="value">Credential text.</param>
        /// <returns><see langword="true"/> for ASCII text.</returns>
        private static bool IsAscii(string value) => value.All(static ch => ch <= 127);

        /// <summary>Returns eight hex characters unique to this call.</summary>
        /// <returns>A sentinel fragment.</returns>
        private static string Unique() => Guid.NewGuid().ToString("N")[..8];

        /// <summary>Creates a plain-TCP session for <paramref name="provider"/> with short command timeouts.</summary>
        /// <param name="provider">Mapped definition under test.</param>
        /// <param name="logger">Logger whose messages are checked for the password.</param>
        /// <returns>The session; the caller disposes it.</returns>
        private static NntpProviderSession CreateSession(
            BackFillerProviderDefinition provider,
            CollectingLogger<NntpProviderSession> logger) =>
            new(
                provider,
                NntpSessionOptions.Default with
                {
                    CommandTimeout = TimeSpan.FromSeconds(2),
                    ReceiveTimeout = TimeSpan.FromSeconds(2),
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                },
                logger);
    }
}
