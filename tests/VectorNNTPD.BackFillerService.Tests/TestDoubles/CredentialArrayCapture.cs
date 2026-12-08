using VectorNNTPD.BackFillerService.Nntp;

namespace VectorNNTPD.BackFillerService.Tests.TestDoubles
{
    /// <summary>
    /// Holds the session-owned credential arrays handed to <see cref="NntpProviderSession.AfterCredentialsEncoded"/>.
    /// </summary>
    /// <remarks>
    /// The references are the session's own arrays, not copies, so a later zero check observes the session's cleanup.
    /// Failure messages report lengths and "not zeroed" only, never byte values, so a failing test cannot print a credential.
    /// </remarks>
    internal sealed class CredentialArrayCapture
    {
        /// <summary>Gets the user array, or null when authentication never reached encoding.</summary>
        internal byte[]? User { get; private set; }

        /// <summary>Gets the password array, or null when authentication never reached encoding.</summary>
        internal byte[]? Password { get; private set; }

        /// <summary>Gets how many times the hook ran. One per authentication attempt.</summary>
        internal int Invocations { get; private set; }

        /// <summary>Installs the hook on <paramref name="session"/> and returns the holder it fills.</summary>
        /// <param name="session">Session under test, before connect.</param>
        /// <returns>The holder that receives the session's arrays.</returns>
        internal static CredentialArrayCapture Install(NntpProviderSession session)
        {
            var captured = new CredentialArrayCapture();
            session.AfterCredentialsEncoded = (user, password) =>
            {
                captured.Invocations++;
                captured.User = user;
                captured.Password = password;
            };
            return captured;
        }

        /// <summary>Asserts one capture whose arrays have the credential lengths and are entirely zero.</summary>
        /// <param name="user">Configured ASCII user, used only for its length.</param>
        /// <param name="password">Configured ASCII password, used only for its length.</param>
        internal void AssertZeroed(string user, string password) => AssertZeroed(user.Length, password.Length);

        /// <summary>Asserts one capture whose arrays have the given lengths and are entirely zero.</summary>
        /// <param name="userLength">Expected user array length. Zero when the user was not ASCII.</param>
        /// <param name="passwordLength">Expected password array length. Zero when either credential was not ASCII.</param>
        internal void AssertZeroed(int userLength, int passwordLength)
        {
            Assert.Equal(1, Invocations);
            Assert.NotNull(User);
            Assert.NotNull(Password);
            Assert.Equal(userLength, User.Length);
            Assert.Equal(passwordLength, Password.Length);
            Assert.True(User.AsSpan().IndexOfAnyExcept((byte)0) < 0, "The encoded user array was not zeroed.");
            Assert.True(Password.AsSpan().IndexOfAnyExcept((byte)0) < 0, "The encoded password array was not zeroed.");
        }
    }
}
