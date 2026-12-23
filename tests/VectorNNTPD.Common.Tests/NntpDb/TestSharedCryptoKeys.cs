namespace VectorNNTPD.Common.Tests.NntpDb
{
    /// <summary>
    /// Explicit deterministic keys that tests store in fake <c>nntpsharedconfig</c> rows.
    /// These values are not production secrets and are not application defaults.
    /// </summary>
    internal static class TestSharedCryptoKeys
    {
        /// <summary>Explicit test <c>nntpsharedconfig.xtracekey</c>.</summary>
        internal const string XTraceKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        /// <summary>Explicit test <c>nntpsharedconfig.accountcacheencryptionkey</c>.</summary>
        internal const string AccountCacheEncryptionKey = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
    }
}
