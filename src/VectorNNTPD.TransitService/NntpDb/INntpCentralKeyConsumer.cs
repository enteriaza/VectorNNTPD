namespace VectorNNTPD.TransitService.NntpDb
{
    /// <summary>
    /// Receives the centrally stored cryptographic keys from each published <c>nntpsharedconfig</c> snapshot.
    /// </summary>
    internal interface INntpCentralKeyConsumer
    {
        /// <summary>Applies the validated central keys from one published snapshot.</summary>
        /// <param name="xtraceKey">Validated <c>nntpsharedconfig.xtracekey</c>.</param>
        /// <param name="accountCacheEncryptionKey">Validated <c>nntpsharedconfig.accountcacheencryptionkey</c>.</param>
        void ApplyCentralKeys(string xtraceKey, string accountCacheEncryptionKey);
    }
}
