namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Permanent OverviewDB metadata rejection. Retrying the same article cannot succeed.
    /// </summary>
    internal sealed class OverviewCanonicalisationException : InvalidOperationException
    {
        /// <summary>Creates a permanent canonicalisation failure.</summary>
        /// <param name="message">Operator-facing reason. Must not contain article payloads.</param>
        public OverviewCanonicalisationException(string message)
            : base(message)
        {
        }
    }
}
