namespace VectorNNTPD.BackFillerService.Nntp
{
    /// <summary>
    /// Raised when an ARTICLE multiline response uses a malformed terminator or other framing that
    /// desynchronises the NNTP stream (for example a bare-LF <c>.\n</c> terminator).
    /// </summary>
    /// <remarks>
    /// Callers must retire the session. A successful destuffed payload is never returned for this failure.
    /// </remarks>
    internal sealed class NntpMultilineFramingException : Exception
    {
        /// <summary>Creates a framing failure with a non-secret diagnostic message.</summary>
        /// <param name="message">Operator-facing reason (no article body).</param>
        public NntpMultilineFramingException(string message)
            : base(message)
        {
        }
    }
}
