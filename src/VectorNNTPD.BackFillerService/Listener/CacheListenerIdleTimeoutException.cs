namespace VectorNNTPD.BackFillerService.Listener
{
    /// <summary>
    /// Thrown by <see cref="NntpCacheListenerSession.RunAsync"/> when no client activity arrived within the idle deadline.
    /// </summary>
    /// <remarks>
    /// Derives from <see cref="TimeoutException"/> so the listener's timeout path closes the connection and releases
    /// its admission slot. The listener reports it with stage <c>idle</c>, distinct from the transport's
    /// <c>io-progress</c> deadline and the <c>tls-handshake</c> budget.
    /// </remarks>
    internal sealed class CacheListenerIdleTimeoutException : TimeoutException
    {
        /// <summary>Initializes the exception for one expired session.</summary>
        /// <param name="idleTimeout">Configured idle deadline, included in the message.</param>
        internal CacheListenerIdleTimeoutException(TimeSpan idleTimeout)
            : base($"Cache listener session idle for {idleTimeout}.")
        {
        }
    }
}
