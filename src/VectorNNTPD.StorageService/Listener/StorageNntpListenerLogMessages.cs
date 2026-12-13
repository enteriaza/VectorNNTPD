namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>Source-generated StorageServer NNTP listener logs.</summary>
    internal static partial class StorageNntpListenerLogMessages
    {
        /// <summary>Information: listener start is binding the configured TLS port.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="BindPortTls">Configured TLS listen port.</param>
        /// <param name="EndpointCount">Number of planned bind endpoints.</param>
        [LoggerMessage(
            EventId = 5400,
            Level = LogLevel.Information,
            Message = "Storage NNTP Listener starting bindPortTls={BindPortTls} endpoints={EndpointCount}")]
        public static partial void Starting(ILogger logger, int BindPortTls, int EndpointCount);

        /// <summary>Information: one listen endpoint bound successfully.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Endpoint">Bound endpoint string.</param>
        /// <param name="AddressFamily">Address family name.</param>
        [LoggerMessage(
            EventId = 5401,
            Level = LogLevel.Information,
            Message = "Storage NNTP Listener bound endpoint={Endpoint} family={AddressFamily}")]
        public static partial void EndpointBound(ILogger logger, string Endpoint, string AddressFamily);

        /// <summary>Information: accept loops are running.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="SocketCount">Number of bound sockets.</param>
        /// <param name="BindPortTls">Configured TLS listen port.</param>
        [LoggerMessage(
            EventId = 5402,
            Level = LogLevel.Information,
            Message = "Storage NNTP Listener running sockets={SocketCount} bindPortTls={BindPortTls}")]
        public static partial void Running(ILogger logger, int SocketCount, int BindPortTls);

        /// <summary>Information: listener retirement has begun.</summary>
        /// <param name="logger">Listener logger.</param>
        [LoggerMessage(
            EventId = 5403,
            Level = LogLevel.Information,
            Message = "Storage NNTP Listener retiring")]
        public static partial void Retiring(ILogger logger);

        /// <summary>Information: listener has fully stopped.</summary>
        /// <param name="logger">Listener logger.</param>
        [LoggerMessage(
            EventId = 5404,
            Level = LogLevel.Information,
            Message = "Storage NNTP Listener stopped")]
        public static partial void Stopped(ILogger logger);

        /// <summary>Error: listener failed during start; bound resources are disposed.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Reason">Failure reason text.</param>
        [LoggerMessage(
            EventId = 5405,
            Level = LogLevel.Error,
            Message = "Storage NNTP Listener failed to start: {Reason}")]
        public static partial void StartFailed(ILogger logger, string Reason);

        /// <summary>Warning: TLS handshake failed for an accepted socket.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Remote">Remote endpoint string.</param>
        [LoggerMessage(
            EventId = 5406,
            Level = LogLevel.Warning,
            Message = "Storage NNTP Listener TLS handshake failed remote={Remote}")]
        public static partial void HandshakeFailed(ILogger logger, string Remote);

        /// <summary>Warning: connection timed out during handshake or I/O progress.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Stage">Timeout stage label (for example <c>tls-handshake</c> or <c>io-progress</c>).</param>
        /// <param name="Remote">Remote endpoint string.</param>
        [LoggerMessage(
            EventId = 5407,
            Level = LogLevel.Warning,
            Message = "Storage NNTP Listener connection timed out stage={Stage} remote={Remote}")]
        public static partial void ConnectionTimedOut(ILogger logger, string Stage, string Remote);

        /// <summary>Debug: connection admitted after accept.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Remote">Remote endpoint string.</param>
        /// <param name="Active">Current admitted connection count.</param>
        [LoggerMessage(
            EventId = 5408,
            Level = LogLevel.Debug,
            Message = "Storage NNTP Listener accepted remote={Remote} active={Active}")]
        public static partial void Accepted(ILogger logger, string Remote, int Active);

        /// <summary>Warning: accept rejected because <c>Listener:MaxActiveConnections</c> was reached.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Remote">Remote endpoint string.</param>
        /// <param name="Max">Configured maximum active connections.</param>
        [LoggerMessage(
            EventId = 5409,
            Level = LogLevel.Warning,
            Message = "Storage NNTP Listener rejected connection at capacity remote={Remote} max={Max}")]
        public static partial void CapacityRejected(ILogger logger, string Remote, int Max);

        /// <summary>Warning: unsupported wildcard address family skipped during bind.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="AddressFamily">Skipped address family name.</param>
        /// <param name="Reason">Socket error code string.</param>
        [LoggerMessage(
            EventId = 5410,
            Level = LogLevel.Warning,
            Message = "Storage NNTP Listener skipped unsupported wildcard family family={AddressFamily}: {Reason}")]
        public static partial void WildcardFamilySkipped(ILogger logger, string AddressFamily, string Reason);

        /// <summary>Warning: unexpected non-fatal connection failure after accept.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Remote">Remote endpoint string.</param>
        /// <param name="ErrorType">Exception type name.</param>
        [LoggerMessage(
            EventId = 5411,
            Level = LogLevel.Warning,
            Message = "Storage NNTP Listener connection failed remote={Remote} error={ErrorType}")]
        public static partial void ConnectionFailed(ILogger logger, string Remote, string ErrorType);

        /// <summary>Debug: routine peer reset or transport tear-down after accept; not an operational failure.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Remote">Remote endpoint string.</param>
        [LoggerMessage(
            EventId = 5412,
            Level = LogLevel.Debug,
            Message = "Storage NNTP Listener connection peer disconnect remote={Remote}")]
        public static partial void ConnectionPeerDisconnected(ILogger logger, string Remote);

        /// <summary>
        /// Error: a tracked connection task faulted during drain. Per-connection handlers already log expected
        /// handshake/I/O/protocol faults and complete successfully; a fault here is unexpected.
        /// </summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="exception">Unexpected drain fault.</param>
        [LoggerMessage(
            EventId = 5413,
            Level = LogLevel.Error,
            Message = "Storage NNTP Listener connection drain observed unexpected task failure")]
        public static partial void ConnectionDrainFailed(ILogger logger, Exception exception);

        /// <summary>
        /// Warning: graceful connection drain exceeded <c>GracefulShutdownTimeout</c>; remaining
        /// sessions are force-closed.
        /// </summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Remaining">Tracked connections still running at budget expiry.</param>
        /// <param name="BudgetMilliseconds">Graceful drain budget that elapsed.</param>
        [LoggerMessage(
            EventId = 5414,
            Level = LogLevel.Warning,
            Message = "Storage NNTP Listener drain budget expired remaining={Remaining} budgetMs={BudgetMilliseconds}; force-closing sessions")]
        public static partial void DrainBudgetExpired(ILogger logger, int Remaining, long BudgetMilliseconds);

        /// <summary>Information: force-close issued against one tracked session.</summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Remote">Remote endpoint string when known.</param>
        [LoggerMessage(
            EventId = 5415,
            Level = LogLevel.Information,
            Message = "Storage NNTP Listener force-closing session remote={Remote}")]
        public static partial void SessionForceClosed(ILogger logger, string Remote);

        /// <summary>
        /// Information: a remaining session received an RFC temporary-unavailable <c>400</c> before force-close.
        /// </summary>
        /// <param name="logger">Listener logger.</param>
        /// <param name="Remote">Remote endpoint string when known.</param>
        [LoggerMessage(
            EventId = 5416,
            Level = LogLevel.Information,
            Message = "Storage NNTP Listener shutdown notified session with 400 remote={Remote}")]
        public static partial void SessionShutdownNotified(ILogger logger, string Remote);
    }
}
