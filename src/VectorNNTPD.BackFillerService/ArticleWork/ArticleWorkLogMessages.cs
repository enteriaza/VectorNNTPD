using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.ArticleWork
{
    /// <summary>
    /// Source-generated Article Work consumer and response-publisher logs.
    /// Never includes payloads or credentials.
    /// </summary>
    internal static partial class ArticleWorkLogMessages
    {
        /// <summary>
        /// Writes an Information event after a consumption session gets a current connection, and before it opens a channel.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone of the session being started.</param>
        /// <param name="queue">Provider queue the session will consume.</param>
        /// <param name="generation">Connection generation the channel is opened against.</param>
        [LoggerMessage(
            EventId = 5300,
            Level = LogLevel.Information,
            Message = "Article Work consumer starting backbone={Backbone} queue={Queue} generation={Generation}")]
        internal static partial void ConsumerStarting(ILogger logger, string backbone, string queue, long generation);

        /// <summary>
        /// Writes an Information event after consume registration succeeds and the session is running.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone of the running session.</param>
        /// <param name="queue">Provider queue being consumed.</param>
        /// <param name="generation">Connection generation of the consumption channel.</param>
        /// <param name="consumerTag">Consumer tag returned by registration.</param>
        [LoggerMessage(
            EventId = 5301,
            Level = LogLevel.Information,
            Message = "Article Work consumer running backbone={Backbone} queue={Queue} generation={Generation} consumerTag={ConsumerTag}")]
        internal static partial void ConsumerRunning(ILogger logger, string backbone, string queue, long generation, string consumerTag);

        /// <summary>
        /// Writes an Information event when retirement has moved a session to retiring and the session was not yet stopped.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone of the retiring session.</param>
        /// <param name="generation">Connection generation captured when the session started. Unchanged by retirement.</param>
        [LoggerMessage(
            EventId = 5302,
            Level = LogLevel.Information,
            Message = "Article Work consumer retiring backbone={Backbone} generation={Generation}")]
        internal static partial void ConsumerRetiring(ILogger logger, string backbone, long generation);

        /// <summary>
        /// Writes an Information event after the consumption channel is disposed and the session state is stopped.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone of the stopped session.</param>
        /// <param name="generation">Connection generation captured when the session started.</param>
        [LoggerMessage(
            EventId = 5303,
            Level = LogLevel.Information,
            Message = "Article Work consumer stopped backbone={Backbone} generation={Generation}")]
        internal static partial void ConsumerStopped(ILogger logger, string backbone, long generation);

        /// <summary>
        /// Writes a Warning event after the pipeline returns <see cref="ArticleWorkOutcome.InvalidRequest"/> for a delivery.
        /// The reason is produced during the initial bounded parse; the message body is not reparsed for diagnostics.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone of the session that processed the delivery.</param>
        /// <param name="generation">Delivery connection generation.</param>
        /// <param name="deliveryTag">Channel-scoped delivery tag.</param>
        /// <param name="reason">
        /// Bounded failure reason from the pipeline's parser. Examples: "RabbitMQ article-work payload exceeds WorkRequestMaxPayloadBytes",
        /// "Invalid JSON", "Missing required field MessageId". This method logs the text and does not throw.
        /// </param>
        [LoggerMessage(
            EventId = 5304,
            Level = LogLevel.Warning,
            Message = "Article Work request rejected backbone={Backbone} generation={Generation} deliveryTag={DeliveryTag} reason={Reason}")]
        internal static partial void RequestRejected(ILogger logger, string backbone, long generation, ulong deliveryTag, string reason);

        /// <summary>
        /// Writes a Warning event when active processing finds the session channel missing, closed, or on a different generation, and skips settlement.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone of the session.</param>
        /// <param name="generation">Delivery connection generation that was not settled.</param>
        /// <param name="deliveryTag">Channel-scoped delivery tag that was not settled.</param>
        [LoggerMessage(
            EventId = 5305,
            Level = LogLevel.Warning,
            Message = "Article Work settlement skipped on stale channel backbone={Backbone} generation={Generation} deliveryTag={DeliveryTag}")]
        internal static partial void StaleSettlementSkipped(ILogger logger, string backbone, long generation, ulong deliveryTag);

        /// <summary>
        /// Writes an Error event when session start fails, before the exception propagates.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone that failed to start.</param>
        /// <param name="queue">Provider queue that failed to start.</param>
        /// <param name="reason">
        /// Caller-supplied failure text. The session passes <see cref="Exception.Message"/>.
        /// This method logs that text and does not throw.
        /// </param>
        [LoggerMessage(
            EventId = 5306,
            Level = LogLevel.Error,
            Message = "Article Work consumer failed to start backbone={Backbone} queue={Queue}: {Reason}")]
        internal static partial void ConsumerStartFailed(ILogger logger, string backbone, string queue, string reason);

        /// <summary>
        /// Writes an Error event when a connection-replacement rebuild, a capacity-triggered reconciling, or the shutdown wait for that rebuild fails.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="reason">
        /// Caller-supplied failure text. Callers pass <see cref="Exception.Message"/> and continue or rethrow themselves.
        /// This method logs that text and does not throw.
        /// </param>
        [LoggerMessage(
            EventId = 5307,
            Level = LogLevel.Error,
            Message = "Article Work consumers failed to rebuild after connection replacement: {Reason}")]
        internal static partial void ConsumerReplaceFailed(ILogger logger, string reason);

        /// <summary>
        /// Writes an Information event during retirement, after the retiring event, with the shutdown snapshot captured at session construction.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone being retired.</param>
        /// <param name="generation">Connection generation captured when the session started.</param>
        /// <param name="drainQueuedWork">Captured policy for admitting queued work during retirement.</param>
        /// <param name="finishActiveArticles">Captured policy for letting active work finish during retirement.</param>
        /// <param name="graceSeconds">
        /// Whole seconds of the captured grace value. The session logs this value and does not start a timer from it.
        /// </param>
        [LoggerMessage(
            EventId = 5308,
            Level = LogLevel.Information,
            Message = "Article Work consumer shutdown policy backbone={Backbone} generation={Generation} drainQueuedWork={DrainQueuedWork} finishActiveArticles={FinishActiveArticles} graceSeconds={GraceSeconds}")]
        internal static partial void ConsumerShutdownPolicy(
            ILogger logger,
            string backbone,
            long generation,
            bool drainQueuedWork,
            bool finishActiveArticles,
            int graceSeconds);

        /// <summary>
        /// Writes a Warning event when the retirement shutdown token fires, before queued and active work are cancelled.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone whose shutdown grace callback ran.</param>
        /// <param name="generation">Connection generation captured when the session started.</param>
        [LoggerMessage(
            EventId = 5309,
            Level = LogLevel.Warning,
            Message = "Article Work consumer shutdown grace expired backbone={Backbone} generation={Generation}")]
        internal static partial void ConsumerShutdownGraceExpired(ILogger logger, string backbone, long generation);

        /// <summary>
        /// Writes a Warning event when grace expiry aborts the consume channel to unblock stuck ACK/Basic.Cancel.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone whose consume channel was aborted.</param>
        /// <param name="generation">Connection generation captured when the session started.</param>
        [LoggerMessage(
            EventId = 5334,
            Level = LogLevel.Warning,
            Message = "Article Work consumer aborted channel after shutdown grace backbone={Backbone} generation={Generation}; in-flight settlement is ambiguous and left for redelivery")]
        internal static partial void ConsumerShutdownGraceAbortedChannel(
            ILogger logger,
            string backbone,
            long generation);

        /// <summary>
        /// Writes a Warning when broker ACK/REJECT fails or is ambiguous after the lease claimed its one attempt.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Broker or client exception attached to the event.</param>
        /// <param name="Status">Structured settlement status (<c>Failed</c> or <c>Ambiguous</c>).</param>
        /// <param name="Operation"><c>ACK</c> or <c>REJECT</c>.</param>
        /// <param name="RequestId">Article Work request id when known; empty otherwise.</param>
        /// <param name="MessageId">Article Message-ID when known; empty otherwise.</param>
        /// <param name="Backbone">Provider backbone when known; empty otherwise.</param>
        /// <param name="DeliveryTag">Channel-scoped delivery tag.</param>
        /// <param name="Generation">Connection generation bound to the lease.</param>
        /// <param name="ChannelRetirementInitiated">Whether the consume channel was aborted by this settlement.</param>
        [LoggerMessage(
            EventId = 5335,
            Level = LogLevel.Warning,
            Message = "Article Work broker settlement {Status} operation={Operation} requestId={RequestId} messageId={MessageId} backbone={Backbone} deliveryTag={DeliveryTag} generation={Generation} channelRetirementInitiated={ChannelRetirementInitiated}")]
        internal static partial void SettlementUnconfirmed(
            ILogger logger,
            Exception? exception,
            string Status,
            string Operation,
            string RequestId,
            string MessageId,
            string Backbone,
            ulong DeliveryTag,
            long Generation,
            bool ChannelRetirementInitiated);

        /// <summary>
        /// Writes an Information event when a publish-channel rebuild has a current connection and before the channel is created.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="generation">Connection generation the new publication channel is opened against.</param>
        [LoggerMessage(
            EventId = 5310,
            Level = LogLevel.Information,
            Message = "Article Work response publisher starting generation={Generation}")]
        internal static partial void PublisherStarting(ILogger logger, long generation);

        /// <summary>
        /// Writes an Information event after a startup installs a publication channel and the publisher state is running.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="generation">Installed publish-channel generation, or zero when no channel is installed.</param>
        [LoggerMessage(
            EventId = 5311,
            Level = LogLevel.Information,
            Message = "Article Work response publisher running generation={Generation}")]
        internal static partial void PublisherRunning(ILogger logger, long generation);

        /// <summary>
        /// Writes an Information event at the start of disposal, after the publisher enters retiring and before replacement work is awaited.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="generation">Installed publish-channel generation at retirement, or zero when no channel is installed.</param>
        [LoggerMessage(
            EventId = 5312,
            Level = LogLevel.Information,
            Message = "Article Work response publisher retiring generation={Generation}")]
        internal static partial void PublisherRetiring(ILogger logger, long generation);

        /// <summary>
        /// Writes an Information event after the publication channel is cleared and the publisher state is stopped.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="generation">
        /// Channel generation after disposal. The publisher clears the channel before this call, so the value is zero.
        /// </param>
        [LoggerMessage(
            EventId = 5313,
            Level = LogLevel.Information,
            Message = "Article Work response publisher stopped generation={Generation}")]
        internal static partial void PublisherStopped(ILogger logger, long generation);

        /// <summary>
        /// Writes an Error event when the publisher startup fails, before the exception propagates and start is allowed to retry.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="reason">
        /// Caller-supplied failure text. The publisher passes <see cref="Exception.Message"/>.
        /// This method logs that text and does not throw.
        /// </param>
        [LoggerMessage(
            EventId = 5314,
            Level = LogLevel.Error,
            Message = "Article Work response publisher failed to start: {Reason}")]
        internal static partial void PublisherStartFailed(ILogger logger, string reason);

        /// <summary>
        /// Writes an Error event when a connection-replacement channel rebuild fails, or when disposal's wait for that rebuild fails.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="reason">
        /// Caller-supplied failure text. Callers pass <see cref="Exception.Message"/>.
        /// The rebuild path logs and continues; disposal logs and continues. This method does not throw.
        /// </param>
        [LoggerMessage(
            EventId = 5315,
            Level = LogLevel.Error,
            Message = "Article Work response publisher failed to rebuild after connection replacement: {Reason}")]
        internal static partial void PublisherReplaceFailed(ILogger logger, string reason);

        /// <summary>
        /// Writes a Warning event when publication fails for a reason other than <see cref="OperationCanceledException"/>, before that exception propagates.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="generation">
        /// Publish-channel generation captured for the attempt, or zero when failure happens before a channel generation is captured.
        /// </param>
        /// <param name="requestId">
        /// Caller-supplied request identity text. The publisher passes the <c>D</c> format, or <c>(none)</c> when the intent has no request id.
        /// </param>
        /// <param name="outcome">
        /// Caller-supplied outcome text. The publisher passes the outcome's <c>ToString()</c> name, not the wire name.
        /// </param>
        /// <param name="reason">
        /// Caller-supplied failure text. The publisher passes <see cref="Exception.Message"/> and then rethrows.
        /// This method logs that text and does not throw.
        /// </param>
        [LoggerMessage(
            EventId = 5316,
            Level = LogLevel.Warning,
            Message = "Article Work response publication failed generation={Generation} requestId={RequestId} outcome={Outcome}: {Reason}")]
        internal static partial void PublicationFailed(
            ILogger logger,
            long generation,
            string requestId,
            string outcome,
            string reason);

        /// <summary>
        /// Writes a Warning when a mandatory Success/terminal reply is returned as unroutable.
        /// </summary>
        /// <remarks>
        /// Article retrieval may already have succeeded. This event means RPC delivery to ReplyTo failed permanently;
        /// the delivery pipeline settles NACK without requeue so the work is not re-fetched indefinitely.
        /// No dead-letter exchange is declared on Article Work queues, so this settlement discards the broker message.
        /// Structured fields (request id, Message-ID, backbone, correlation, ReplyTo, outcome) are the durable
        /// diagnostic and operator-recovery trail for that intentional discard — not a claim that the broker
        /// dead-lettered the delivery.
        /// </remarks>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="generation">Publish-channel generation that attempted the reply.</param>
        /// <param name="requestId">Request id in <c>D</c> format, or <c>(none)</c>.</param>
        /// <param name="messageId">Work Message-ID when known, or <c>(none)</c>.</param>
        /// <param name="backbone">Provider backbone label when known, or <c>(none)</c>.</param>
        /// <param name="correlationId">AMQP correlation id from the original work.</param>
        /// <param name="replyTo">AMQP ReplyTo queue name that was missing.</param>
        /// <param name="outcome">Handler outcome that required the reply (typically Success).</param>
        /// <param name="reason">Exception message from the unroutable classification.</param>
        [LoggerMessage(
            EventId = 5330,
            Level = LogLevel.Warning,
            Message = "Article Work reply permanently unroutable generation={Generation} requestId={RequestId} messageId={MessageId} backbone={Backbone} correlationId={CorrelationId} replyTo={ReplyTo} outcome={Outcome}: {Reason}. Article may have been retrieved; RPC response was not delivered. Work will not be requeued for refetch; broker message is discarded without a dead-letter exchange.")]
        internal static partial void ReplyUnroutableTerminal(
            ILogger logger,
            long generation,
            string requestId,
            string messageId,
            string backbone,
            string correlationId,
            string replyTo,
            string outcome,
            string reason);

        /// <summary>
        /// Writes a Warning when reply serialization or reply-coordinate validation fails before publish.
        /// </summary>
        /// <remarks>
        /// The failure is deterministic for this intent. The delivery pipeline settles NACK without requeue so classic
        /// queues cannot re-download the article for a response that will never serialize. Request id, correlation,
        /// ReplyTo, and outcome are logged; credentials and article bodies are not.
        /// </remarks>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="requestId">Request id in <c>D</c> format, or <c>(none)</c>.</param>
        /// <param name="messageId">Work Message-ID when known, or <c>(none)</c>.</param>
        /// <param name="backbone">Provider backbone label when known, or <c>(none)</c>.</param>
        /// <param name="correlationId">AMQP correlation id from the original work, or <c>(none)</c>.</param>
        /// <param name="replyTo">AMQP ReplyTo when present, or <c>(none)</c>.</param>
        /// <param name="outcome">Handler outcome that required the reply.</param>
        /// <param name="reason">Validation exception message (non-secret).</param>
        [LoggerMessage(
            EventId = 5331,
            Level = LogLevel.Warning,
            Message = "Article Work reply validation failed requestId={RequestId} messageId={MessageId} backbone={Backbone} correlationId={CorrelationId} replyTo={ReplyTo} outcome={Outcome}: {Reason}. Work will not be requeued for refetch.")]
        internal static partial void ReplyValidationTerminal(
            ILogger logger,
            string requestId,
            string messageId,
            string backbone,
            string correlationId,
            string replyTo,
            string outcome,
            string reason);

        /// <summary>
        /// Writes a Debug event after the broker confirms a response, and the publication generation and channel are still current.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="generation">Publish-channel generation that was confirmed.</param>
        /// <param name="requestId">
        /// Caller-supplied request identity text. The publisher passes the <c>D</c> format, or <c>(none)</c> when the intent has no request id.
        /// </param>
        /// <param name="correlationId">AMQP correlation id echoed on the confirmed publication.</param>
        /// <param name="outcome">Wire outcome name supplied by the caller.</param>
        [LoggerMessage(
            EventId = 5317,
            Level = LogLevel.Debug,
            Message = "Article Work response published and confirmed generation={Generation} requestId={RequestId} correlationId={CorrelationId} outcome={Outcome}")]
        internal static partial void PublicationConfirmed(
            ILogger logger,
            long generation,
            string requestId,
            string correlationId,
            string outcome);

        /// <summary>
        /// Writes an Information event at the end of a reconciled pass, including a pass that starts no sessions because topology is not ready.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="DesiredConsumers">Desired Article Work consumer channels.</param>
        /// <param name="StartingConsumers">Article Work consumer channels currently starting.</param>
        /// <param name="RunningConsumers">Running Article Work consumer channels.</param>
        /// <param name="FailedConsumers">Failed Article Work consumer-channel starts.</param>
        [LoggerMessage(
            EventId = 5318,
            Level = LogLevel.Information,
            Message = "Article Work consumer reconcile completed desiredConsumers={DesiredConsumers} startingConsumers={StartingConsumers} runningConsumers={RunningConsumers} failedConsumers={FailedConsumers}")]
        internal static partial void ConsumerReconcileCompleted(
            ILogger logger,
            int DesiredConsumers,
            int StartingConsumers,
            int RunningConsumers,
            int FailedConsumers);

        /// <summary>
        /// Writes an Information event after one backbone's provider exchange, queue, and binding are declared.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Backbone whose topology declaration succeeded.</param>
        /// <param name="queue">Provider entity name that was declared.</param>
        /// <param name="desiredQueueType">Hosts-derived queue type (<c>Classic</c> or <c>Quorum</c>).</param>
        /// <param name="configuredHostCount">Unique configured <c>RabbitMQ:Hosts</c> count used to derive topology.</param>
        [LoggerMessage(
            EventId = 5319,
            Level = LogLevel.Information,
            Message = "Article Work provider topology declared backbone={Backbone} queue={Queue} desiredQueueType={DesiredQueueType} configuredHostCount={ConfiguredHostCount}")]
        internal static partial void ProviderTopologyDeclared(
            ILogger logger,
            string backbone,
            string queue,
            string desiredQueueType,
            int configuredHostCount);

        /// <summary>
        /// Writes an Error event when provider topology cannot be declared because the connection is not ready, channel creation fails, or that backbone's declaration fails.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Backbone whose declaration did not succeed.</param>
        /// <param name="queue">Provider entity name that was not left ready.</param>
        /// <param name="desiredQueueType">Hosts-derived queue type that was attempted.</param>
        /// <param name="configuredHostCount">Unique configured host count that selected that queue type.</param>
        /// <param name="reason">
        /// Caller-supplied failure text. The service passes <see cref="Exception.Message"/> or a fixed not-ready message.
        /// <see cref="OperationCanceledException"/> is not logged here. This method does not throw.
        /// </param>
        [LoggerMessage(
            EventId = 5320,
            Level = LogLevel.Error,
            Message = "Article Work provider topology declaration failed backbone={Backbone} queue={Queue} desiredQueueType={DesiredQueueType} configuredHostCount={ConfiguredHostCount}: {Reason}")]
        internal static partial void ProviderTopologyDeclareFailed(
            ILogger logger,
            string backbone,
            string queue,
            string desiredQueueType,
            int configuredHostCount,
            string reason);

        /// <summary>
        /// Writes the single Information terminal event for one handled Article Work item after the
        /// authoritative processing outcome is known (including retention admission when that path runs).
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="requestId">
        /// Work item <see cref="ArticleWorkRequest.RequestId"/> as a "D" GUID string. Never a Message-ID,
        /// delivery tag, or AMQP correlation id.
        /// </param>
        /// <param name="messageId">Request Message-ID, or <c>(none)</c> when it was not resolved.</param>
        /// <param name="backbone">Request backbone, or <c>(none)</c> when it was not resolved.</param>
        /// <param name="connectionId">
        /// <see cref="VectorNNTPD.BackFillerService.Nntp.NntpProviderSession.ConnectionId"/> as a "D" GUID string,
        /// or empty when no physical session was leased for this outcome.
        /// </param>
        /// <param name="outcome">
        /// <c>Found</c> only after retention made the article available; otherwise <c>NotFound</c>,
        /// <c>ValidationFailed</c>, or <c>Failed</c> for the terminal handler outcome.
        /// </param>
        /// <param name="reason">
        /// Validation failure reason, retention rejection kind, or provider/retrieval diagnostic for
        /// <c>Failed</c>. Empty for successful <c>Found</c> and typically empty for <c>NotFound</c>.
        /// </param>
        /// <param name="statusCode">
        /// NNTP status as decimal text when the server produced one; empty otherwise.
        /// </param>
        /// <param name="elapsed">
        /// Elapsed seconds from the ARTICLE send. Zero when ARTICLE was not sent.
        /// The message renders this value with three fractional digits (<c>0.000</c>).
        /// </param>
        [LoggerMessage(
            EventId = 5321,
            Level = LogLevel.Information,
            Message = "Article processed requestId={RequestId} messageId={MessageId} backbone={Backbone} connectionId={ConnectionId} outcome={Outcome} reason={Reason} statusCode={StatusCode} elapsed={Elapsed:0.000} s")]
        internal static partial void ArticleProcessed(
            ILogger logger,
            string requestId,
            string messageId,
            string backbone,
            string connectionId,
            string outcome,
            string reason,
            string statusCode,
            double elapsed);

        /// <summary>
        /// Writes an Error event when the periodic reconcile loop will retry after backoff.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Reason">Exception message, or a stable reason when topology for a desired consumer is not ready. The loop stays on the same task.</param>
        [LoggerMessage(
            EventId = 5322,
            Level = LogLevel.Error,
            Message = "Article Work reconcile loop failed and will retry: {Reason}")]
        internal static partial void ConsumerReconcileFailed(ILogger logger, string Reason);

        /// <summary>
        /// Writes a Warning event when a running consumer session observes an unexpected channel fault or broker consumer cancellation.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone label.</param>
        /// <param name="generation">Connection generation of the faulted channel.</param>
        /// <param name="kind">Fault classification.</param>
        /// <param name="reason">Broker or client reason text.</param>
        [LoggerMessage(
            EventId = 5323,
            Level = LogLevel.Warning,
            Message = "Article Work consumer channel faulted backbone={Backbone} generation={Generation} kind={Kind}: {Reason}")]
        internal static partial void ConsumerChannelFaulted(
            ILogger logger,
            string backbone,
            long generation,
            RabbitMqChannelFaultKind kind,
            string reason);

        /// <summary>
        /// Writes a Warning event when the response publisher observes an unexpected publish-channel fault and will rebuild on the current connection.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="generation">Connection generation of the faulted channel.</param>
        /// <param name="kind">Fault classification.</param>
        /// <param name="reason">Broker or client reason text.</param>
        [LoggerMessage(
            EventId = 5324,
            Level = LogLevel.Warning,
            Message = "Article Work publish channel faulted generation={Generation} kind={Kind}: {Reason}")]
        internal static partial void PublisherChannelFaulted(
            ILogger logger,
            long generation,
            RabbitMqChannelFaultKind kind,
            string reason);

        /// <summary>
        /// Writes a Warning event when topology declaration succeeded but quorum membership is not ready.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Backbone whose membership is insufficient or unverifiable.</param>
        /// <param name="queue">Provider queue name.</param>
        /// <param name="kind">Membership health classification.</param>
        /// <param name="requiredMembers">Configured membership floor.</param>
        /// <param name="observedMembers">Observed configured members, or <c>-1</c> when unknown.</param>
        /// <param name="onlineMembers">Observed online members, or <c>-1</c> when unknown.</param>
        /// <param name="reason">Stable diagnostic text. Never credentials.</param>
        [LoggerMessage(
            EventId = 5325,
            Level = LogLevel.Warning,
            Message = "Article Work quorum membership not ready backbone={Backbone} queue={Queue} kind={Kind} requiredMembers={RequiredMembers} observedMembers={ObservedMembers} onlineMembers={OnlineMembers}: {Reason}")]
        internal static partial void QuorumMembershipNotReady(
            ILogger logger,
            string backbone,
            string queue,
            ArticleWorkQuorumHealthKind kind,
            int requiredMembers,
            int observedMembers,
            int onlineMembers,
            string reason);

        /// <summary>
        /// Writes an Information event when a previously unready queue now meets the membership policy.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Backbone whose membership became healthy.</param>
        /// <param name="queue">Provider queue name.</param>
        /// <param name="requiredMembers">Configured membership floor.</param>
        /// <param name="observedMembers">Verified configured members.</param>
        /// <param name="onlineMembers">Verified online members.</param>
        [LoggerMessage(
            EventId = 5326,
            Level = LogLevel.Information,
            Message = "Article Work quorum membership healthy backbone={Backbone} queue={Queue} requiredMembers={RequiredMembers} observedMembers={ObservedMembers} onlineMembers={OnlineMembers}")]
        internal static partial void QuorumMembershipHealthy(
            ILogger logger,
            string backbone,
            string queue,
            int requiredMembers,
            int observedMembers,
            int onlineMembers);

        /// <summary>
        /// Writes a Warning event when a delivery is NACKed without requeue because the delivery limit is exhausted.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone of the session.</param>
        /// <param name="generation">Delivery connection generation.</param>
        /// <param name="deliveryTag">Channel-scoped delivery tag.</param>
        /// <param name="deliveryCount">Broker <c>x-delivery-count</c> for this delivery.</param>
        /// <param name="deliveryLimit">Configured finite delivery limit.</param>
        /// <param name="outcome">Outcome that would have requeued if retries remained.</param>
        [LoggerMessage(
            EventId = 5327,
            Level = LogLevel.Warning,
            Message = "Article Work delivery limit exhausted backbone={Backbone} generation={Generation} deliveryTag={DeliveryTag} deliveryCount={DeliveryCount} deliveryLimit={DeliveryLimit} outcome={Outcome}")]
        internal static partial void DeliveryLimitExhausted(
            ILogger logger,
            string backbone,
            long generation,
            ulong deliveryTag,
            int deliveryCount,
            int deliveryLimit,
            string outcome);

        /// <summary>
        /// Writes a Warning when a running consumer with active pipeline work has made no progress beyond the stall threshold.
        /// Membership reconcile retires and replaces the session.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone of the stalled session.</param>
        /// <param name="generation">Connection generation of the consumer channel.</param>
        /// <param name="activeCount">Active pipeline deliveries observed at detection.</param>
        /// <param name="stallThreshold">Configured stall age that was exceeded.</param>
        [LoggerMessage(
            EventId = 5328,
            Level = LogLevel.Warning,
            Message = "Article Work consumer processing stalled backbone={Backbone} generation={Generation} activeCount={ActiveCount} stallThreshold={StallThreshold}; retiring session for rebuild")]
        internal static partial void ConsumerProcessingStalled(
            ILogger logger,
            string backbone,
            long generation,
            int activeCount,
            TimeSpan stallThreshold);

        /// <summary>
        /// Writes a Warning when desired consume slots cannot start because provider topology or quorum membership is not ready.
        /// Fail-closed policy is unchanged; the reconcile loop continues with backoff.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="desiredConsumers">Article Work consumer channels desired at the start of the pass.</param>
        /// <param name="healthyConsumers">Tracked Article Work consumer channels that are still open.</param>
        /// <param name="consecutiveUnavailablePasses">How many consecutive infrastructure-unavailable passes have occurred.</param>
        [LoggerMessage(
            EventId = 5329,
            Level = LogLevel.Warning,
            Message = "Article Work infrastructure unavailable desiredConsumers={DesiredConsumers} healthyConsumers={HealthyConsumers} consecutiveUnavailablePasses={ConsecutiveUnavailablePasses}")]
        internal static partial void ConsumerInfrastructureUnavailable(
            ILogger logger,
            int desiredConsumers,
            int healthyConsumers,
            int consecutiveUnavailablePasses);

        /// <summary>
        /// Writes an Information event when membership reconcile succeeds after one or more infrastructure-unavailable passes.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="desiredConsumers">Article Work consumer channels desired at the start of the recovering pass.</param>
        /// <param name="previousUnavailablePasses">Consecutive unavailable passes cleared by this success.</param>
        [LoggerMessage(
            EventId = 5330,
            Level = LogLevel.Information,
            Message = "Article Work infrastructure recovered desiredConsumers={DesiredConsumers} previousUnavailablePasses={PreviousUnavailablePasses}")]
        internal static partial void ConsumerInfrastructureRecovered(
            ILogger logger,
            int desiredConsumers,
            int previousUnavailablePasses);

        /// <summary>
        /// Writes an Information event when a later shutdown or recovery caller cancels the shared retirement budget
        /// of an already-running session retirement (for example after a channel-fault start with no budget).
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone label.</param>
        /// <param name="generation">Connection generation of the retiring session.</param>
        [LoggerMessage(
            EventId = 5332,
            Level = LogLevel.Information,
            Message = "Article Work consumer retirement budget escalated backbone={Backbone} generation={Generation}")]
        internal static partial void ConsumerRetirementBudgetEscalated(
            ILogger logger,
            string backbone,
            long generation);

        /// <summary>
        /// Writes a Warning event when one session's retire/dispose fails during concurrent membership teardown
        /// and other sessions continue.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Provider backbone label.</param>
        /// <param name="generation">Connection generation of the failing session.</param>
        /// <param name="reason">Non-secret failure text.</param>
        [LoggerMessage(
            EventId = 5333,
            Level = LogLevel.Warning,
            Message = "Article Work consumer session retire failed backbone={Backbone} generation={Generation}: {Reason}")]
        internal static partial void ConsumerSessionRetireFailed(
            ILogger logger,
            string backbone,
            long generation,
            string reason);

        /// <summary>Writes a Debug event when the coalescing reconcile worker starts.</summary>
        [LoggerMessage(
            EventId = 5336,
            Level = LogLevel.Debug,
            Message = "Article Work coalescing reconcile worker started")]
        internal static partial void ConsumerCoalescingReconcileWorkerStarted(ILogger logger);

        /// <summary>Writes a Debug event when the coalescing reconcile worker stops.</summary>
        [LoggerMessage(
            EventId = 5337,
            Level = LogLevel.Debug,
            Message = "Article Work coalescing reconcile worker stopped")]
        internal static partial void ConsumerCoalescingReconcileWorkerStopped(ILogger logger);

        /// <summary>Writes a Debug event when a coalescing reconcile pass begins.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="TargetVersion">Request version this pass intends to cover.</param>
        [LoggerMessage(
            EventId = 5338,
            Level = LogLevel.Debug,
            Message = "Article Work coalescing reconcile pass started targetVersion={TargetVersion}")]
        internal static partial void ConsumerCoalescingReconcilePassStarted(ILogger logger, long TargetVersion);

        /// <summary>Writes a Debug event when a coalescing reconcile pass finishes.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="ObservedVersion">Version published as observed.</param>
        /// <param name="RequestVersion">Latest request version after the pass (may be higher when coalesced).</param>
        [LoggerMessage(
            EventId = 5339,
            Level = LogLevel.Debug,
            Message = "Article Work coalescing reconcile pass completed observedVersion={ObservedVersion} requestVersion={RequestVersion}")]
        internal static partial void ConsumerCoalescingReconcilePassCompleted(
            ILogger logger,
            long ObservedVersion,
            long RequestVersion);

        /// <summary>Writes a Warning event when the coalescing reconcile worker faults unexpectedly.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Reason">Non-secret failure text.</param>
        [LoggerMessage(
            EventId = 5340,
            Level = LogLevel.Warning,
            Message = "Article Work coalescing reconcile worker faulted: {Reason}")]
        internal static partial void ConsumerCoalescingReconcileWorkerFaulted(ILogger logger, string Reason);

        /// <summary>
        /// Writes a Warning when Article Work declares classic topology (exactly one configured RabbitMQ host).
        /// </summary>
        /// <remarks>
        /// Classic queues lack <c>x-delivery-limit</c> / <c>x-delivery-count</c>. Production must use
        /// two or more unique <c>RabbitMQ:Hosts</c> (quorum). Classic is for lab/single-broker development only.
        /// </remarks>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Backbone whose classic queue was declared.</param>
        /// <param name="queue">Provider queue name.</param>
        /// <param name="configuredHostCount">Unique configured host count (1 for classic).</param>
        [LoggerMessage(
            EventId = 5341,
            Level = LogLevel.Warning,
            Message = "Article Work classic topology is not for production backbone={Backbone} queue={Queue} configuredHostCount={ConfiguredHostCount}. Use two or more RabbitMQ:Hosts (quorum with x-delivery-limit).")]
        internal static partial void ClassicTopologyNotForProduction(
            ILogger logger,
            string backbone,
            string queue,
            int configuredHostCount);

        /// <summary>
        /// Writes per-backbone Article Work consumer-channel counts.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="backbone">Backbone whose consumer channels are counted.</param>
        /// <param name="desiredConsumers">Desired Article Work consumer channels for the backbone.</param>
        /// <param name="startingConsumers">Article Work consumer channels currently starting for the backbone.</param>
        /// <param name="runningConsumers">Running Article Work consumer channels for the backbone.</param>
        /// <param name="failedConsumers">Failed Article Work consumer-channel starts for the backbone.</param>
        [LoggerMessage(
            EventId = 5342,
            Level = LogLevel.Information,
            Message = "Article Work consumer accounting backbone={Backbone} desiredConsumers={DesiredConsumers} startingConsumers={StartingConsumers} runningConsumers={RunningConsumers} failedConsumers={FailedConsumers}")]
        internal static partial void ConsumerAccounting(
            ILogger logger,
            string backbone,
            int desiredConsumers,
            int startingConsumers,
            int runningConsumers,
            int failedConsumers);
    }
}
