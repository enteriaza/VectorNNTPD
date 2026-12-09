using System.Globalization;
using System.Text;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.Common.NntpDb
{
    /// <summary>
    /// Shared RabbitMQ workload and reserved settings from one <c>nntpsharedconfig</c> row.
    /// </summary>
    /// <remarks>
    /// Complements <see cref="NntpSharedRabbitMqConnectivity"/>. Exchange/queue <em>names</em> remain
    /// code wire contracts; these fields are the former <c>VectorNNTPD.RabbitMQ.json</c> knobs.
    /// BackFiller Serilog <c>Logging:RabbitMQ</c> target settings are not stored here — they remain in
    /// <c>VectorNNTPD.BackFillerService.json</c>. Never holds broker credentials.
    /// </remarks>
    /// <param name="ChannelLeaseTimeoutSeconds">Reserved channel lease timeout seconds.</param>
    /// <param name="ChannelPoolSize">Reserved channel pool size.</param>
    /// <param name="MinConnections">Reserved minimum connections.</param>
    /// <param name="MaxConnections">Reserved maximum connections.</param>
    /// <param name="MaxPendingLeaseWaiters">Reserved max pending lease waiters.</param>
    /// <param name="ConnectionScaleDownIdleSeconds">Reserved scale-down idle seconds.</param>
    /// <param name="ScaleDownCooldownSeconds">Reserved scale-down cooldown seconds.</param>
    /// <param name="MinimumConnectionLifetimeSeconds">Reserved minimum connection lifetime seconds.</param>
    /// <param name="PublishConfirmTimeoutSeconds">Publisher confirm timeout seconds.</param>
    /// <param name="MaximumShutdownDrainTimeoutSeconds">Validated shutdown drain budget seconds.</param>
    /// <param name="DegradedThreshold">Reserved degraded health threshold.</param>
    /// <param name="UnhealthyThreshold">Reserved consecutive unhealthy threshold.</param>
    /// <param name="WorkRequestMaxPayloadBytes">Article Work request max payload bytes.</param>
    /// <param name="ArticleWorkDeliveryLimit">Article Work delivery limit.</param>
    /// <param name="ArticleWorkQueueMaxLength">Article Work queue max length.</param>
    /// <param name="ArticleWorkQueueMessageTtlMilliseconds">Article Work queue message TTL milliseconds.</param>
    /// <param name="ConsumerPrefetchCount">Optional Basic.Qos prefetch, or <see langword="null"/>.</param>
    /// <param name="DiagnosticPayloadCorrelationId">Optional diagnostic CorrelationId, or <see langword="null"/>.</param>
    internal readonly record struct NntpSharedRabbitMqWorkload(
        int ChannelLeaseTimeoutSeconds,
        int ChannelPoolSize,
        int MinConnections,
        int MaxConnections,
        int MaxPendingLeaseWaiters,
        int ConnectionScaleDownIdleSeconds,
        int ScaleDownCooldownSeconds,
        int MinimumConnectionLifetimeSeconds,
        int PublishConfirmTimeoutSeconds,
        int MaximumShutdownDrainTimeoutSeconds,
        double DegradedThreshold,
        int UnhealthyThreshold,
        int WorkRequestMaxPayloadBytes,
        int ArticleWorkDeliveryLimit,
        int ArticleWorkQueueMaxLength,
        int ArticleWorkQueueMessageTtlMilliseconds,
        ushort? ConsumerPrefetchCount,
        string? DiagnosticPayloadCorrelationId)
    {
        /// <summary>Non-secret stand-in matching historical JSON defaults (tests).</summary>
        internal static NntpSharedRabbitMqWorkload Placeholder { get; } = new(
            ChannelLeaseTimeoutSeconds: 60,
            ChannelPoolSize: 512,
            MinConnections: 4,
            MaxConnections: 16,
            MaxPendingLeaseWaiters: 1024,
            ConnectionScaleDownIdleSeconds: 300,
            ScaleDownCooldownSeconds: 30,
            MinimumConnectionLifetimeSeconds: 300,
            PublishConfirmTimeoutSeconds: 10,
            MaximumShutdownDrainTimeoutSeconds: 30,
            DegradedThreshold: 0.75,
            UnhealthyThreshold: 5,
            WorkRequestMaxPayloadBytes: 1024,
            ArticleWorkDeliveryLimit: 5,
            ArticleWorkQueueMaxLength: 10000,
            ArticleWorkQueueMessageTtlMilliseconds: 60000,
            ConsumerPrefetchCount: null,
            DiagnosticPayloadCorrelationId: null);

        /// <summary>Non-secret fingerprint of workload fields (not AMQP reconnect).</summary>
        internal string WorkloadFingerprint() =>
            string.Create(
                CultureInfo.InvariantCulture,
                $"{ChannelLeaseTimeoutSeconds}|{ChannelPoolSize}|{MinConnections}|{MaxConnections}|{MaxPendingLeaseWaiters}|{ConnectionScaleDownIdleSeconds}|{ScaleDownCooldownSeconds}|{MinimumConnectionLifetimeSeconds}|{PublishConfirmTimeoutSeconds}|{MaximumShutdownDrainTimeoutSeconds}|{DegradedThreshold}|{UnhealthyThreshold}|{WorkRequestMaxPayloadBytes}|{ArticleWorkDeliveryLimit}|{ArticleWorkQueueMaxLength}|{ArticleWorkQueueMessageTtlMilliseconds}|{ConsumerPrefetchCount}|{DiagnosticPayloadCorrelationId}");

        /// <summary>Copies workload fields onto <paramref name="options"/>.</summary>
        /// <param name="options">Live RabbitMQ options mutated in place.</param>
        internal void CopyTo(RabbitMqOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            options.ChannelLeaseTimeoutSeconds = ChannelLeaseTimeoutSeconds;
            options.ChannelPoolSize = ChannelPoolSize;
            options.MinConnections = MinConnections;
            options.MaxConnections = MaxConnections;
            options.MaxPendingLeaseWaiters = MaxPendingLeaseWaiters;
            options.ConnectionScaleDownIdleSeconds = ConnectionScaleDownIdleSeconds;
            options.ScaleDownCooldownSeconds = ScaleDownCooldownSeconds;
            options.MinimumConnectionLifetimeSeconds = MinimumConnectionLifetimeSeconds;
            options.PublishConfirmTimeoutSeconds = PublishConfirmTimeoutSeconds;
            options.MaximumShutdownDrainTimeoutSeconds = MaximumShutdownDrainTimeoutSeconds;
            options.DegradedThreshold = DegradedThreshold;
            options.UnhealthyThreshold = UnhealthyThreshold;
            options.WorkRequestMaxPayloadBytes = WorkRequestMaxPayloadBytes;
            options.ArticleWorkDeliveryLimit = ArticleWorkDeliveryLimit;
            options.ArticleWorkQueueMaxLength = ArticleWorkQueueMaxLength;
            options.ArticleWorkQueueMessageTtlMilliseconds = ArticleWorkQueueMessageTtlMilliseconds;
            options.ConsumerPrefetchCount = ConsumerPrefetchCount;
            options.DiagnosticPayloadCorrelationId = DiagnosticPayloadCorrelationId;
        }

        /// <summary>Writes members (no secrets).</summary>
        /// <param name="builder">Destination.</param>
        /// <returns><see langword="true"/>.</returns>
        private bool PrintMembers(StringBuilder builder)
        {
            builder.Append("ChannelLeaseTimeoutSeconds = ").Append(ChannelLeaseTimeoutSeconds)
                .Append(", ChannelPoolSize = ").Append(ChannelPoolSize)
                .Append(", MinConnections = ").Append(MinConnections)
                .Append(", MaxConnections = ").Append(MaxConnections)
                .Append(", MaxPendingLeaseWaiters = ").Append(MaxPendingLeaseWaiters)
                .Append(", ConnectionScaleDownIdleSeconds = ").Append(ConnectionScaleDownIdleSeconds)
                .Append(", ScaleDownCooldownSeconds = ").Append(ScaleDownCooldownSeconds)
                .Append(", MinimumConnectionLifetimeSeconds = ").Append(MinimumConnectionLifetimeSeconds)
                .Append(", PublishConfirmTimeoutSeconds = ").Append(PublishConfirmTimeoutSeconds)
                .Append(", MaximumShutdownDrainTimeoutSeconds = ").Append(MaximumShutdownDrainTimeoutSeconds)
                .Append(", DegradedThreshold = ").Append(DegradedThreshold)
                .Append(", UnhealthyThreshold = ").Append(UnhealthyThreshold)
                .Append(", WorkRequestMaxPayloadBytes = ").Append(WorkRequestMaxPayloadBytes)
                .Append(", ArticleWorkDeliveryLimit = ").Append(ArticleWorkDeliveryLimit)
                .Append(", ArticleWorkQueueMaxLength = ").Append(ArticleWorkQueueMaxLength)
                .Append(", ArticleWorkQueueMessageTtlMilliseconds = ").Append(ArticleWorkQueueMessageTtlMilliseconds)
                .Append(", ConsumerPrefetchCount = ").Append(ConsumerPrefetchCount)
                .Append(", DiagnosticPayloadCorrelationId = ").Append(DiagnosticPayloadCorrelationId);
            return true;
        }
    }
}
