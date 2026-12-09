using System.Runtime.CompilerServices;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Core;

namespace VectorNNTPD.BackFillerService.ArticleWork
{
    /// <summary>
    /// One-attempt settlement token bound to one channel generation and delivery tag.
    /// </summary>
    /// <remarks>
    /// Broker ACK, REJECT, Basic.Cancel, and the consume-channel dispose mark share one gate per wrapper.
    /// The attempt is claimed before the broker RPC so concurrent callers cannot double-settle, but a claimed
    /// attempt is not reported as <see cref="ArticleWorkSettlementStatus.Settled"/> unless the RPC completes.
    /// Failed or ambiguous RPCs abort the channel before releasing the settlement gate (Abort itself does not
    /// wait on that gate) and leave the delivery for redelivery.
    /// </remarks>
    internal sealed class ArticleWorkSettlementLease
    {
        /// <summary>
        /// One gate per consume-channel wrapper. A replacement wrapper owns a new RabbitMQ channel and therefore a new gate.
        /// The table drops the gate when the wrapper is collected. <see cref="SemaphoreSlim"/> here is unnamed, so it has no wait handle to dispose.
        /// </summary>
        private static readonly ConditionalWeakTable<IRabbitMqManualAckChannel, SettlementGate> SettlementGates = [];

        /// <summary>Original consumer channel. Settlement never moves to a replacement channel.</summary>
        private readonly IRabbitMqManualAckChannel _channel;

        /// <summary>Channel-scoped delivery tag passed to Basic.Ack or Basic.Reject.</summary>
        private readonly ulong _deliveryTag;

        /// <summary>Connection generation the channel must still report for the settlement to proceed.</summary>
        private readonly long _generation;

        /// <summary>
        /// One after this lease has claimed its only settlement attempt.
        /// Stays set when the broker RPC then fails or is ambiguous.
        /// </summary>
        private int _attemptClaimed;

        /// <summary>
        /// Initializes a new settlement lease.
        /// </summary>
        /// <param name="channel">Original consumer channel. Must not be a replacement channel.</param>
        /// <param name="deliveryTag">Channel-scoped delivery tag.</param>
        /// <param name="generation">Connection generation captured at admission.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="channel"/> is null.</exception>
        internal ArticleWorkSettlementLease(IRabbitMqManualAckChannel channel, ulong deliveryTag, long generation)
        {
            ArgumentNullException.ThrowIfNull(channel);
            _channel = channel;
            _deliveryTag = deliveryTag;
            _generation = generation;
        }

        /// <summary>
        /// Whether this lease has already consumed its one settlement attempt, including when the broker RPC then failed or was ambiguous.
        /// </summary>
        /// <remarks>
        /// This is attempt ownership, not confirmed broker settlement. Use <see cref="ArticleWorkSettlementResult"/> for the outcome.
        /// </remarks>
        internal bool IsAttemptClaimed => Volatile.Read(ref _attemptClaimed) == 1;

        /// <summary>
        /// Attempts ACK or REJECT on the original channel only and returns a structured result.
        /// </summary>
        /// <param name="disposition">Settlement plan.</param>
        /// <param name="channelStillCurrent">
        /// Live channel/generation validity predicate. Invoked exactly once per eligible attempt,
        /// only after this call has acquired the exclusive settlement gate and immediately before
        /// the one-attempt claim. Must not be pre-evaluated by the caller. A <see langword="false"/>
        /// result yields <see cref="ArticleWorkSettlementStatus.NotAttempted"/> without claiming or
        /// issuing ACK/REJECT. Exceptions from the predicate propagate; the lease remains unclaimed
        /// and no broker RPC is issued (never reported as <see cref="ArticleWorkSettlementStatus.Settled"/>).
        /// </param>
        /// <param name="logContext">Request/Message-ID/backbone correlation for diagnostics.</param>
        /// <param name="logger">Logger for failed/ambiguous settlement. Must not receive credentials or payloads.</param>
        /// <param name="cancellationToken">
        /// Observed after this call acquires the channel gate and before the lease is claimed.
        /// A cancelled token does not call the broker and does not claim the lease, so a later call can still settle once.
        /// Article Work passes <see cref="CancellationToken.None"/> because broker settlement is not cancelled with the handler.
        /// </param>
        /// <returns>Structured settlement outcome; never reports <see cref="ArticleWorkSettlementStatus.Settled"/> on RPC failure.</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="channelStillCurrent"/> or <paramref name="logger"/> is null.</exception>
        internal async Task<ArticleWorkSettlementResult> TrySettleAsync(
            ArticleWorkDisposition disposition,
            Func<bool> channelStillCurrent,
            ArticleWorkSettlementLogContext logContext,
            ILogger logger,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(channelStillCurrent);
            ArgumentNullException.ThrowIfNull(logger);

            Exception? failure = null;
            string operation = disposition.Acknowledge ? "ACK" : "REJECT";
            var gated = await ExclusiveAsync(
                    _channel,
                    async () =>
                    {
                        // Attempt ownership outranks channel eligibility so a post-abort retry is AlreadySettled,
                        // not NotAttempted, and never issues a second broker RPC.
                        if (Volatile.Read(ref _attemptClaimed) == 1)
                        {
                            return new ArticleWorkSettlementResult(ArticleWorkSettlementStatus.AlreadySettled, false);
                        }

                        if (cancellationToken.IsCancellationRequested)
                        {
                            return new ArticleWorkSettlementResult(ArticleWorkSettlementStatus.NotAttempted, false);
                        }

                        // M1: evaluate validity only after gate acquisition so a waiter cannot settle
                        // against a generation replaced while blocked. Predicate exceptions propagate.
                        if (!channelStillCurrent()
                            || _channel.Generation != _generation
                            || !_channel.IsOpen)
                        {
                            return new ArticleWorkSettlementResult(ArticleWorkSettlementStatus.NotAttempted, false);
                        }

                        if (Interlocked.Exchange(ref _attemptClaimed, 1) == 1)
                        {
                            return new ArticleWorkSettlementResult(ArticleWorkSettlementStatus.AlreadySettled, false);
                        }

                        try
                        {
                            if (disposition.Acknowledge)
                            {
                                await _channel.BasicAckAsync(_deliveryTag, CancellationToken.None).ConfigureAwait(false);
                            }
                            else
                            {
                                // basic.reject (not basic.nack): quorum x-delivery-count must increment on RMQ 4.3+.
                                await _channel.BasicRejectAsync(_deliveryTag, disposition.Requeue, CancellationToken.None)
                                    .ConfigureAwait(false);
                            }

                            return new ArticleWorkSettlementResult(ArticleWorkSettlementStatus.Settled, false);
                        }
                        // codeql[cs/catch-of-all-exceptions] Settlement must classify every non-fatal broker failure without retrying.
                        catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                        {
                            failure = ex;
                            var status = ClassifyBrokerFailure(ex);
                            // Abort before releasing the gate. Abort does not wait on this gate (H4/H5),
                            // so holding exclusivity cannot deadlock, and a queued waiter cannot ACK/REJECT
                            // on a channel that is about to be marked unsuitable.
                            var retiredInside = TryAbortChannelAfterUnconfirmedSettlement(status);
                            return new ArticleWorkSettlementResult(status, retiredInside);
                        }
                    })
                .ConfigureAwait(false);

            if (gated.Status is not (ArticleWorkSettlementStatus.Failed or ArticleWorkSettlementStatus.Ambiguous))
            {
                return gated;
            }

            ArticleWorkLogMessages.SettlementUnconfirmed(
                logger,
                failure,
                gated.Status.ToString(),
                operation,
                logContext.RequestId ?? string.Empty,
                logContext.MessageId ?? string.Empty,
                logContext.Backbone ?? string.Empty,
                _deliveryTag,
                _generation,
                gated.ChannelRetirementInitiated);
            return gated;
        }

        /// <summary>
        /// Runs <paramref name="action"/> with exclusive use of <paramref name="channel"/>'s settlement gate.
        /// </summary>
        /// <param name="channel">Consume-channel wrapper whose broker operations must not overlap settlement.</param>
        /// <param name="action">Channel operation, such as Basic.Cancel during retirement.</param>
        /// <returns>A task that completes when <paramref name="action"/> finishes and the gate is released.</returns>
        internal static Task RunExclusiveAsync(IRabbitMqManualAckChannel channel, Func<Task> action)
        {
            ArgumentNullException.ThrowIfNull(channel);
            ArgumentNullException.ThrowIfNull(action);
            return ExclusiveAsync(channel, async () =>
            {
                await action().ConfigureAwait(false);
                return true;
            });
        }

        /// <summary>
        /// Serializes <paramref name="action"/> with ACK, REJECT, and other exclusive operations on <paramref name="channel"/>.
        /// </summary>
        /// <typeparam name="T">Result of <paramref name="action"/>.</typeparam>
        /// <param name="channel">Consume-channel wrapper.</param>
        /// <param name="action">Operation that uses the underlying channel.</param>
        /// <returns>The result of <paramref name="action"/>.</returns>
        /// <remarks>
        /// The wait itself is not cancelled. Cancelling it would drop the waiter without deciding the delivery.
        /// The gate is released when <paramref name="action"/> completes or throws.
        /// </remarks>
        private static async Task<T> ExclusiveAsync<T>(IRabbitMqManualAckChannel channel, Func<Task<T>> action)
        {
            var gate = SettlementGates.GetValue(channel, static _ => new SettlementGate());
            Interlocked.Increment(ref gate.Waiters);
            try
            {
                await gate.Semaphore.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref gate.Waiters);
            }

            try
            {
                return await action().ConfigureAwait(false);
            }
            finally
            {
                gate.Semaphore.Release();
            }
        }

        /// <summary>
        /// Count of callers blocked on the per-channel settlement gate before they may use <paramref name="channel"/>.
        /// </summary>
        /// <param name="channel">Consume channel whose gate should be observed.</param>
        /// <returns>The waiter count, or zero when that channel has not settled yet.</returns>
        internal static int SettlementWaiters(IRabbitMqManualAckChannel channel)
        {
            ArgumentNullException.ThrowIfNull(channel);
            return SettlementGates.TryGetValue(channel, out var gate)
                ? Volatile.Read(ref gate.Waiters)
                : 0;
        }

        /// <summary>
        /// Returns whether <paramref name="channel"/> is the original lease channel at the captured generation.
        /// </summary>
        /// <param name="channel">Candidate channel.</param>
        /// <returns><see langword="true"/> when settlement may use this channel.</returns>
        internal bool IsOriginalChannel(IRabbitMqManualAckChannel? channel) =>
            channel is not null
            && ReferenceEquals(channel, _channel)
            && channel.Generation == _generation;

        /// <summary>
        /// Classifies a broker-call exception as definite non-delivery (<see cref="ArticleWorkSettlementStatus.Failed"/>)
        /// or unconfirmed (<see cref="ArticleWorkSettlementStatus.Ambiguous"/>).
        /// </summary>
        private static ArticleWorkSettlementStatus ClassifyBrokerFailure(Exception ex)
        {
            if (ex is ObjectDisposedException)
            {
                return ArticleWorkSettlementStatus.Failed;
            }

            if (ex is InvalidOperationException
                && ex.Message.Contains("not open", StringComparison.OrdinalIgnoreCase))
            {
                return ArticleWorkSettlementStatus.Failed;
            }

            // AlreadyClosedException and most I/O / protocol failures are treated as ambiguous:
            // the frame may already have been accepted by the broker.
            return ArticleWorkSettlementStatus.Ambiguous;
        }

        /// <summary>
        /// Aborts the lease channel after an unconfirmed settlement without awaiting the settlement gate.
        /// </summary>
        /// <param name="status">Failed or Ambiguous status used in the abort reason.</param>
        /// <returns><see langword="true"/> when abort was invoked without throwing.</returns>
        private bool TryAbortChannelAfterUnconfirmedSettlement(ArticleWorkSettlementStatus status)
        {
            try
            {
                _channel.Abort($"Article Work settlement {status}");
                return true;
            }
            // codeql[cs/catch-of-all-exceptions] Settlement diagnostics must continue even when abort throws.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                _ = ex;
                return false;
            }
        }

        /// <summary>Async mutex and waiter count for one consume channel.</summary>
        private sealed class SettlementGate
        {
            /// <summary>Settlements currently blocked before they may call the channel.</summary>
            internal int Waiters;

            /// <summary>Allows one ACK or REJECT on the channel.</summary>
            internal SemaphoreSlim Semaphore { get; } = new(1, 1);
        }
    }
}
