using RabbitMQ.Client;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>
    /// Producer-owned NMRB reply queue. NumberingService publishes results to the producer reply key
    /// and never declares, consumes, or deletes these queues.
    /// </summary>
    /// <remarks>
    /// Each instance declares one classic queue named <c>numbering.reply.{guid}</c> with
    /// <c>durable: false</c>, <c>exclusive: true</c>, and <c>autoDelete: false</c>, then binds it to
    /// <see cref="NumberingTopology.Exchange"/>. Exclusive ownership keeps a second connection from
    /// declaring, consuming, or deleting this queue. Auto-delete is not used because the test producer
    /// reads NMRB with <c>BasicGet</c> rather than a consumer, and auto-delete is not a reliable cleanup
    /// path in that case. Connection close is the broker-side cleanup path for unexpected process
    /// termination. Dispose deletes the queue while the declaring connection is still open, then closes
    /// the channel and connection. Cleanup failures are thrown so they remain observable.
    /// </remarks>
    internal sealed class NumberingProducerReplyQueue : IAsyncDisposable
    {
        /// <summary>Reply queue name prefix used by the test producer.</summary>
        internal const string NamePrefix = "numbering.reply.";

        /// <summary>Connection that declared the exclusive queue. Closing it is the broker cleanup path.</summary>
        private readonly IConnection _connection;

        /// <summary>Channel used for declare, bind, consume, and delete.</summary>
        private readonly IChannel _channel;

        /// <summary>1 after dispose has started.</summary>
        private int _disposed;

        /// <summary>Captures a declared exclusive reply queue. Callers use <see cref="DeclareAsync"/>.</summary>
        /// <param name="replyKey">Queue name and routing key.</param>
        /// <param name="connection">Declaring connection owned by this instance.</param>
        /// <param name="channel">Declaring channel owned by this instance.</param>
        private NumberingProducerReplyQueue(string replyKey, IConnection connection, IChannel channel)
        {
            ReplyKey = replyKey;
            _connection = connection;
            _channel = channel;
        }

        /// <summary>Queue name and NMRB routing key.</summary>
        internal string ReplyKey { get; }

        /// <summary>Open consumer channel bound to <see cref="ReplyKey"/>.</summary>
        internal IChannel Channel => _channel;

        /// <summary>
        /// Closes the declaring connection without an explicit queue delete.
        /// The broker then removes the exclusive queue.
        /// </summary>
        internal async Task CloseDeclaringConnectionAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            await _channel.DisposeAsync();
            await _connection.DisposeAsync();
        }

        /// <summary>Declares, binds, and returns an exclusive classic reply queue.</summary>
        /// <param name="endpoints">Live broker endpoints. Password is not logged.</param>
        /// <returns>A producer reply queue. The caller owns disposal.</returns>
        internal static async Task<NumberingProducerReplyQueue> DeclareAsync(NumberingLiveEndpoints endpoints)
        {
            ArgumentNullException.ThrowIfNull(endpoints);

            var replyKey = NamePrefix + Guid.NewGuid().ToString("N");
            var factory = new ConnectionFactory
            {
                HostName = endpoints.RabbitHost,
                Port = endpoints.RabbitPort,
                UserName = endpoints.Username,
                Password = endpoints.Password,
                VirtualHost = endpoints.VirtualHost,
                ClientProvidedName = "VectorNNTPD.NumberingService.Tests.reply:" + Environment.MachineName,
            };

            IConnection? connection = null;
            IChannel? channel = null;
            try
            {
                connection = await factory.CreateConnectionAsync();
                channel = await connection.CreateChannelAsync();
                await channel.QueueDeclareAsync(replyKey, durable: false, exclusive: true, autoDelete: false);
                await channel.QueueBindAsync(replyKey, NumberingTopology.Exchange, replyKey);
                var queue = new NumberingProducerReplyQueue(replyKey, connection, channel);
                connection = null;
                channel = null;
                return queue;
            }
            catch
            {
                if (channel is not null)
                {
                    await channel.DisposeAsync();
                }

                if (connection is not null)
                {
                    await connection.DisposeAsync();
                }

                throw;
            }
        }

        /// <summary>
        /// Returns whether the named queue currently exists, using the Management HTTP API.
        /// Exclusive queues cannot be inspected from another AMQP connection.
        /// </summary>
        /// <param name="endpoints">Live broker endpoints, including the Management base URL.</param>
        /// <param name="queueName">Queue name to probe.</param>
        /// <returns><see langword="true"/> when Management reports the queue.</returns>
        /// <exception cref="InvalidOperationException">Management URL is missing or the HTTP call failed.</exception>
        internal static async Task<bool> ExistsAsync(NumberingLiveEndpoints endpoints, string queueName)
        {
            ArgumentNullException.ThrowIfNull(endpoints);
            ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
            if (string.IsNullOrWhiteSpace(endpoints.ManagementBaseUrl))
            {
                throw new InvalidOperationException("RabbitMQ Management base URL is required to inspect exclusive reply queues.");
            }

            var vhost = Uri.EscapeDataString(endpoints.VirtualHost);
            var name = Uri.EscapeDataString(queueName);
            var url = endpoints.ManagementBaseUrl.TrimEnd('/') + "/api/queues/" + vhost + "/" + name;
            using var client = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
            var token = Convert.ToBase64String(System.Text.Encoding.ASCII.GetBytes(endpoints.Username + ":" + endpoints.Password));
            client.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Basic", token);
            using var response = await client.GetAsync(url);
            if (response.StatusCode == System.Net.HttpStatusCode.NotFound)
            {
                return false;
            }

            if (!response.IsSuccessStatusCode)
            {
                throw new InvalidOperationException("RabbitMQ Management queue probe failed with HTTP " + (int)response.StatusCode + ".");
            }

            return true;
        }

        /// <summary>
        /// Deletes the reply queue on the declaring channel, then closes the channel and connection.
        /// </summary>
        /// <returns>A task that completes when cleanup finishes or the cleanup failure is thrown.</returns>
        /// <exception cref="Exception">Queue delete or connection close failed. The exception is not swallowed.</exception>
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            Exception? cleanupFailure = null;
            try
            {
                if (_channel.IsOpen)
                {
                    await _channel.QueueDeleteAsync(ReplyKey);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                cleanupFailure = new InvalidOperationException(
                    "Producer reply queue delete failed for " + ReplyKey + ".",
                    ex);
            }

            try
            {
                await _channel.DisposeAsync();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                cleanupFailure ??= ex;
            }

            try
            {
                await _connection.DisposeAsync();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                cleanupFailure ??= ex;
            }

            if (cleanupFailure is not null)
            {
                throw cleanupFailure;
            }
        }
    }
}
