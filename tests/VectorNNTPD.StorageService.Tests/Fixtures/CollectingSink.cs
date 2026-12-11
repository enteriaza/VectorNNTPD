using System.Collections.Concurrent;
using Serilog.Core;
using Serilog.Events;

namespace VectorNNTPD.StorageService.Tests.Fixtures
{
    /// <summary>Thread-safe in-memory Serilog sink for host logging assertions.</summary>
    internal sealed class CollectingSink : ILogEventSink
    {
        /// <summary>Events queued by host logging threads.</summary>
        private readonly ConcurrentQueue<LogEvent> _events = new();

        /// <summary>Snapshot of queued events at read time.</summary>
        internal IReadOnlyCollection<LogEvent> Events => _events.ToArray();

        /// <inheritdoc />
        public void Emit(LogEvent logEvent)
        {
            ArgumentNullException.ThrowIfNull(logEvent);
            _events.Enqueue(logEvent);
        }
    }
}
