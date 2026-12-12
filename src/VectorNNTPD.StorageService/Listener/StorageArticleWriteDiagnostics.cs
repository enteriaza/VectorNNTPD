using System.Diagnostics;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Optional, low-overhead ARTICLE write-path timing for local profiling harnesses.
    /// When <see cref="Enabled"/> is false, hot-path checks are a single volatile read.
    /// </summary>
    internal static class StorageArticleWriteDiagnostics
    {
        /// <summary>Non-zero when phase sampling is enabled for the current window.</summary>
        private static int _enabled;

        /// <summary>Experimental write strategy selected by profiling harnesses only.</summary>
        private static int _writeMode;

        /// <summary>Enables or disables sample collection.</summary>
        /// <value><see langword="true"/> while a profiling window is active.</value>
        public static bool Enabled
        {
            get => Volatile.Read(ref _enabled) != 0;
            set => Volatile.Write(ref _enabled, value ? 1 : 0);
        }

        /// <summary>
        /// 0 = production baseline (MemoryStream materialise then gated write);
        /// 1 = ArrayPool materialise then gated write;
        /// 2 = stream payload under the write gate (diagnostic only).
        /// </summary>
        /// <value>Write strategy mode consumed by <see cref="StorageNntpResponseWriter.WriteArticleAsync"/>.</value>
        public static int WriteMode
        {
            get => Volatile.Read(ref _writeMode);
            set => Volatile.Write(ref _writeMode, value);
        }

        /// <summary>Accumulators for the current enabled profiling window.</summary>
        public static readonly PhaseAccumulators Accumulators = new();

        /// <summary>Resets accumulators and enables collection.</summary>
        public static void BeginWindow()
        {
            Accumulators.Reset();
            Enabled = true;
        }

        /// <summary>Disables collection and returns a snapshot.</summary>
        /// <returns>Immutable aggregates for the closed window.</returns>
        public static PhaseSnapshot EndWindow()
        {
            Enabled = false;
            return Accumulators.Snapshot();
        }

        /// <summary>Records one phase duration in stopwatch ticks.</summary>
        /// <param name="phase">ARTICLE write-path phase.</param>
        /// <param name="elapsedTicks">Stopwatch ticks for the sample.</param>
        public static void Record(Phase phase, long elapsedTicks)
        {
            if (!Enabled)
            {
                return;
            }

            Accumulators.Add(phase, elapsedTicks);
        }

        /// <summary>ARTICLE write-path phases.</summary>
        public enum Phase
        {
            /// <summary><see cref="IHotArticleStore.OpenReadAsync"/> duration.</summary>
            OpenRead = 0,

            /// <summary>Payload materialisation before (or under) the response-writer gate.</summary>
            Materialize = 1,

            /// <summary>Time waiting to acquire the shared response-writer gate.</summary>
            GateWait = 2,

            /// <summary>Time holding the gate while framing and flushing ARTICLE octets.</summary>
            GateHold = 3,

            /// <summary>Copy of the <c>220</c> status line into the output pipe.</summary>
            HeaderCopy = 4,

            /// <summary>Copy of stuffed article body octets into the output pipe.</summary>
            PayloadCopy = 5,

            /// <summary>Copy of the multiline <c>.\r\n</c> terminator.</summary>
            TerminatorCopy = 6,

            /// <summary>Output pipe flush after framed ARTICLE octets.</summary>
            Flush = 7,

            /// <summary>Construction of the ARTICLE status line.</summary>
            BuildStatus = 8,

            /// <summary>End-to-end <c>HandleArticleAsync</c> duration.</summary>
            TotalHandle = 9,
        }

        /// <summary>Mutable accumulators shared across connections during a profiling window.</summary>
        public sealed class PhaseAccumulators
        {
            /// <summary>Per-phase stopwatch tick totals.</summary>
            private readonly long[] _ticks = new long[10];

            /// <summary>Per-phase sample counts.</summary>
            private readonly long[] _counts = new long[10];

            /// <summary>Completed ARTICLE count in the window.</summary>
            private long _articles;

            /// <summary>Sum of ARTICLE payload bytes in the window.</summary>
            private long _bytes;

            /// <summary><see cref="GC.GetTotalAllocatedBytes"/> baseline captured at <see cref="Reset"/>.</summary>
            private long _allocatedAtStart;

            /// <summary>Aggregate gate-wait stopwatch ticks.</summary>
            private long _gateWaitTicks;

            /// <summary>Aggregate gate-hold stopwatch ticks.</summary>
            private long _gateHoldTicks;

            /// <summary>Captures allocated-bytes baseline for the window.</summary>
            public void Reset()
            {
                Array.Clear(_ticks);
                Array.Clear(_counts);
                Volatile.Write(ref _articles, 0);
                Volatile.Write(ref _bytes, 0);
                Volatile.Write(ref _gateWaitTicks, 0);
                Volatile.Write(ref _gateHoldTicks, 0);
                _allocatedAtStart = GC.GetTotalAllocatedBytes(precise: true);
            }

            /// <summary>Adds one phase sample.</summary>
            /// <param name="phase">Phase that completed.</param>
            /// <param name="elapsedTicks">Stopwatch ticks for the sample.</param>
            public void Add(Phase phase, long elapsedTicks)
            {
                var i = (int)phase;
                Interlocked.Add(ref _ticks[i], elapsedTicks);
                Interlocked.Increment(ref _counts[i]);
                if (phase == Phase.GateWait)
                {
                    Interlocked.Add(ref _gateWaitTicks, elapsedTicks);
                }
                else if (phase == Phase.GateHold)
                {
                    Interlocked.Add(ref _gateHoldTicks, elapsedTicks);
                }
            }

            /// <summary>Records a completed ARTICLE payload size.</summary>
            /// <param name="payloadBytes">Stuffed body octet count written for the article.</param>
            public void AddArticle(long payloadBytes)
            {
                Interlocked.Increment(ref _articles);
                Interlocked.Add(ref _bytes, payloadBytes);
            }

            /// <summary>Builds an immutable snapshot.</summary>
            /// <returns>Window aggregates including per-phase rows.</returns>
            public PhaseSnapshot Snapshot()
            {
                var allocated = Math.Max(0, GC.GetTotalAllocatedBytes(precise: true) - _allocatedAtStart);
                var phases = new PhaseRow[10];
                for (var i = 0; i < phases.Length; i++)
                {
                    var count = Volatile.Read(ref _counts[i]);
                    var ticks = Volatile.Read(ref _ticks[i]);
                    phases[i] = new PhaseRow(
                        (Phase)i,
                        count,
                        ticks,
                        count == 0 ? 0 : ticks / (double)Stopwatch.Frequency * 1000.0 / count,
                        ticks / (double)Stopwatch.Frequency * 1000.0);
                }

                return new PhaseSnapshot(
                    Volatile.Read(ref _articles),
                    Volatile.Read(ref _bytes),
                    allocated,
                    Volatile.Read(ref _gateWaitTicks) / (double)Stopwatch.Frequency * 1000.0,
                    Volatile.Read(ref _gateHoldTicks) / (double)Stopwatch.Frequency * 1000.0,
                    phases);
            }
        }

        /// <summary>One phase aggregate.</summary>
        /// <param name="Phase">ARTICLE write-path phase.</param>
        /// <param name="Count">Number of samples.</param>
        /// <param name="TotalTicks">Sum of stopwatch ticks.</param>
        /// <param name="AverageMs">Mean sample duration in milliseconds.</param>
        /// <param name="TotalMs">Total sample duration in milliseconds.</param>
        public readonly record struct PhaseRow(
            Phase Phase,
            long Count,
            long TotalTicks,
            double AverageMs,
            double TotalMs);

        /// <summary>Window snapshot.</summary>
        /// <param name="Articles">Completed ARTICLE count.</param>
        /// <param name="PayloadBytes">Sum of stuffed payload bytes.</param>
        /// <param name="AllocatedBytes">Approximate allocated bytes since window start.</param>
        /// <param name="GateWaitTotalMs">Total gate-wait time in milliseconds.</param>
        /// <param name="GateHoldTotalMs">Total gate-hold time in milliseconds.</param>
        /// <param name="Phases">Per-phase rows indexed by <see cref="Phase"/>.</param>
        public readonly record struct PhaseSnapshot(
            long Articles,
            long PayloadBytes,
            long AllocatedBytes,
            double GateWaitTotalMs,
            double GateHoldTotalMs,
            PhaseRow[] Phases);
    }
}
