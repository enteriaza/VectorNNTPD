using System.Diagnostics;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Optional, low-overhead ARTICLE write-path timing for local profiling harnesses.
    /// When <see cref="Enabled"/> is false, hot-path checks are a single volatile read.
    /// </summary>
    internal static class StorageArticleWriteDiagnostics
    {
        private static int _enabled;

        /// <summary>Experimental write strategy selected by profiling harnesses only.</summary>
        private static int _writeMode;

        /// <summary>Enables or disables sample collection.</summary>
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
        public static PhaseSnapshot EndWindow()
        {
            Enabled = false;
            return Accumulators.Snapshot();
        }

        /// <summary>Records one phase duration in stopwatch ticks.</summary>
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
            OpenRead = 0,
            Materialize = 1,
            GateWait = 2,
            GateHold = 3,
            HeaderCopy = 4,
            PayloadCopy = 5,
            TerminatorCopy = 6,
            Flush = 7,
            BuildStatus = 8,
            TotalHandle = 9,
        }

        /// <summary>Mutable accumulators shared across connections during a profiling window.</summary>
        public sealed class PhaseAccumulators
        {
            private readonly long[] _ticks = new long[10];
            private readonly long[] _counts = new long[10];
            private long _articles;
            private long _bytes;
            private long _allocatedAtStart;
            private long _gateWaitTicks;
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
            public void AddArticle(long payloadBytes)
            {
                Interlocked.Increment(ref _articles);
                Interlocked.Add(ref _bytes, payloadBytes);
            }

            /// <summary>Builds an immutable snapshot.</summary>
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
        public readonly record struct PhaseRow(
            Phase Phase,
            long Count,
            long TotalTicks,
            double AverageMs,
            double TotalMs);

        /// <summary>Window snapshot.</summary>
        public readonly record struct PhaseSnapshot(
            long Articles,
            long PayloadBytes,
            long AllocatedBytes,
            double GateWaitTotalMs,
            double GateHoldTotalMs,
            PhaseRow[] Phases);
    }
}
