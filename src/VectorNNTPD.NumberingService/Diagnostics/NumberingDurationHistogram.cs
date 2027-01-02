using System.Diagnostics;

namespace VectorNNTPD.NumberingService.Diagnostics
{
    /// <summary>
    /// Lock-free duration histogram used on allocation and publication paths.
    /// Observations use interlocked bucket increments and are exported from a background sample.
    /// </summary>
    internal sealed class NumberingDurationHistogram
    {
        /// <summary>Exclusive upper bounds in seconds. The final implicit bucket is <c>+Inf</c>.</summary>
        internal static readonly double[] DefaultUpperBoundsSeconds =
        [
            0.0005,
            0.001,
            0.0025,
            0.005,
            0.01,
            0.025,
            0.05,
            0.1,
            0.25,
            0.5,
            1,
            2.5,
            5,
            10,
        ];

        /// <summary>Exclusive observation counts, including the <c>+Inf</c> bucket.</summary>
        private readonly long[] _exclusiveCounts = new long[DefaultUpperBoundsSeconds.Length + 1];

        /// <summary>Total observations.</summary>
        private long _count;

        /// <summary>Accumulated stopwatch ticks.</summary>
        private long _sumTicks;

        /// <summary>Records one duration in seconds.</summary>
        /// <param name="seconds">Non-negative duration. Negative values are treated as zero.</param>
        internal void ObserveSeconds(double seconds)
        {
            if (seconds < 0 || double.IsNaN(seconds) || double.IsInfinity(seconds))
            {
                seconds = 0;
            }

            ObserveTicks((long)Math.Round(seconds * Stopwatch.Frequency));
        }

        /// <summary>Records one duration in stopwatch ticks.</summary>
        /// <param name="ticks">Non-negative stopwatch ticks. Negative values are treated as zero.</param>
        internal void ObserveTicks(long ticks)
        {
            if (ticks < 0)
            {
                ticks = 0;
            }

            var seconds = ticks / (double)Stopwatch.Frequency;
            var index = _exclusiveCounts.Length - 1;
            for (var i = 0; i < DefaultUpperBoundsSeconds.Length; i++)
            {
                if (seconds <= DefaultUpperBoundsSeconds[i])
                {
                    index = i;
                    break;
                }
            }

            Interlocked.Increment(ref _exclusiveCounts[index]);
            Interlocked.Increment(ref _count);
            Interlocked.Add(ref _sumTicks, ticks);
        }

        /// <summary>Copies the current exclusive bucket counts, observation count, and tick sum.</summary>
        /// <returns>A snapshot that may race with concurrent observations by at most the in-flight increments.</returns>
        internal NumberingDurationHistogramSnapshot Snapshot()
        {
            var exclusive = new long[_exclusiveCounts.Length];
            for (var i = 0; i < exclusive.Length; i++)
            {
                exclusive[i] = Interlocked.Read(ref _exclusiveCounts[i]);
            }

            return new NumberingDurationHistogramSnapshot(
                exclusive,
                Interlocked.Read(ref _count),
                Interlocked.Read(ref _sumTicks));
        }
    }

    /// <summary>Immutable exclusive-bucket snapshot of a <see cref="NumberingDurationHistogram"/>.</summary>
    /// <param name="ExclusiveCounts">Exclusive counts, including the final <c>+Inf</c> bucket.</param>
    /// <param name="Count">Total observations.</param>
    /// <param name="SumTicks">Accumulated stopwatch ticks.</param>
    internal readonly record struct NumberingDurationHistogramSnapshot(long[] ExclusiveCounts, long Count, long SumTicks)
    {
        /// <summary>Gets the accumulated duration in seconds.</summary>
        internal double SumSeconds => SumTicks / (double)Stopwatch.Frequency;

        /// <summary>Estimates a quantile from exclusive buckets. Returns 0 when no observations exist.</summary>
        /// <param name="quantile">Quantile in the range 0..1.</param>
        /// <returns>The upper bound of the bucket that first reaches <paramref name="quantile"/>, or 10 seconds for <c>+Inf</c>.</returns>
        internal double EstimateQuantile(double quantile)
        {
            if (Count <= 0)
            {
                return 0;
            }

            var target = Math.Max(1, (long)Math.Ceiling(Math.Clamp(quantile, 0, 1) * Count));
            long cumulative = 0;
            for (var i = 0; i < ExclusiveCounts.Length; i++)
            {
                cumulative += ExclusiveCounts[i];
                if (cumulative >= target)
                {
                    return i < NumberingDurationHistogram.DefaultUpperBoundsSeconds.Length
                        ? NumberingDurationHistogram.DefaultUpperBoundsSeconds[i]
                        : NumberingDurationHistogram.DefaultUpperBoundsSeconds[^1];
                }
            }

            return NumberingDurationHistogram.DefaultUpperBoundsSeconds[^1];
        }
    }
}
