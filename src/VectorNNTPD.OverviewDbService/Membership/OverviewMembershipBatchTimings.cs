using System.Diagnostics;

namespace VectorNNTPD.OverviewDbService.Membership
{
    /// <summary>
    /// Optional process-local batch-publish timings used only by <c>--bench-d6-profile</c>.
    /// </summary>
    internal static class OverviewMembershipBatchTimings
    {
        private static long _ingestTicks;
        private static long _locatorTicks;
        private static long _locatorCatalogueTicks;
        private static long _locatorWriteTicks;
        private static long _locatorWriteAcquireTicks;
        private static long _locatorWriteValidateTicks;
        private static long _locatorWriteStoreTicks;
        private static long _locatorWriteConfirmTicks;
        private static long _fenceTicks;
        private static long _fenceReadTicks;
        private static long _fenceAcquireTicks;
        private static long _fenceConfirmTicks;
        private static int _batches;

        /// <summary>Clears accumulated timings.</summary>
        public static void Reset()
        {
            Interlocked.Exchange(ref _ingestTicks, 0);
            Interlocked.Exchange(ref _locatorTicks, 0);
            Interlocked.Exchange(ref _locatorCatalogueTicks, 0);
            Interlocked.Exchange(ref _locatorWriteTicks, 0);
            Interlocked.Exchange(ref _locatorWriteAcquireTicks, 0);
            Interlocked.Exchange(ref _locatorWriteValidateTicks, 0);
            Interlocked.Exchange(ref _locatorWriteStoreTicks, 0);
            Interlocked.Exchange(ref _locatorWriteConfirmTicks, 0);
            Interlocked.Exchange(ref _fenceTicks, 0);
            Interlocked.Exchange(ref _fenceReadTicks, 0);
            Interlocked.Exchange(ref _fenceAcquireTicks, 0);
            Interlocked.Exchange(ref _fenceConfirmTicks, 0);
            Interlocked.Exchange(ref _batches, 0);
        }

        /// <summary>Adds one ingest duration.</summary>
        public static void AddIngest(long started) =>
            Interlocked.Add(ref _ingestTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one locator-batch duration.</summary>
        public static void AddLocator(long started) =>
            Interlocked.Add(ref _locatorTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one live locator catalogue resolution duration.</summary>
        public static void AddLocatorCatalogue(long started) =>
            Interlocked.Add(ref _locatorCatalogueTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one local or remote locator write duration after catalogue resolution.</summary>
        public static void AddLocatorWrite(long started) =>
            Interlocked.Add(ref _locatorWriteTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one locator-shard fence acquisition duration.</summary>
        public static void AddLocatorWriteAcquire(long started) =>
            Interlocked.Add(ref _locatorWriteAcquireTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one pre-write locator authority validation duration.</summary>
        public static void AddLocatorWriteValidate(long started) =>
            Interlocked.Add(ref _locatorWriteValidateTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one locator-store durable upsert duration.</summary>
        public static void AddLocatorWriteStore(long started) =>
            Interlocked.Add(ref _locatorWriteStoreTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one post-write locator fence confirmation duration.</summary>
        public static void AddLocatorWriteConfirm(long started) =>
            Interlocked.Add(ref _locatorWriteConfirmTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one partition-fence reconfirm duration.</summary>
        public static void AddFence(long started) =>
            Interlocked.Add(ref _fenceTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one live partition-row read during fence reconfirm.</summary>
        public static void AddFenceRead(long started) =>
            Interlocked.Add(ref _fenceReadTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one append-fence acquisition during fence reconfirm.</summary>
        public static void AddFenceAcquire(long started) =>
            Interlocked.Add(ref _fenceAcquireTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Adds one append-fence confirmation during fence reconfirm.</summary>
        public static void AddFenceConfirm(long started) =>
            Interlocked.Add(ref _fenceConfirmTicks, Stopwatch.GetTimestamp() - started);

        /// <summary>Counts one completed ingest batch.</summary>
        public static void AddBatch() => Interlocked.Increment(ref _batches);

        /// <summary>Formats the accumulated batch timings.</summary>
        public static string Format()
        {
            var batches = Volatile.Read(ref _batches);
            return "batch-count=" + batches.ToString(System.Globalization.CultureInfo.InvariantCulture)
                + " ingest-ms=" + ToMs(_ingestTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " locator-ms=" + ToMs(_locatorTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " locator-catalogue-ms=" + ToMs(_locatorCatalogueTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " locator-write-ms=" + ToMs(_locatorWriteTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " locator-write-acquire-ms=" + ToMs(_locatorWriteAcquireTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " locator-write-validate-ms=" + ToMs(_locatorWriteValidateTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " locator-write-store-ms=" + ToMs(_locatorWriteStoreTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " locator-write-confirm-ms=" + ToMs(_locatorWriteConfirmTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " fence-ms=" + ToMs(_fenceTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " fence-read-ms=" + ToMs(_fenceReadTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " fence-acquire-ms=" + ToMs(_fenceAcquireTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture)
                + " fence-confirm-ms=" + ToMs(_fenceConfirmTicks).ToString("0.###", System.Globalization.CultureInfo.InvariantCulture);
        }

        private static double ToMs(long ticks) =>
            ticks * 1000d / Stopwatch.Frequency;
    }
}
