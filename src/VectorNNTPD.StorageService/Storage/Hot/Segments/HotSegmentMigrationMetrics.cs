using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Process-wide migration counters for diagnostics.</summary>
    /// <remarks>
    /// Each transition also records the matching Prometheus counter through the ambient
    /// <see cref="StoragePrometheusMetrics.Current"/> (a no-op until the exporter installs metrics). Prometheus
    /// migration gauges are not adjusted here; the exporter samples this type's absolute values.
    /// Metrics faults are swallowed so they cannot turn a completed migration into a failure path.
    /// </remarks>
    public sealed class HotSegmentMigrationMetrics
    {
        /// <summary>Backing store for <see cref="Succeeded"/>.</summary>
        private long _succeeded;
        /// <summary>Backing store for <see cref="Failed"/>.</summary>
        private long _failed;
        /// <summary>Backing store for <see cref="Retries"/>.</summary>
        private long _retries;
        /// <summary>Backing store for <see cref="BytesMigrated"/>.</summary>
        private long _bytesMigrated;
        /// <summary>Backing store for <see cref="BytesInFlight"/>.</summary>
        private long _bytesInFlight;
        /// <summary>Backing store for <see cref="ActiveMigrations"/>.</summary>
        private int _activeMigrations;
        /// <summary>Backing store for <see cref="HealthPauses"/>.</summary>
        private long _healthPauses;
        /// <summary>Backing store for <see cref="HealthAborts"/>.</summary>
        private long _healthAborts;
        /// <summary>Backing store for <see cref="CapacityPauses"/>.</summary>
        private long _capacityPauses;
        /// <summary>Backing store for <see cref="ColdEvictions"/>.</summary>
        private long _coldEvictions;

        /// <summary>Successful migrations.</summary>
        public long Succeeded => Interlocked.Read(ref _succeeded);

        /// <summary>Failed migration attempts.</summary>
        public long Failed => Interlocked.Read(ref _failed);

        /// <summary>Retry scheduling events.</summary>
        public long Retries => Interlocked.Read(ref _retries);

        /// <summary>Total bytes successfully migrated.</summary>
        public long BytesMigrated => Interlocked.Read(ref _bytesMigrated);

        /// <summary>Bytes currently being copied.</summary>
        public long BytesInFlight => Interlocked.Read(ref _bytesInFlight);

        /// <summary>Active migrations across all JBOD workers.</summary>
        public int ActiveMigrations => Volatile.Read(ref _activeMigrations);

        /// <summary>Times a worker skipped work because the destination was ineligible.</summary>
        public long HealthPauses => Interlocked.Read(ref _healthPauses);

        /// <summary>Times an in-flight migration was aborted for destination health.</summary>
        public long HealthAborts => Interlocked.Read(ref _healthAborts);

        /// <summary>Times a worker paused because cold capacity could not be reserved.</summary>
        public long CapacityPauses => Interlocked.Read(ref _capacityPauses);

        /// <summary>Cold segments evicted to free capacity for migration (coordinator-reported).</summary>
        public long ColdEvictions => Interlocked.Read(ref _coldEvictions);

        /// <summary>Records migration start: increments active count and in-flight bytes.</summary>
        /// <param name="bytes">Segment file length being copied.</param>
        internal void OnStart(long bytes)
        {
            Interlocked.Increment(ref _activeMigrations);
            Interlocked.Add(ref _bytesInFlight, bytes);
            TryPrometheus(static m => m.RecordMigrationStarted());
        }

        /// <summary>Records successful migration completion and releases in-flight bytes.</summary>
        /// <param name="bytes">Migrated byte length.</param>
        internal void OnSuccess(long bytes)
        {
            Interlocked.Increment(ref _succeeded);
            Interlocked.Add(ref _bytesMigrated, bytes);
            Interlocked.Add(ref _bytesInFlight, -bytes);
            Interlocked.Decrement(ref _activeMigrations);
            TryPrometheus(static (m, b) =>
            {
                m.RecordMigrationCompleted();
                m.RecordMigrationBytes(b);
            }, bytes);
        }

        /// <summary>Records a failed migration attempt and releases in-flight bytes.</summary>
        /// <param name="bytes">Bytes that were in flight.</param>
        internal void OnFailure(long bytes)
        {
            Interlocked.Increment(ref _failed);
            Interlocked.Add(ref _bytesInFlight, -bytes);
            Interlocked.Decrement(ref _activeMigrations);
            TryPrometheus(static m => m.RecordMigrationFailed());
        }

        /// <summary>Increments the retry counter.</summary>
        internal void OnRetry()
        {
            Interlocked.Increment(ref _retries);
            TryPrometheus(static m => m.RecordMigrationRetry());
        }

        /// <summary>Increments health-pause counter when destination is ineligible.</summary>
        internal void OnHealthPause()
        {
            Interlocked.Increment(ref _healthPauses);
            TryPrometheus(static m => m.RecordMigrationDeferred(StoragePrometheusOutcomes.MigrationDeferral.Health));
        }

        /// <summary>Increments health-abort counter when an in-flight copy is aborted.</summary>
        internal void OnHealthAbort() => Interlocked.Increment(ref _healthAborts);

        /// <summary>Increments capacity-pause counter when cold reservation fails.</summary>
        internal void OnCapacityPause()
        {
            Interlocked.Increment(ref _capacityPauses);
            TryPrometheus(static m => m.RecordMigrationDeferred(StoragePrometheusOutcomes.MigrationDeferral.Capacity));
        }

        /// <summary>Adds coordinator-reported cold eviction successes.</summary>
        /// <param name="count">Number of cold segments evicted.</param>
        internal void OnColdEvictions(int count)
        {
            if (count > 0)
            {
                Interlocked.Add(ref _coldEvictions, count);
                TryPrometheus(static (m, c) => m.RecordMigrationColdEvictions(c), count);
            }
        }

        private static void TryPrometheus(Action<IStoragePrometheusMetrics> action)
        {
            try
            {
                action(StoragePrometheusMetrics.Current);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryPrometheus<T>(Action<IStoragePrometheusMetrics, T> action, T arg)
        {
            try
            {
                action(StoragePrometheusMetrics.Current, arg);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }
    }
}
