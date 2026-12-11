namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Process-wide migration counters for diagnostics.</summary>
    public sealed class HotSegmentMigrationMetrics
    {
        private long _succeeded;
        private long _failed;
        private long _retries;
        private long _bytesMigrated;
        private long _bytesInFlight;
        private int _activeMigrations;
        private long _healthPauses;
        private long _healthAborts;
        private long _capacityPauses;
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

        internal void OnStart(long bytes)
        {
            Interlocked.Increment(ref _activeMigrations);
            Interlocked.Add(ref _bytesInFlight, bytes);
        }

        internal void OnSuccess(long bytes)
        {
            Interlocked.Increment(ref _succeeded);
            Interlocked.Add(ref _bytesMigrated, bytes);
            Interlocked.Add(ref _bytesInFlight, -bytes);
            Interlocked.Decrement(ref _activeMigrations);
        }

        internal void OnFailure(long bytes)
        {
            Interlocked.Increment(ref _failed);
            Interlocked.Add(ref _bytesInFlight, -bytes);
            Interlocked.Decrement(ref _activeMigrations);
        }

        internal void OnRetry() => Interlocked.Increment(ref _retries);

        internal void OnHealthPause() => Interlocked.Increment(ref _healthPauses);

        internal void OnHealthAbort() => Interlocked.Increment(ref _healthAborts);

        internal void OnCapacityPause() => Interlocked.Increment(ref _capacityPauses);

        internal void OnColdEvictions(int count)
        {
            if (count > 0)
            {
                Interlocked.Add(ref _coldEvictions, count);
            }
        }
    }
}
