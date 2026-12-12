namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Per-JBOD cold-storage fill policy: at most 80% of the mounted volume's filesystem capacity
    /// may be occupied by cold <c>.hsg</c> / migration temp / pending-delete files.
    /// </summary>
    public static class ColdJbodCapacityPolicy
    {
        /// <summary>Maximum permitted fill percent of filesystem total capacity.</summary>
        public const int MaxFillPercent = 80;

        /// <summary>
        /// Computes <c>floor(volumeCapacityBytes * 80 / 100)</c> using integer arithmetic.
        /// Returns 0 when <paramref name="volumeCapacityBytes"/> is not positive.
        /// </summary>
        public static long MaximumColdBytes(long volumeCapacityBytes)
        {
            if (volumeCapacityBytes <= 0)
            {
                return 0;
            }

            return volumeCapacityBytes / 100 * MaxFillPercent
                + volumeCapacityBytes % 100 * MaxFillPercent / 100;
        }

        /// <summary>
        /// Returns whether <paramref name="accountedColdBytes"/> plus <paramref name="additionalBytes"/>
        /// would exceed the 80% ceiling for <paramref name="volumeCapacityBytes"/>.
        /// </summary>
        public static bool WouldExceed(
            long volumeCapacityBytes,
            long accountedColdBytes,
            long additionalBytes)
        {
            if (additionalBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(additionalBytes));
            }

            if (accountedColdBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(accountedColdBytes));
            }

            var max = MaximumColdBytes(volumeCapacityBytes);
            if (max <= 0)
            {
                return true;
            }

            var remaining = max - accountedColdBytes;
            return remaining < additionalBytes;
        }
    }
}
