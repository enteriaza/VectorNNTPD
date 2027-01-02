using VectorNNTPD.NumberingService.Configuration;

namespace VectorNNTPD.NumberingService.Tests.Configuration
{
    /// <summary>Validates required numbering option limits that have no CLR defaults.</summary>
    public sealed class NumberingOptionsValidatorTests
    {
        /// <summary>
        /// Default <see cref="NumberingOptions"/> fail because confirm timeout, tombstone limit,
        /// and NMIB/NMOB/NMCB body maxima are required.
        /// </summary>
        [Fact]
        public void MissingRequiredLimits_FailValidation()
        {
            var result = new NumberingOptionsValidator().Validate(null, new NumberingOptions());
            Assert.True(result.Failed);
            Assert.Contains(result.Failures!, static failure => failure.Contains("PublishConfirmTimeout", StringComparison.Ordinal));
            Assert.Contains(result.Failures!, static failure => failure.Contains("PublicationTombstoneLimit", StringComparison.Ordinal));
            Assert.Contains(result.Failures!, static failure => failure.Contains("batch body maxima", StringComparison.OrdinalIgnoreCase));
        }

        /// <summary>
        /// The operational values 5,000 ms confirm timeout, tombstone limit 256, and 2 MiB body
        /// maxima pass validation together with the remaining default numbering settings.
        /// </summary>
        [Fact]
        public void ApprovedLimits_PassValidation()
        {
            var options = new NumberingOptions
            {
                PublishConfirmTimeout = TimeSpan.FromMilliseconds(5000),
                PublicationTombstoneLimit = 256,
                MaxNmibBodyBytes = 2_097_152,
                MaxNmobBodyBytes = 2_097_152,
                MaxNmcbBodyBytes = 2_097_152,
            };
            var result = new NumberingOptionsValidator().Validate(null, options);
            Assert.True(result.Succeeded);
        }

        /// <summary>Bloom memory, false-positive rate, and cleanup batch size are validated at startup.</summary>
        [Fact]
        public void InvalidMembershipSettings_FailValidation()
        {
            var options = new NumberingOptions
            {
                PublishConfirmTimeout = TimeSpan.FromMilliseconds(5000),
                PublicationTombstoneLimit = 256,
                MaxNmibBodyBytes = 2_097_152,
                MaxNmobBodyBytes = 2_097_152,
                MaxNmcbBodyBytes = 2_097_152,
                BloomFilterMemoryBytes = 4,
                BloomFilterFalsePositiveRate = 1,
                MembershipCleanupBatchSize = 0,
            };
            var result = new NumberingOptionsValidator().Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains(result.Failures!, static failure => failure.Contains("BloomFilterMemoryBytes", StringComparison.Ordinal));
            Assert.Contains(result.Failures!, static failure => failure.Contains("BloomFilterFalsePositiveRate", StringComparison.Ordinal));
            Assert.Contains(result.Failures!, static failure => failure.Contains("MembershipCleanupBatchSize", StringComparison.Ordinal));
        }

        /// <summary>A finite membership retention window fails closed because catalogue replay is unbounded.</summary>
        [Fact]
        public void FiniteIdentityRetention_FailsValidation()
        {
            var options = new NumberingOptions
            {
                PublishConfirmTimeout = TimeSpan.FromMilliseconds(5000),
                PublicationTombstoneLimit = 256,
                MaxNmibBodyBytes = 2_097_152,
                MaxNmobBodyBytes = 2_097_152,
                MaxNmcbBodyBytes = 2_097_152,
                IdentityRetention = TimeSpan.FromHours(24),
            };
            var result = new NumberingOptionsValidator().Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains(result.Failures!, static failure => failure.Contains("IdentityRetention", StringComparison.Ordinal));
        }
    }
}
