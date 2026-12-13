using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Retention;

namespace VectorNNTPD.BackFillerService.Benchmarks.Support
{
    /// <summary>Constructs an in-process <see cref="ArticleRetentionAuthority"/> for retention allocation benches.</summary>
    internal static class RetentionAuthorityFactory
    {
        /// <summary>Builds authority with the given time provider and retained-byte ceiling.</summary>
        /// <param name="time">Clock used for TTL and sweep decisions.</param>
        /// <param name="maxBytes">Maximum retained payload bytes.</param>
        /// <returns>A disposable retention authority owned by the caller.</returns>
        internal static ArticleRetentionAuthority Create(TimeProvider time, int maxBytes)
        {
            return new(
                new BackFillerArticleRetentionRuntimeOptions(
                    maxBytes,
                    TimeSpan.FromSeconds(10),
                    TimeSpan.FromSeconds(1),
                    16,
                    TimeSpan.FromSeconds(10)),
                "backfiller.test",
                1190,
                time,
                NullLogger.Instance);
        }
    }
}
