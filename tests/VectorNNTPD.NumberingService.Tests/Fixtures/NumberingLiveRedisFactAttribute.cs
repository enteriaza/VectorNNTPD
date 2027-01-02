using System.Runtime.CompilerServices;

namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>
    /// Discovery-time skip unless <c>VECTORNNTP_REDIS_INTEGRATION</c> is set.
    /// When the variable is set, the test runs and must fail if Redis is unreachable.
    /// </summary>
    public sealed class NumberingLiveRedisFactAttribute : FactAttribute
    {
        /// <summary>Initializes the attribute and skips when the opt-in endpoint is absent.</summary>
        /// <param name="sourceFilePath">Caller file path supplied by xUnit.</param>
        /// <param name="sourceLineNumber">Caller line number supplied by xUnit.</param>
        public NumberingLiveRedisFactAttribute(
            [CallerFilePath] string? sourceFilePath = null,
            [CallerLineNumber] int sourceLineNumber = -1)
            : base(sourceFilePath, sourceLineNumber)
        {
            if (NumberingLiveRedis.TryGetOptions() is null)
            {
                Skip = NumberingLiveRedis.SkipReason;
            }
        }
    }
}
