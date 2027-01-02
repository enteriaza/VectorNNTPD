using System.Runtime.CompilerServices;

namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>
    /// Discovery-time skip unless live MySQL and RabbitMQ endpoints can be resolved.
    /// When the endpoints resolve, the test runs and must fail if the broker or database is unreachable.
    /// </summary>
    public sealed class NumberingLiveRabbitMqFactAttribute : FactAttribute
    {
        /// <summary>Initializes the attribute and skips when live numbering endpoints are absent.</summary>
        /// <param name="sourceFilePath">Caller file path supplied by xUnit.</param>
        /// <param name="sourceLineNumber">Caller line number supplied by xUnit.</param>
        public NumberingLiveRabbitMqFactAttribute(
            [CallerFilePath] string? sourceFilePath = null,
            [CallerLineNumber] int sourceLineNumber = -1)
            : base(sourceFilePath, sourceLineNumber)
        {
            if (!NumberingLiveRabbitMq.IsEnabled())
            {
                Skip = NumberingLiveRabbitMq.SkipReason;
            }
        }
    }
}
