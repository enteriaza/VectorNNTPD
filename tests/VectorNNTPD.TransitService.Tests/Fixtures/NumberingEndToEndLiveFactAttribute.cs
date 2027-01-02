using System.Runtime.CompilerServices;

namespace VectorNNTPD.TransitService.Tests.Fixtures;

/// <summary>
/// Live numbering path. Skips unless MySQL and the dedicated Redis endpoint are configured.
/// </summary>
public sealed class NumberingEndToEndLiveFactAttribute : FactAttribute
{
    public NumberingEndToEndLiveFactAttribute(
        [CallerFilePath] string? sourceFilePath = null,
        [CallerLineNumber] int sourceLineNumber = -1)
        : base(sourceFilePath, sourceLineNumber)
    {
        if (OverviewDbLiveMySql.TryGetConnectionString() is null)
        {
            Skip = OverviewDbLiveMySql.SkipReason;
            return;
        }

        if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("VECTORNNTP_REDIS_INTEGRATION")))
        {
            Skip = "Set VECTORNNTP_REDIS_INTEGRATION=198.18.0.70:6379 to run the live numbering end-to-end path.";
        }
    }
}
