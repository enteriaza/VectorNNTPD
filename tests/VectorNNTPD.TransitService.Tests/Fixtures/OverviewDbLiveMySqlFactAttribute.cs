using System.Runtime.CompilerServices;

namespace VectorNNTPD.TransitService.Tests.Fixtures;

/// <summary>Runs a Transit OverviewDB live MySQL test when a catalogue connection string is configured.</summary>
public sealed class OverviewDbLiveMySqlFactAttribute : FactAttribute
{
    /// <summary>Initializes the attribute and skips when no catalogue connection string is configured.</summary>
    public OverviewDbLiveMySqlFactAttribute(
        [CallerFilePath] string? sourceFilePath = null,
        [CallerLineNumber] int sourceLineNumber = -1)
        : base(sourceFilePath, sourceLineNumber)
    {
        if (OverviewDbLiveMySql.TryGetConnectionString() is null)
        {
            Skip = OverviewDbLiveMySql.SkipReason;
        }
    }
}
