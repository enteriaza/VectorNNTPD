using System.Runtime.CompilerServices;

namespace VectorNNTPD.OverviewDbService.Tests.Fixtures
{
    /// <summary>
    /// Live MySQL fact. Uses <c>VECTORNNTP_NNTPDB_INTEGRATION</c> or <c>ConnectionStrings__NntpDB</c>.
    /// </summary>
    public sealed class OverviewDbMySqlFactAttribute : FactAttribute
    {
        /// <summary>Skips when no dedicated MySQL connection string is configured.</summary>
        /// <param name="sourceFilePath">Caller file path supplied by the compiler.</param>
        /// <param name="sourceLineNumber">Caller line number supplied by the compiler.</param>
        public OverviewDbMySqlFactAttribute(
            [CallerFilePath] string? sourceFilePath = null,
            [CallerLineNumber] int sourceLineNumber = -1)
            : base(sourceFilePath, sourceLineNumber)
        {
            if (OverviewDbMySqlIntegration.TryGetConnectionString() is null)
            {
                Skip = OverviewDbMySqlIntegration.SkipReason;
            }
        }
    }
}
