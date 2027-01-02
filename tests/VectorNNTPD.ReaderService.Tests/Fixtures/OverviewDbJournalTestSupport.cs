namespace VectorNNTPD.ReaderService.Tests.Fixtures;

/// <summary>Creates an isolated OverviewDB publisher journal directory for one test writer.</summary>
internal static class OverviewDbJournalTestSupport
{
    /// <summary>Returns a unique temporary journal directory.</summary>
    public static string CreateDirectory()
    {
        var path = Path.Combine(
            Path.GetTempPath(),
            "vectornntp-reader-overviewdb-journal",
            Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(path);
        return path;
    }
}
