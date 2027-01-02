using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Hosting
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewDbProcessBoundaryTests
    {
        [Fact]
        public async Task FinishAsync_PreservesExitCode_WhenLoggerShutdownFails()
        {
            var exitCode = await OverviewDbProcessBoundary.FinishAsync(
                0,
                static () => throw new InvalidOperationException("flush failed"));
            Assert.Equal(0, exitCode);
        }

        [Fact]
        public void ObserveHostFailure_ReturnsFailureExitCode()
        {
            var exitCode = OverviewDbProcessBoundary.ObserveHostFailure(
                new InvalidOperationException("host failed"),
                static _ => { });
            Assert.Equal(OverviewDbProcessBoundary.FailureExitCode, exitCode);
        }
    }
}
