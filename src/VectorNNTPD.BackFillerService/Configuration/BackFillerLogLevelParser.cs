using Serilog.Events;
using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.BackFillerService.Configuration
{
    /// <summary>BackFiller facade over Common <see cref="HostLogLevelParser"/>.</summary>
    internal static class BackFillerLogLevelParser
    {
        /// <inheritdoc cref="HostLogLevelParser.TryParse"/>
        internal static bool TryParse(string? text, out LogEventLevel level) =>
            HostLogLevelParser.TryParse(text, out level);

        /// <inheritdoc cref="HostLogLevelParser.ParseOrDefault"/>
        internal static LogEventLevel ParseOrDefault(string? text) =>
            HostLogLevelParser.ParseOrDefault(text);
    }
}
