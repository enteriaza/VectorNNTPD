namespace VectorNNTPD.BackFillerService.Logging
{
    /// <summary>BackFiller process logging switches. Delegates to Common <see cref="VectorNNTPD.Common.Logging.HostLoggingCommandLine"/>.</summary>
    /// <param name="Console">When <see langword="true"/>, the host logger includes the Serilog console sink.</param>
    /// <param name="EnrichFromLogContext">When <see langword="true"/>, enables ambient context enrichment and <c>{SourceContext}</c> rendering.</param>
    internal readonly record struct BackFillerLoggingCommandLine(bool Console, bool EnrichFromLogContext)
    {
        /// <summary>Reads logging switches from <paramref name="args"/> without changing other arguments.</summary>
        internal static BackFillerLoggingCommandLine FromArguments(IReadOnlyList<string>? args)
        {
            var host = VectorNNTPD.Common.Logging.HostLoggingCommandLine.FromArguments(args);
            return new BackFillerLoggingCommandLine(host.Console, host.EnrichFromLogContext);
        }

        /// <summary>Converts to the shared host command-line value.</summary>
        internal VectorNNTPD.Common.Logging.HostLoggingCommandLine ToHost() => new(Console, EnrichFromLogContext);
    }
}
