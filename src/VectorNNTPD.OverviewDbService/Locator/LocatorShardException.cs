namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>Failure opening, recovering, writing, or confirming a local locator shard.</summary>
    public sealed class LocatorShardException : IOException
    {
        /// <summary>Creates a shard failure.</summary>
        /// <param name="message">Actionable failure description.</param>
        public LocatorShardException(string message)
            : base(message)
        {
        }

        /// <summary>Creates a shard failure with an inner cause.</summary>
        /// <param name="message">Actionable failure description.</param>
        /// <param name="innerException">Underlying I/O, lock, or contract failure.</param>
        public LocatorShardException(string message, Exception innerException)
            : base(message, innerException)
        {
        }
    }
}
