namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>Failure ingesting, recovering, or publishing a local OverviewDB partition.</summary>
    public sealed class OverviewStoreException : IOException
    {
        /// <summary>Creates a store failure.</summary>
        /// <param name="message">Actionable failure description.</param>
        public OverviewStoreException(string message)
            : base(message)
        {
        }

        /// <summary>Creates a store failure with an inner cause.</summary>
        /// <param name="message">Actionable failure description.</param>
        /// <param name="innerException">Underlying I/O, log, or contract failure.</param>
        public OverviewStoreException(string message, Exception innerException)
            : base(message, innerException)
        {
        }
    }
}
