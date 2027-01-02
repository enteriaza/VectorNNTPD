namespace VectorNNTPD.OverviewDbService.Log
{
    /// <summary>Failure opening, recovering, or writing the append log.</summary>
    public sealed class AppendLogException : IOException
    {
        /// <summary>Creates a log failure.</summary>
        /// <param name="message">Actionable failure description.</param>
        public AppendLogException(string message)
            : base(message)
        {
        }

        /// <summary>Creates a log failure with an inner cause.</summary>
        /// <param name="message">Actionable failure description.</param>
        /// <param name="innerException">Underlying I/O or flush failure.</param>
        public AppendLogException(string message, Exception innerException)
            : base(message, innerException)
        {
        }
    }
}
