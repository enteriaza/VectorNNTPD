namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>
    /// Fail-closed placement, grant, or generation-fencing failure.
    /// </summary>
    /// <remarks>
    /// Callers must treat this as a write rejection. The exception text never includes a connection string.
    /// </remarks>
    public sealed class OverviewDbPlacementException : IOException
    {
        /// <summary>Creates a placement failure.</summary>
        /// <param name="message">Actionable failure description.</param>
        public OverviewDbPlacementException(string message)
            : base(message)
        {
        }

        /// <summary>Creates a placement failure with an inner cause.</summary>
        /// <param name="message">Actionable failure description.</param>
        /// <param name="innerException">Underlying MySQL or validation failure.</param>
        public OverviewDbPlacementException(string message, Exception innerException)
            : base(message, innerException)
        {
        }
    }
}
