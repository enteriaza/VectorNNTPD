namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>
    /// Article octet representation stored in hot memory and segment records.
    /// </summary>
    public enum HotArticlePayloadFormat
    {
        /// <summary>
        /// NNTP TAKETHIS / STREAM wire payload: dot-stuffed article octets with the terminating
        /// <c>.\r\n</c> framing marker omitted. Transit supplies already-stuffed wire; Storage does
        /// not destuff, restuff, or parse headers.
        /// </summary>
        NntpWireStuffedV1 = 1,
    }
}
