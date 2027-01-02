namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>Durable result of one local membership-reference upsert.</summary>
    public enum LocatorUpsertStatus
    {
        /// <summary>A new membership reference was appended and flushed.</summary>
        Inserted = 1,

        /// <summary>The identical reference was already durable. No second logical membership was created.</summary>
        AlreadyPresent = 2,
    }
}
