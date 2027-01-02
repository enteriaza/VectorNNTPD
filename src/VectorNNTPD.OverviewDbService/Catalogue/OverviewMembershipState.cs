namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>Observable publication state of one newsgroup membership.</summary>
    public enum OverviewMembershipState
    {
        /// <summary>The membership was resolved but not durably appended.</summary>
        Pending = 0,

        /// <summary>The membership was already present and kept its original article number.</summary>
        AlreadyPresent = 1,

        /// <summary>The membership was appended and numbered in this publication attempt.</summary>
        Durable = 2,

        /// <summary>The membership could not be published. Retry remains valid.</summary>
        Failed = 3,
    }
}
