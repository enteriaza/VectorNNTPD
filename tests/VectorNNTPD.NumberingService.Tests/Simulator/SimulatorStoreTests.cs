using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Simulator;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Simulator
{
    /// <summary>Durable simulated membership, outbox, identity, and snapshot contracts.</summary>
    public sealed class SimulatorStoreTests
    {
        /// <summary>
        /// An inline commit persists membership and the callback outbox together, including after reopen.
        /// </summary>
        [Fact]
        public void Commit_PersistsMembershipAndCallbackOutboxTogether()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            using (var store = new SimulatorStore(directory))
            {
                var callback = store.Commit(CreateNmob(1, 1, 1, "<sim@example.test>"));
                Assert.Equal(NmcbEventKind.Committed, callback.EventKind);
                Assert.Single(store.LoadPending());
            }

            using var reopened = new SimulatorStore(directory);
            Assert.Single(reopened.LoadPending());
        }

        /// <summary>
        /// Batched commits persist membership and callback outbox together and survive reopen.
        /// </summary>
        [Fact]
        public async Task BatchedCommit_PersistsMembershipAndCallbackOutboxTogether()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            using (var store = new SimulatorStore(directory))
            {
                store.StartBatching(32, 2);
                var first = store.CommitAsync(CreateNmob(1, 1, 1, "<sim-a@example.test>"));
                var second = store.CommitAsync(CreateNmob(1, 2, 2, "<sim-b@example.test>"));
                Assert.Equal(NmcbEventKind.Committed, (await first).EventKind);
                Assert.Equal(NmcbEventKind.Committed, (await second).EventKind);
                Assert.Equal(2, store.LoadPending().Count);
            }

            using var reopened = new SimulatorStore(directory);
            Assert.Equal(2, reopened.LoadPending().Count);
        }

        /// <summary>
        /// A second commit of the same identity keeps the originally stored article number.
        /// </summary>
        [Fact]
        public void DuplicateIdentity_KeepsTheOriginalStoredNumber()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            using var store = new SimulatorStore(directory);
            var first = store.Commit(CreateNmob(1, 1, 1, "<sim@example.test>"));
            var second = store.Commit(CreateNmob(1, 2, 9, "<sim@example.test>"));
            Assert.Equal(NmcbEventKind.Committed, first.EventKind);
            Assert.Equal(NmcbEventKind.DuplicateIdentity, second.EventKind);
            Assert.Equal(1UL, second.ArticleNumber);
        }

        /// <summary>
        /// An empty-group snapshot reports availability version 0 and available high 0;
        /// the first commit then reports version 1 and available high 1.
        /// </summary>
        [Fact]
        public void EmptyGroupSnapshot_ReportsStoredAvailabilityVersion()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            using var store = new SimulatorStore(directory);
            var groupHash = new byte[32];
            NumberingIdentity.HashGroup("alt.test"u8, groupHash);
            store.EnqueueSnapshot(groupHash, "alt.test"u8.ToArray());
            Assert.True(NmcbCodec.TryDecode(store.LoadPending()[0].Payload, 2_097_152, out var snapshot, out var error), error);
            Assert.NotNull(snapshot);
            Assert.Equal(NmcbEventKind.GroupSnapshot, snapshot.Records[0].EventKind);
            Assert.Equal(0UL, snapshot.Records[0].AvailabilityVersion);
            Assert.Equal(0UL, snapshot.Records[0].AvailableHigh);

            var committed = store.Commit(CreateNmob(1, 1, 1, "<sim-empty@example.test>"));
            Assert.Equal(NmcbEventKind.Committed, committed.EventKind);
            Assert.Equal(1UL, committed.AvailabilityVersion);
            Assert.Equal(1UL, committed.AvailableHigh);
        }

        /// <summary>
        /// An occupied article number with a different Message-ID is rejected as stale.
        /// </summary>
        [Fact]
        public void OccupiedNumberWithDifferentIdentity_FailsClosed()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            using var store = new SimulatorStore(directory);
            store.Commit(CreateNmob(1, 1, 1, "<first@example.test>"));
            var second = store.Commit(CreateNmob(1, 2, 1, "<second@example.test>"));
            Assert.Equal(NmcbEventKind.RejectedStale, second.EventKind);
        }

        /// <summary>Builds one NMOB record for <c>alt.test</c>.</summary>
        /// <param name="owner">Owner generation.</param>
        /// <param name="generation">Allocation generation.</param>
        /// <param name="article">Article number.</param>
        /// <param name="messageId">ASCII Message-ID including brackets.</param>
        /// <returns>A populated NMOB record.</returns>
        private static NmobRecord CreateNmob(ulong owner, ulong generation, ulong article, string messageId)
        {
            var payload = NumberingTestSupport.EncodeOverview(messageId, generation, "alt.test");
            var groupHash = new byte[32];
            var messageHash = new byte[32];
            NumberingIdentity.HashGroup("alt.test"u8, groupHash);
            NumberingIdentity.HashMessageId(System.Text.Encoding.ASCII.GetBytes(messageId), messageHash);
            return new NmobRecord
            {
                OwnerGeneration = owner,
                AllocationGeneration = generation,
                ArticleNumber = article,
                GroupHash = groupHash,
                MessageIdHash = messageHash,
                GroupOctets = "alt.test"u8.ToArray(),
                OverviewPayload = payload,
            };
        }
    }
}
