using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Volumes
{
    /// <summary>
    /// Regresses allowed volume-state transitions, advertised-capacity contribution, and I/O admission eligibility.
    /// </summary>
    public sealed class StorageVolumeStateMachineTests
    {
        /// <summary>
        /// Verifies <see cref="StorageVolumeStateMachine.CanTransition"/> and
        /// <see cref="StorageVolumeStateMachine.Transition"/> accept each listed legal edge.
        /// </summary>
        /// <param name="from">Starting volume state.</param>
        /// <param name="to">Destination volume state.</param>
        [Theory]
        [InlineData(StorageVolumeState.Unconfigured, StorageVolumeState.Discovering)]
        [InlineData(StorageVolumeState.Discovering, StorageVolumeState.Present)]
        [InlineData(StorageVolumeState.Present, StorageVolumeState.Validating)]
        [InlineData(StorageVolumeState.Validating, StorageVolumeState.Healthy)]
        [InlineData(StorageVolumeState.Healthy, StorageVolumeState.Suspect)]
        [InlineData(StorageVolumeState.Suspect, StorageVolumeState.Missing)]
        [InlineData(StorageVolumeState.Missing, StorageVolumeState.Present)]
        [InlineData(StorageVolumeState.Failed, StorageVolumeState.ReplacementPending)]
        [InlineData(StorageVolumeState.ReplacementPending, StorageVolumeState.Provisioning)]
        [InlineData(StorageVolumeState.Provisioning, StorageVolumeState.Validating)]
        [InlineData(StorageVolumeState.Recovering, StorageVolumeState.Healthy)]
        public void Valid_transitions_are_accepted(StorageVolumeState from, StorageVolumeState to)
        {
            Assert.True(StorageVolumeStateMachine.CanTransition(from, to));
            Assert.Equal(to, StorageVolumeStateMachine.Transition(from, to));
        }
        /// <summary>
        /// Verifies invalid transitions are rejected.
        /// </summary>
        /// <param name="from">Starting volume state.</param>
        /// <param name="to">Destination volume state.</param>
        [Theory]
        [InlineData(StorageVolumeState.Healthy, StorageVolumeState.Provisioning)]
        [InlineData(StorageVolumeState.Unconfigured, StorageVolumeState.Healthy)]
        [InlineData(StorageVolumeState.Failed, StorageVolumeState.Healthy)]
        [InlineData(StorageVolumeState.Offline, StorageVolumeState.Healthy)]
        public void Invalid_transitions_are_rejected(StorageVolumeState from, StorageVolumeState to)
        {
            Assert.False(StorageVolumeStateMachine.CanTransition(from, to));
            Assert.Throws<InvalidOperationException>(() => StorageVolumeStateMachine.Transition(from, to));
        }
        /// <summary>
        /// Verifies only healthy contributes to advertised capacity.
        /// </summary>
        [Fact]
        public void Only_Healthy_contributes_to_advertised_capacity()
        {
            Assert.True(StorageVolumeStateMachine.ContributesToAdvertisedCapacity(StorageVolumeState.Healthy));
            Assert.False(StorageVolumeStateMachine.ContributesToAdvertisedCapacity(StorageVolumeState.Degraded));
            Assert.False(StorageVolumeStateMachine.ContributesToAdvertisedCapacity(StorageVolumeState.Recovering));
            Assert.False(StorageVolumeStateMachine.ContributesToAdvertisedCapacity(StorageVolumeState.Missing));
        }
        /// <summary>
        /// Verifies io admission allows healthy and recovering only.
        /// </summary>
        [Fact]
        public void Io_admission_allows_Healthy_and_Recovering_only()
        {
            Assert.True(StorageVolumeStateMachine.AllowsIoAdmission(StorageVolumeState.Healthy));
            Assert.True(StorageVolumeStateMachine.AllowsIoAdmission(StorageVolumeState.Recovering));
            Assert.False(StorageVolumeStateMachine.AllowsIoAdmission(StorageVolumeState.Suspect));
            Assert.False(StorageVolumeStateMachine.AllowsIoAdmission(StorageVolumeState.Failed));
            Assert.False(StorageVolumeStateMachine.AllowsIoAdmission(StorageVolumeState.Missing));
        }
    }
}
