using System.Text;
using VectorNNTPD.Common.Articles.OverviewDb;

namespace VectorNNTPD.TransitService.Tests.TestDoubles;

/// <summary>In-memory membership sink that durably completes every frozen membership.</summary>
internal sealed class AutoCompleteOverviewDbMembershipSink : IOverviewDbMembershipSink
{
    private readonly Dictionary<string, OverviewMembershipLookup> _members = new(StringComparer.Ordinal);

    public TaskCompletionSource Completed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public int PublishCount { get; private set; }

    public int FailuresRemaining { get; set; }

    public string? FailGroup { get; set; }

    public Task<OverviewMembershipTarget> ResolveTargetAsync(byte[] newsgroup, CancellationToken cancellationToken = default)
    {
        var name = Encoding.ASCII.GetString(newsgroup);
        return Task.FromResult(new OverviewMembershipTarget
        {
            NewsgroupId = name == "rec.test" ? 12UL : 11UL,
            PartitionId = name == "rec.test" ? 22UL : 21UL,
            ServerId = name == "rec.test" ? 2 : 1,
            Generation = 1,
        });
    }

    public Task<ulong> AssignProducerSequenceAsync(
        ulong partitionId,
        ulong producerId,
        ulong producerSeq,
        ulong generation,
        CancellationToken cancellationToken = default) =>
        Task.FromResult(producerSeq);

    public Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
        byte[] newsgroup,
        byte[] messageId,
        ulong partitionId = 0,
        ulong generation = 0,
        CancellationToken cancellationToken = default)
    {
        if (_members.TryGetValue(Key(newsgroup, messageId), out var hit))
        {
            return Task.FromResult(OverviewMembershipLookupResult.Present(hit));
        }

        return Task.FromResult(OverviewMembershipLookupResult.Absent());
    }

    public Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
        OverviewMembershipPublishRequest request,
        CancellationToken cancellationToken = default)
    {
        PublishCount++;
        var group = Encoding.ASCII.GetString(request.Newsgroup);
        if (FailuresRemaining > 0 || string.Equals(FailGroup, group, StringComparison.Ordinal))
        {
            if (FailuresRemaining > 0)
            {
                FailuresRemaining--;
            }

            return Task.FromResult(new OverviewMembershipPublishOutcome
            {
                Status = OverviewMembershipPublishStatus.PartitionUnavailable,
                FailureReason = "Target partition is unavailable.",
            });
        }

        var lookup = new OverviewMembershipLookup
        {
            PartitionId = request.PartitionId,
            ArticleNumber = 1,
            ProducerSeq = request.ProducerSeq,
        };
        _members[Key(request.Newsgroup, request.Article.MessageId)] = lookup;
        Completed.TrySetResult();
        return Task.FromResult(new OverviewMembershipPublishOutcome
        {
            Status = OverviewMembershipPublishStatus.Durable,
            ArticleNumber = lookup.ArticleNumber,
            ProducerSeq = request.ProducerSeq,
        });
    }

    private static string Key(byte[] group, byte[] messageId) =>
        Encoding.ASCII.GetString(group) + "\n" + Encoding.ASCII.GetString(messageId);
}
