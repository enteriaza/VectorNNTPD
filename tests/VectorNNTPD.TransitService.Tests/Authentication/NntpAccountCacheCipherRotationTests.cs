using VectorNNTPD.TransitService.Authentication;
using VectorNNTPD.TransitService.NntpDb;

namespace VectorNNTPD.TransitService.Tests.Authentication;

public sealed class NntpAccountCacheCipherRotationTests
{
    [Fact]
    public void RotatedCentralCacheKey_RejectsEntriesWrittenWithThePreviousKey()
    {
        const string original = "0101010101010101010101010101010101010101010101010101010101010101";
        const string rotated = "0202020202020202020202020202020202020202020202020202020202020202";
        var redisKey = "account-cache-key"u8.ToArray();
        var cipher = NntpAccountCacheCipher.CreateUnbound();
        Assert.Throws<InvalidOperationException>(() => cipher.Encrypt(redisKey, [1, 2, 3]));

        ((INntpCentralKeyConsumer)cipher).ApplyCentralKeys(rotated, original);
        var oldEnvelope = cipher.Encrypt(redisKey, [9, 8, 7]);
        Assert.True(cipher.TryDecrypt(redisKey, oldEnvelope, out _));

        ((INntpCentralKeyConsumer)cipher).ApplyCentralKeys(rotated, rotated);
        Assert.False(cipher.TryDecrypt(redisKey, oldEnvelope, out var missed));
        Assert.Null(missed);

        var fresh = cipher.Encrypt(redisKey, [9, 8, 7]);
        Assert.Equal(NntpAccountCacheCipher.EnvelopeVersion, fresh[0]);
        var peer = NntpAccountCacheCipher.FromConfiguration(rotated);
        Assert.True(peer.TryDecrypt(redisKey, fresh, out var plaintext));
        Assert.Equal(new byte[] { 9, 8, 7 }, plaintext);
    }
}
