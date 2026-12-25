using System.Text;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Tests.Identity
{
    /// <summary>Exact UTF-8 group-token validation and octet identity.</summary>
    public sealed class GroupNameTests
    {
        /// <summary>
        /// ASCII and non-ASCII UTF-8 group tokens validate; a 256-octet token and invalid UTF-8 fail.
        /// </summary>
        [Fact]
        public void AcceptsNonAsciiAndRejectsOversizeOrInvalidUtf8()
        {
            Assert.True(GroupName.TryValidate("alt.test"u8, out _));
            Assert.True(GroupName.TryValidate(Encoding.UTF8.GetBytes("alt.tëst"), out _));
            Assert.False(GroupName.TryValidate(new byte[256], out _));
            Assert.False(GroupName.TryValidate([0xFF, 0xFE], out _));
        }

        /// <summary>Group identity compares exact octets and does not fold case or accents.</summary>
        [Fact]
        public void IdentityIsExactOctetsWithoutCaseOrAccentFolding()
        {
            Assert.False(GroupName.Equals("Alt.Test"u8, "alt.test"u8));
            Assert.False(GroupName.Equals(Encoding.UTF8.GetBytes("alt.tëst"), Encoding.UTF8.GetBytes("alt.test")));
        }
    }
}
