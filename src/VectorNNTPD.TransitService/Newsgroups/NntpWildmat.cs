using VectorNNTPD.TransitService.Session.CommandProcessor;

namespace VectorNNTPD.TransitService.Newsgroups
{
    /// <summary>
    /// RFC 3977 §4 wildmat matcher for newsgroup names.
    /// </summary>
    /// <remarks>
    /// Operates on UTF-8 octets. Literal matching is ASCII ordinal case-insensitive
    /// (NNTP newsgroup names). Comma-separated patterns and rightmost <c>!</c> negation
    /// follow §4.2. Characters <c>\</c>, <c>[</c>, and <c>]</c> are rejected as syntax
    /// errors (RFC 3977 §4.1 / §3.2.1.1).
    /// </remarks>
    public static class NntpWildmat
    {
        /// <summary>Returns whether <paramref name="wildmat"/> is a syntactically valid RFC 3977 wildmat.</summary>
        public static bool TryValidate(ReadOnlySpan<byte> wildmat)
        {
            if (wildmat.IsEmpty)
            {
                return false;
            }

            var index = 0;
            var first = true;
            while (index < wildmat.Length)
            {
                if (!first)
                {
                    if (wildmat[index] != (byte)',')
                    {
                        return false;
                    }

                    index++;
                    if (index < wildmat.Length && wildmat[index] == (byte)'!')
                    {
                        index++;
                    }
                }

                first = false;
                if (index >= wildmat.Length)
                {
                    return false;
                }

                var patternStart = index;
                while (index < wildmat.Length && wildmat[index] != (byte)',')
                {
                    var b = wildmat[index];
                    if (b is (byte)'\\' or (byte)'[' or (byte)']')
                    {
                        return false;
                    }

                    if (b == (byte)'!' && index == patternStart)
                    {
                        return false;
                    }

                    index++;
                }

                if (patternStart == index)
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>
        /// Returns whether <paramref name="text"/> matches <paramref name="wildmat"/>
        /// using ASCII ordinal case-insensitive comparison.
        /// </summary>
        public static bool IsMatch(ReadOnlySpan<byte> text, ReadOnlySpan<byte> wildmat)
        {
            if (!TryValidate(wildmat))
            {
                return false;
            }

            return IsMatchValidated(text, wildmat);
        }

        /// <summary>
        /// Matches <paramref name="text"/> against an already-validated wildmat.
        /// </summary>
        /// <remarks>
        /// LIST command handlers use this after <see cref="TryValidate"/> has already
        /// succeeded at parse time, so each group is not revalidated.
        /// </remarks>
        public static bool IsMatchValidated(ReadOnlySpan<byte> text, ReadOnlySpan<byte> wildmat)
        {
            var rightmostMatchNegated = false;
            var anyMatch = false;
            var index = 0;
            var first = true;
            while (index < wildmat.Length)
            {
                var negated = false;
                if (!first)
                {
                    index++;
                    if (index < wildmat.Length && wildmat[index] == (byte)'!')
                    {
                        negated = true;
                        index++;
                    }
                }

                first = false;
                var start = index;
                while (index < wildmat.Length && wildmat[index] != (byte)',')
                {
                    index++;
                }

                if (MatchPattern(text, wildmat[start..index]))
                {
                    anyMatch = true;
                    rightmostMatchNegated = negated;
                }
            }

            return anyMatch && !rightmostMatchNegated;
        }

        private static bool MatchPattern(ReadOnlySpan<byte> text, ReadOnlySpan<byte> pattern)
        {
            return Match(text, pattern);
        }

        /// <summary>
        /// Iterative glob match. The most recent <c>*</c> is the only backtrack point, so the
        /// work is bounded by the product of the text and pattern lengths.
        /// </summary>
        private static bool Match(ReadOnlySpan<byte> text, ReadOnlySpan<byte> pattern)
        {
            var textIndex = 0;
            var patternIndex = 0;
            var starPattern = -1;
            var starText = 0;

            while (textIndex < text.Length)
            {
                if (patternIndex < pattern.Length && pattern[patternIndex] == (byte)'*')
                {
                    while (patternIndex + 1 < pattern.Length && pattern[patternIndex + 1] == (byte)'*')
                    {
                        patternIndex++;
                    }

                    patternIndex++;
                    if (patternIndex == pattern.Length)
                    {
                        return true;
                    }

                    starPattern = patternIndex;
                    starText = textIndex;
                    continue;
                }

                if (patternIndex < pattern.Length)
                {
                    if (pattern[patternIndex] == (byte)'?')
                    {
                        textIndex += CharacterWidthAt(text, textIndex);
                        patternIndex++;
                        continue;
                    }

                    if (NntpAscii.FoldUpper(text[textIndex]) == NntpAscii.FoldUpper(pattern[patternIndex]))
                    {
                        textIndex++;
                        patternIndex++;
                        continue;
                    }
                }

                if (starPattern < 0)
                {
                    return false;
                }

                starText += CharacterWidthAt(text, starText);
                textIndex = starText;
                patternIndex = starPattern;
            }

            while (patternIndex < pattern.Length && pattern[patternIndex] == (byte)'*')
            {
                patternIndex++;
            }

            return patternIndex == pattern.Length;
        }

        private static int CharacterWidthAt(ReadOnlySpan<byte> text, int index)
        {
            var width = Utf8CharacterWidth(text[index]);
            return index + width >= text.Length ? text.Length - index : width;
        }

        private static int Utf8CharacterWidth(byte lead)
        {
            if (lead < 0x80)
            {
                return 1;
            }

            if (lead < 0xE0)
            {
                return 2;
            }

            if (lead < 0xF0)
            {
                return 3;
            }

            return 4;
        }
    }
}
