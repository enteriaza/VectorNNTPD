using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Prepends the StorageService FQDN onto the NNTP <c>Path:</c> header of a stuffed TAKETHIS payload
    /// before hot-store publication.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Mirrors the Common <see cref="ArticlePathMode.Traverse"/> hop rules used by Transit, Reader, and
    /// BackFiller (<see cref="ArticlePathCanonicalizer"/>), but performs a Path-only wire edit: it does
    /// not destuff/restuff the body, rewrite Date, validate Message-ID/Newsgroups, or build an
    /// <c>ArticleRecord</c>. Storage remains an opaque stuffed-octet store aside from this hop.
    /// </para>
    /// <para>
    /// Missing Path with a recognizable header/body blank line inserts
    /// <c>Path: news.usenet.ninja!{fqdn}</c> (tracker + application hop). Existing Path values are
    /// rewritten via Traverse (application FQDN prepended; tracker deduplicated). Articles without a
    /// header/body separator are left unchanged so plumbing payloads remain publishable. Present but
    /// invalid or duplicate Path headers fail closed.
    /// </para>
    /// </remarks>
    internal static class StorageIngressPathTransformer
    {
        /// <summary>Pre-encoded <c>Path: </c> header name prefix used when inserting a missing Path.</summary>
        private static ReadOnlySpan<byte> PathHeaderPrefix => "Path: "u8;

        /// <summary>Applies a Traverse Path hop for <paramref name="pathIdentity"/> onto stuffed article bytes.</summary>
        /// <param name="stuffedArticle">
        /// Owned TAKETHIS <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> payload without the NNTP terminator.
        /// </param>
        /// <param name="pathIdentity">StorageService FQDN bytes (ASCII), from application identity.</param>
        /// <returns>
        /// Unchanged when no header/body boundary exists; Transformed with a new exact-size buffer when
        /// Path was rewritten or inserted; Failed when Path is present but unusable.
        /// </returns>
        /// <remarks>
        /// Path-only wire edit: does not destuff/restuff the body or change Message-ID identity used by TAKETHIS.
        /// </remarks>
        public static StorageIngressPathTransformResult TryApply(
            ReadOnlyMemory<byte> stuffedArticle,
            ReadOnlySpan<byte> pathIdentity)
        {
            if (pathIdentity.IsEmpty || IsAllAsciiWhitespace(pathIdentity))
            {
                return StorageIngressPathTransformResult.Failed();
            }

            var source = stuffedArticle.Span;
            if (!TryLocatePathAndSeparator(
                    source,
                    out var pathHeader,
                    out var separator,
                    out var locateFailure))
            {
                return locateFailure == LocateFailure.NoHeaderBodyBoundary
                    ? StorageIngressPathTransformResult.Unchanged()
                    : StorageIngressPathTransformResult.Failed();
            }

            if (pathHeader is { } locatedPath)
            {
                var rawPath = source.Slice(locatedPath.ValueOffset, locatedPath.ValueLength);
                if (!ArticlePathCanonicalizer.TryAnalyze(
                        rawPath,
                        pathIdentity,
                        pathPresent: true,
                        out var kind,
                        out var containsTracker,
                        out var analyzeFailure)
                    || analyzeFailure != NntpArticleParseFailureCode.None)
                {
                    return StorageIngressPathTransformResult.Failed();
                }

                Span<byte> canonicalPath = stackalloc byte[ArticlePathCanonicalizer.MaxPathLength + 256];
                if (!ArticlePathCanonicalizer.TryWriteCanonicalPath(
                        rawPath,
                        pathIdentity,
                        kind,
                        containsTracker,
                        ArticlePathMode.Traverse,
                        canonicalPath,
                        out var pathWritten))
                {
                    return StorageIngressPathTransformResult.Failed();
                }

                return TryRewriteExistingPath(source, locatedPath, canonicalPath[..pathWritten]);
            }

            if (!ArticlePathCanonicalizer.TryAnalyze(
                    [],
                    pathIdentity,
                    pathPresent: false,
                    out var missingKind,
                    out var missingTracker,
                    out var missingFailure)
                || missingFailure != NntpArticleParseFailureCode.None)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            Span<byte> insertedPath = stackalloc byte[ArticlePathCanonicalizer.MaxPathLength + 256];
            if (!ArticlePathCanonicalizer.TryWriteCanonicalPath(
                    [],
                    pathIdentity,
                    missingKind,
                    missingTracker,
                    ArticlePathMode.Traverse,
                    insertedPath,
                    out var insertedWritten))
            {
                return StorageIngressPathTransformResult.Failed();
            }

            return TryInsertPath(source, separator, insertedPath[..insertedWritten]);
        }

        /// <summary>Rewrites an existing Path value in place (allocation sized to the length delta).</summary>
        /// <param name="source">Original stuffed article octets.</param>
        /// <param name="pathHeader">Located Path header name/value offsets.</param>
        /// <param name="canonicalPath">Traverse-canonical Path value octets (no <c>Path: </c> prefix).</param>
        /// <returns>Unchanged, Transformed, or Failed.</returns>
        private static StorageIngressPathTransformResult TryRewriteExistingPath(
            ReadOnlySpan<byte> source,
            PathHeaderLocation pathHeader,
            ReadOnlySpan<byte> canonicalPath)
        {
            var prefixLength = pathHeader.ValueOffset - pathHeader.NameOffset;
            if (prefixLength < 0)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            int rewrittenLineContentLength;
            try
            {
                rewrittenLineContentLength = checked(prefixLength + canonicalPath.Length);
            }
            catch (OverflowException)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            if (rewrittenLineContentLength > ArticleResourceLimits.MaxArticleLineBytes)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            int destinationLength;
            try
            {
                destinationLength = checked(source.Length + (canonicalPath.Length - pathHeader.ValueLength));
            }
            catch (OverflowException)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            if (destinationLength < 0 || destinationLength > StorageTakeThisPipeline.MaxStuffedArticleBytes)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            // Traverse normally always prepends the local hop. If the value already matches, keep the
            // caller's buffer (no second insertion on a single ingest).
            if (canonicalPath.Length == pathHeader.ValueLength
                && source.Slice(pathHeader.ValueOffset, pathHeader.ValueLength).SequenceEqual(canonicalPath))
            {
                return StorageIngressPathTransformResult.Unchanged();
            }

            var destination = GC.AllocateUninitializedArray<byte>(destinationLength);
            var written = 0;
            source[..pathHeader.ValueOffset].CopyTo(destination.AsSpan(written));
            written += pathHeader.ValueOffset;
            canonicalPath.CopyTo(destination.AsSpan(written));
            written += canonicalPath.Length;
            var afterValue = pathHeader.ValueOffset + pathHeader.ValueLength;
            source[afterValue..].CopyTo(destination.AsSpan(written));
            written += source.Length - afterValue;
            if (written != destinationLength)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            return StorageIngressPathTransformResult.Transformed(destination);
        }

        /// <summary>Inserts a Path header immediately before the blank-line terminator.</summary>
        /// <param name="source">Original stuffed article octets.</param>
        /// <param name="separator">Blank-line separator ending the header section.</param>
        /// <param name="canonicalPath">Traverse-canonical Path value octets (no <c>Path: </c> prefix).</param>
        /// <returns>Transformed or Failed.</returns>
        private static StorageIngressPathTransformResult TryInsertPath(
            ReadOnlySpan<byte> source,
            HeaderSeparator separator,
            ReadOnlySpan<byte> canonicalPath)
        {
            int insertedContentLength;
            try
            {
                insertedContentLength = checked(PathHeaderPrefix.Length + canonicalPath.Length);
            }
            catch (OverflowException)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            if (insertedContentLength > ArticleResourceLimits.MaxArticleLineBytes)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            int insertedLength;
            try
            {
                insertedLength = checked(insertedContentLength + separator.LineTerminatorLength);
            }
            catch (OverflowException)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            int destinationLength;
            try
            {
                destinationLength = checked(source.Length + insertedLength);
            }
            catch (OverflowException)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            if (destinationLength > StorageTakeThisPipeline.MaxStuffedArticleBytes)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            var destination = GC.AllocateUninitializedArray<byte>(destinationLength);
            var written = 0;
            source[..separator.StartOffset].CopyTo(destination.AsSpan(written));
            written += separator.StartOffset;
            PathHeaderPrefix.CopyTo(destination.AsSpan(written));
            written += PathHeaderPrefix.Length;
            canonicalPath.CopyTo(destination.AsSpan(written));
            written += canonicalPath.Length;
            source.Slice(separator.StartOffset - separator.LineTerminatorLength, separator.LineTerminatorLength)
                .CopyTo(destination.AsSpan(written));
            written += separator.LineTerminatorLength;
            source[separator.StartOffset..].CopyTo(destination.AsSpan(written));
            written += source.Length - separator.StartOffset;
            if (written != destinationLength)
            {
                return StorageIngressPathTransformResult.Failed();
            }

            return StorageIngressPathTransformResult.Transformed(destination);
        }

        /// <summary>
        /// Locates at most one Path header and the blank-line separator that ends the header section.
        /// </summary>
        /// <param name="source">Stuffed article octets to scan.</param>
        /// <param name="pathHeader">Single Path location when present; otherwise null.</param>
        /// <param name="separator">Header/body blank-line location on success.</param>
        /// <param name="failure">Failure reason when the method returns <see langword="false"/>.</param>
        /// <returns><see langword="true"/> when a usable header/body boundary was found.</returns>
        private static bool TryLocatePathAndSeparator(
            ReadOnlySpan<byte> source,
            out PathHeaderLocation? pathHeader,
            out HeaderSeparator separator,
            out LocateFailure failure)
        {
            pathHeader = null;
            separator = default;
            failure = LocateFailure.None;

            var index = 0;
            var maxLine = ArticleResourceLimits.MaxArticleLineBytes;
            var currentNameOffset = -1;
            var currentNameLength = 0;
            var currentValueOffset = -1;
            var currentValueEnd = -1;
            var currentIsPath = false;
            var currentHasValue = false;
            var sawHeaderLine = false;

            while (index < source.Length)
            {
                var lineEnd = FindLineTerminator(source, index, maxLine + 1);
                var lineContentEnd = lineEnd >= 0 ? lineEnd : Math.Min(source.Length, index + maxLine + 1);
                var lineLength = lineContentEnd - index;
                if (lineLength > maxLine)
                {
                    failure = LocateFailure.Malformed;
                    return false;
                }

                if (lineLength == 0)
                {
                    if (currentNameOffset >= 0 && currentIsPath)
                    {
                        if (pathHeader.HasValue)
                        {
                            failure = LocateFailure.DuplicatePath;
                            return false;
                        }

                        pathHeader = new PathHeaderLocation(
                            currentNameOffset,
                            currentNameLength,
                            currentValueOffset,
                            currentHasValue ? currentValueEnd - currentValueOffset : 0);
                    }

                    var bodyOffset = lineEnd >= 0 ? AdvancePastTerminator(source, lineEnd) : lineContentEnd;
                    // Blank line: terminator that ended the empty line starts at index.
                    var blankTerminatorStart = index;
                    var blankTerminatorLength = bodyOffset - index;
                    if (blankTerminatorLength is not (1 or 2))
                    {
                        failure = LocateFailure.NoHeaderBodyBoundary;
                        return false;
                    }

                    var precedingTerminatorLength = ResolveTerminatorLengthEndingAt(source, blankTerminatorStart);
                    if (precedingTerminatorLength == 0 && blankTerminatorStart > 0)
                    {
                        // First line was the blank line (empty article headers) — still a separator.
                        precedingTerminatorLength = blankTerminatorLength;
                    }

                    if (precedingTerminatorLength == 0)
                    {
                        failure = LocateFailure.NoHeaderBodyBoundary;
                        return false;
                    }

                    if (!sawHeaderLine && blankTerminatorStart == 0)
                    {
                        // Leading blank line only — treat as no usable header section for Path insert.
                        failure = LocateFailure.NoHeaderBodyBoundary;
                        return false;
                    }

                    if (!sawHeaderLine)
                    {
                        failure = LocateFailure.NoHeaderBodyBoundary;
                        return false;
                    }

                    separator = new HeaderSeparator(blankTerminatorStart, precedingTerminatorLength);
                    return true;
                }

                var line = source.Slice(index, lineLength);
                var continuation = line[0] is (byte)' ' or (byte)'\t';
                if (continuation)
                {
                    if (currentNameOffset < 0)
                    {
                        failure = LocateFailure.Malformed;
                        return false;
                    }

                    currentHasValue = true;
                    currentValueEnd = lineContentEnd;
                    index = lineEnd >= 0 ? AdvancePastTerminator(source, lineEnd) : source.Length;
                    continue;
                }

                if (currentNameOffset >= 0 && currentIsPath)
                {
                    if (pathHeader.HasValue)
                    {
                        failure = LocateFailure.DuplicatePath;
                        return false;
                    }

                    pathHeader = new PathHeaderLocation(
                        currentNameOffset,
                        currentNameLength,
                        currentValueOffset,
                        currentHasValue ? currentValueEnd - currentValueOffset : 0);
                }

                var colon = line.IndexOf((byte)':');
                if (colon < 0)
                {
                    // First non-header content without a prior blank line — no Path transform surface.
                    failure = LocateFailure.NoHeaderBodyBoundary;
                    return false;
                }

                sawHeaderLine = true;
                currentNameOffset = index;
                currentNameLength = colon;
                currentIsPath = IsPathHeaderName(line[..colon]);
                var valueStart = index + colon + 1;
                while (valueStart < lineContentEnd
                       && (source[valueStart] == (byte)' ' || source[valueStart] == (byte)'\t'))
                {
                    valueStart++;
                }

                if (valueStart >= lineContentEnd)
                {
                    currentHasValue = false;
                    currentValueOffset = lineContentEnd;
                    currentValueEnd = lineContentEnd;
                }
                else
                {
                    currentHasValue = true;
                    currentValueOffset = valueStart;
                    currentValueEnd = lineContentEnd;
                }

                index = lineEnd >= 0 ? AdvancePastTerminator(source, lineEnd) : source.Length;
            }

            failure = LocateFailure.NoHeaderBodyBoundary;
            return false;
        }

        /// <summary>Case-insensitive match for the header name <c>Path</c>.</summary>
        /// <param name="name">Header name octets before the colon.</param>
        /// <returns><see langword="true"/> when <paramref name="name"/> is <c>Path</c>.</returns>
        private static bool IsPathHeaderName(ReadOnlySpan<byte> name)
        {
            if (name.Length != 4)
            {
                return false;
            }

            return (name[0] | 0x20) == (byte)'p'
                   && (name[1] | 0x20) == (byte)'a'
                   && (name[2] | 0x20) == (byte)'t'
                   && (name[3] | 0x20) == (byte)'h';
        }

        /// <summary>Finds the first CR or LF within a bounded scan window.</summary>
        /// <param name="buffer">Article buffer.</param>
        /// <param name="start">Inclusive start offset.</param>
        /// <param name="maxScan">Maximum octets to examine from <paramref name="start"/>.</param>
        /// <returns>Terminator index, or -1 when none is found in range.</returns>
        private static int FindLineTerminator(ReadOnlySpan<byte> buffer, int start, int maxScan)
        {
            var end = Math.Min(buffer.Length, start + maxScan);
            for (var i = start; i < end; i++)
            {
                var b = buffer[i];
                if (b == (byte)'\n' || b == (byte)'\r')
                {
                    return i;
                }
            }

            return -1;
        }

        /// <summary>Advances past a CR, LF, or CRLF terminator starting at <paramref name="terminatorStart"/>.</summary>
        /// <param name="buffer">Article buffer.</param>
        /// <param name="terminatorStart">Index of the first terminator octet.</param>
        /// <returns>Index of the first octet after the terminator.</returns>
        private static int AdvancePastTerminator(ReadOnlySpan<byte> buffer, int terminatorStart)
        {
            if ((uint)terminatorStart >= (uint)buffer.Length)
            {
                return buffer.Length;
            }

            if (buffer[terminatorStart] == (byte)'\r')
            {
                var next = terminatorStart + 1;
                return (uint)next < (uint)buffer.Length && buffer[next] == (byte)'\n'
                    ? next + 1
                    : next;
            }

            return terminatorStart + 1;
        }

        /// <summary>
        /// Resolves whether the octets immediately before <paramref name="endExclusive"/> form CR, LF, or CRLF.
        /// </summary>
        /// <param name="buffer">Article buffer.</param>
        /// <param name="endExclusive">Exclusive end of the preceding line content.</param>
        /// <returns>1 or 2 for a recognized terminator; 0 when none ends at that boundary.</returns>
        private static int ResolveTerminatorLengthEndingAt(ReadOnlySpan<byte> buffer, int endExclusive)
        {
            if (endExclusive <= 0)
            {
                return 0;
            }

            var last = buffer[endExclusive - 1];
            if (last == (byte)'\n')
            {
                return endExclusive >= 2 && buffer[endExclusive - 2] == (byte)'\r' ? 2 : 1;
            }

            return last == (byte)'\r' ? 1 : 0;
        }

        /// <summary>Returns whether every octet is ASCII space, tab, CR, or LF.</summary>
        /// <param name="value">Candidate FQDN / Path identity bytes.</param>
        private static bool IsAllAsciiWhitespace(ReadOnlySpan<byte> value)
        {
            for (var i = 0; i < value.Length; i++)
            {
                if (value[i] is not (byte)' ' and not (byte)'\t' and not (byte)'\r' and not (byte)'\n')
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>Header-scan failure reasons for Path location.</summary>
        private enum LocateFailure
        {
            /// <summary>No failure; used as the initial out-value.</summary>
            None = 0,

            /// <summary>No recognizable header/body blank line; publish original octets unchanged.</summary>
            NoHeaderBodyBoundary = 1,

            /// <summary>More than one Path header; fail closed.</summary>
            DuplicatePath = 2,

            /// <summary>Malformed header folding or overlong line; fail closed.</summary>
            Malformed = 3,
        }

        /// <summary>Byte offsets of one Path header name and value within the stuffed article.</summary>
        /// <param name="NameOffset">Offset of the header name.</param>
        /// <param name="NameLength">Length of the header name (typically 4 for <c>Path</c>).</param>
        /// <param name="ValueOffset">Offset of the Path value octets.</param>
        /// <param name="ValueLength">Length of the Path value octets.</param>
        private readonly record struct PathHeaderLocation(
            int NameOffset,
            int NameLength,
            int ValueOffset,
            int ValueLength);

        /// <summary>Location of the blank line that ends the header section.</summary>
        /// <param name="StartOffset">Offset of the blank-line terminator start.</param>
        /// <param name="LineTerminatorLength">Length of the preceding line terminator (1 or 2).</param>
        private readonly record struct HeaderSeparator(int StartOffset, int LineTerminatorLength);
    }

    /// <summary>Outcome of one Storage ingress Path hop attempt.</summary>
    internal readonly struct StorageIngressPathTransformResult
    {
        /// <summary>Creates a result with the given disposition and optional owned payload.</summary>
        /// <param name="status">Transform disposition.</param>
        /// <param name="transformed">Owned rewritten stuffed article when transformed; otherwise null.</param>
        private StorageIngressPathTransformResult(
            StorageIngressPathTransformStatus status,
            byte[]? transformed)
        {
            Status = status;
            TransformedPayload = transformed;
        }

        /// <summary>Gets the transform disposition.</summary>
        public StorageIngressPathTransformStatus Status { get; }

        /// <summary>Gets the new stuffed article when <see cref="Status"/> is <see cref="StorageIngressPathTransformStatus.Transformed"/>.</summary>
        public byte[]? TransformedPayload { get; }

        /// <summary>Creates an unchanged result that keeps the caller's memory.</summary>
        /// <returns>Unchanged disposition with no owned buffer.</returns>
        public static StorageIngressPathTransformResult Unchanged() =>
            new(StorageIngressPathTransformStatus.Unchanged, null);

        /// <summary>Creates a transformed result that owns <paramref name="payload"/>.</summary>
        /// <param name="payload">Exact-size rewritten stuffed article buffer.</param>
        /// <returns>Transformed disposition.</returns>
        public static StorageIngressPathTransformResult Transformed(byte[] payload) =>
            new(StorageIngressPathTransformStatus.Transformed, payload);

        /// <summary>Creates a failed result (invalid/duplicate Path or resource boundary).</summary>
        /// <returns>Failed disposition; TAKETHIS should settle <c>439</c>.</returns>
        public static StorageIngressPathTransformResult Failed() =>
            new(StorageIngressPathTransformStatus.Failed, null);
    }

    /// <summary>Disposition of <see cref="StorageIngressPathTransformer.TryApply"/>.</summary>
    internal enum StorageIngressPathTransformStatus
    {
        /// <summary>No Path edit was required or possible; publish the original stuffed bytes.</summary>
        Unchanged = 0,

        /// <summary>A new stuffed buffer was allocated with the Path hop applied.</summary>
        Transformed = 1,

        /// <summary>Path was present but could not be rewritten; settle TAKETHIS as rejected.</summary>
        Failed = 2,
    }
}
