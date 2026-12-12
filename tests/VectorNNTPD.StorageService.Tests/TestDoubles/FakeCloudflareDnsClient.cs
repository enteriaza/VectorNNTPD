using VectorNNTPD.Common.Cloudflare;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{

    /// <summary>
    /// In-memory Cloudflare DNS client for offline tests. Never performs network I/O.
    /// </summary>
    internal sealed class FakeCloudflareDnsClient : ICloudflareDnsClient
    {
        /// <summary>
        /// Lock protecting in-memory observation history.
        /// </summary>
        private readonly object _sync = new();
        /// <summary>
        /// Verifies records.
        /// </summary>
        private readonly List<CloudflareDnsRecord> _records = [];
        /// <summary>
        /// Verifies next id.
        /// </summary>
        private int _nextId = 1;

        /// <summary>
        /// Exposes ListCallCount for test assertions and scripting.
        /// </summary>
        public int ListCallCount { get; private set; }
        /// <summary>
        /// Exposes ListAllCallCount for test assertions and scripting.
        /// </summary>
        public int ListAllCallCount { get; private set; }
        /// <summary>
        /// Exposes CreateCallCount for test assertions and scripting.
        /// </summary>
        public int CreateCallCount { get; private set; }
        /// <summary>
        /// Exposes UpdateCallCount for test assertions and scripting.
        /// </summary>
        public int UpdateCallCount { get; private set; }
        /// <summary>
        /// Exposes DeleteCallCount for test assertions and scripting.
        /// </summary>
        public int DeleteCallCount { get; private set; }

        /// <summary>
        /// Verifies on mutate.
        /// </summary>
        public Func<CancellationToken, Task>? OnMutate { get; set; }
        /// <summary>
        /// Exposes ListException for test assertions and scripting.
        /// </summary>
        public Exception? ListException { get; set; }
        /// <summary>
        /// Exposes ListAllException for test assertions and scripting.
        /// </summary>
        public Exception? ListAllException { get; set; }
        /// <summary>
        /// Exposes CreateException for test assertions and scripting.
        /// </summary>
        public Exception? CreateException { get; set; }
        /// <summary>
        /// Exposes UpdateException for test assertions and scripting.
        /// </summary>
        public Exception? UpdateException { get; set; }
        /// <summary>
        /// Exposes DeleteException for test assertions and scripting.
        /// </summary>
        public Exception? DeleteException { get; set; }
        /// <summary>
        /// Exposes FailListAfterMutationsException for test assertions and scripting.
        /// </summary>
        public Exception? FailListAfterMutationsException { get; set; }
        /// <summary>
        /// Exposes MutationsBeforeListFailure for test assertions and scripting.
        /// </summary>
        public int MutationsBeforeListFailure { get; set; } = int.MaxValue;

        /// <summary>
        /// How many delete calls should fail when <see cref="DeleteException"/> is set.
        /// Use <c>-1</c> (default) for unlimited failures; a positive count fails that many times then succeeds.
        /// </summary>
        public int DeleteFailRemaining { get; set; } = -1;

        /// <summary>
        /// When true, a failing delete still removes the record then throws (timeout after apply).
        /// </summary>
        public bool ApplyDeleteThenFailUncertain { get; set; }

        /// <summary>When set, create fails only for this DNS record type (e.g. <c>AAAA</c>).</summary>
        public string? CreateFailType { get; set; }

        /// <summary>When set with <see cref="CreateFailType"/>, throws this instead of <see cref="CreateException"/>.</summary>
        public Exception? CreateFailTypeException { get; set; }

        /// <summary>
        /// How many matching <see cref="CreateFailType"/> creates should fail before succeeding.
        /// Use <see cref="int.MaxValue"/> for permanent failure.
        /// </summary>
        public int CreateFailTypeRemaining { get; set; } = int.MaxValue;

        /// <summary>
        /// When true, a failing create for <see cref="CreateFailType"/> still mutates the store, then throws
        /// (simulates timeout after Cloudflare applied the change).
        /// </summary>
        public bool ApplyCreateThenFailUncertain { get; set; }

        /// <summary>
        /// Exposes SuccessfulCreateCount for test assertions and scripting.
        /// </summary>
        public int SuccessfulCreateCount { get; private set; }
        /// <summary>
        /// Exposes SuccessfulDeleteCount for test assertions and scripting.
        /// </summary>
        public int SuccessfulDeleteCount { get; private set; }

        /// <summary>Ordered mutation labels such as <c>Create:A</c> or <c>Delete</c> for successful mutations.</summary>
        public List<string> MutationOrder { get; } = [];

        /// <summary>
        /// Optional transform applied to typed list results (e.g. inject an external record during verification).
        /// Arguments: record type, listed records, current list call count.
        /// </summary>
        public Func<string, IReadOnlyList<CloudflareDnsRecord>, int, IReadOnlyList<CloudflareDnsRecord>>?
            TransformListedRecords
        { get; set; }

        /// <summary>
        /// Optional transform applied to <see cref="ListAllRecordsForNameAsync"/> results.
        /// Arguments: listed records, current list-all call count.
        /// </summary>
        public Func<IReadOnlyList<CloudflareDnsRecord>, int, IReadOnlyList<CloudflareDnsRecord>>?
            TransformListedAllRecords
        { get; set; }

        /// <inheritdoc />
        public IReadOnlyList<CloudflareDnsRecord> Snapshot()
        {
            lock (_sync)
            {
                return _records.Select(Clone).ToArray();
            }
        }

        /// <summary>
        /// Verifies seed.
        /// </summary>
        /// <param name="records">The records argument.</param>
        public void Seed(params CloudflareDnsRecord[] records)
        {
            lock (_sync)
            {
                _records.Clear();
                foreach (var record in records)
                {
                    _records.Add(Clone(record));
                }
            }
        }

        /// <summary>Adds a record without clearing existing ones (simulates an external DNS actor).</summary>
        public void Inject(CloudflareDnsRecord record)
        {
            lock (_sync)
            {
                _records.Add(Clone(record));
            }
        }

        /// <summary>
        /// Verifies list records.
        /// </summary>
        /// <param name="zoneId">Cloudflare zone id (ignored by the no-op double).</param>
        /// <param name="fqdn">FQDN under reconcile or delete (ignored by the no-op double).</param>
        /// <param name="type">The type argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IReadOnlyList<CloudflareDnsRecord>> ListRecordsAsync(
            string zoneId,
            string fqdn,
            string type,
            CancellationToken cancellationToken)
        {
            ListCallCount++;
            cancellationToken.ThrowIfCancellationRequested();

            if (ListException is not null)
            {
                throw ListException;
            }

            if (CreateCallCount + UpdateCallCount + DeleteCallCount >= MutationsBeforeListFailure
                && FailListAfterMutationsException is not null)
            {
                throw FailListAfterMutationsException;
            }

            IReadOnlyList<CloudflareDnsRecord> matches;
            lock (_sync)
            {
                var normalized = fqdn.Trim().TrimEnd('.').ToLowerInvariant();
                matches = _records
                    .Where(r =>
                        string.Equals(r.Type, type, StringComparison.OrdinalIgnoreCase)
                        && string.Equals(r.Name.Trim().TrimEnd('.'), normalized, StringComparison.OrdinalIgnoreCase))
                    .Select(Clone)
                    .ToArray();
            }

            if (TransformListedRecords is not null)
            {
                matches = TransformListedRecords(type, matches, ListCallCount);
            }

            return Task.FromResult(matches);
        }

        /// <summary>
        /// Verifies list all records for name.
        /// </summary>
        /// <param name="zoneId">Cloudflare zone id (ignored by the no-op double).</param>
        /// <param name="fqdn">FQDN under reconcile or delete (ignored by the no-op double).</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IReadOnlyList<CloudflareDnsRecord>> ListAllRecordsForNameAsync(
            string zoneId,
            string fqdn,
            CancellationToken cancellationToken)
        {
            ListAllCallCount++;
            cancellationToken.ThrowIfCancellationRequested();

            if (ListAllException is not null)
            {
                throw ListAllException;
            }

            if (ListException is not null)
            {
                throw ListException;
            }

            IReadOnlyList<CloudflareDnsRecord> matches;
            lock (_sync)
            {
                var normalized = fqdn.Trim().TrimEnd('.').ToLowerInvariant();
                matches = _records
                    .Where(r =>
                        string.Equals(r.Name.Trim().TrimEnd('.'), normalized, StringComparison.OrdinalIgnoreCase))
                    .Select(Clone)
                    .ToArray();
            }

            if (TransformListedAllRecords is not null)
            {
                matches = TransformListedAllRecords(matches, ListAllCallCount);
            }

            return Task.FromResult(matches);
        }

        /// <summary>
        /// Verifies create record.
        /// </summary>
        /// <param name="zoneId">Cloudflare zone id (ignored by the no-op double).</param>
        /// <param name="request">The request argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public async Task<CloudflareDnsRecord> CreateRecordAsync(
            string zoneId,
            CloudflareDnsRecordWriteRequest request,
            CancellationToken cancellationToken)
        {
            CreateCallCount++;
            cancellationToken.ThrowIfCancellationRequested();
            if (OnMutate is not null)
            {
                await OnMutate(cancellationToken).ConfigureAwait(false);
            }

            var failForThisType = CreateFailType is not null
                && CreateFailTypeRemaining > 0
                && string.Equals(request.Type, CreateFailType, StringComparison.OrdinalIgnoreCase);
            var failEx = failForThisType
                ? CreateFailTypeException ?? new CloudflareDnsException($"create {request.Type} failed")
                : CreateFailType is null
                    ? CreateException
                    : null;

            if (failEx is not null)
            {
                if (failForThisType)
                {
                    CreateFailTypeRemaining--;
                }

                if (ApplyCreateThenFailUncertain && failForThisType)
                {
                    lock (_sync)
                    {
                        _records.Add(new CloudflareDnsRecord
                        {
                            Id = $"rec-{_nextId++}",
                            Type = request.Type,
                            Name = request.Name,
                            Content = request.Content,
                            Ttl = request.Ttl,
                            Proxied = request.Proxied,
                        });
                        SuccessfulCreateCount++;
                        MutationOrder.Add($"Create:{request.Type}");
                    }
                }

                throw failEx;
            }

            lock (_sync)
            {
                var record = new CloudflareDnsRecord
                {
                    Id = $"rec-{_nextId++}",
                    Type = request.Type,
                    Name = request.Name,
                    Content = request.Content,
                    Ttl = request.Ttl,
                    Proxied = request.Proxied,
                };
                _records.Add(record);
                SuccessfulCreateCount++;
                MutationOrder.Add($"Create:{request.Type}");
                return Clone(record);
            }
        }

        /// <summary>
        /// Verifies update record.
        /// </summary>
        /// <param name="zoneId">Cloudflare zone id (ignored by the no-op double).</param>
        /// <param name="recordId">The recordId argument.</param>
        /// <param name="request">The request argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public async Task<CloudflareDnsRecord> UpdateRecordAsync(
            string zoneId,
            string recordId,
            CloudflareDnsRecordWriteRequest request,
            CancellationToken cancellationToken)
        {
            UpdateCallCount++;
            cancellationToken.ThrowIfCancellationRequested();
            if (OnMutate is not null)
            {
                await OnMutate(cancellationToken).ConfigureAwait(false);
            }

            if (UpdateException is not null)
            {
                throw UpdateException;
            }

            lock (_sync)
            {
                var existing = _records.FirstOrDefault(r => r.Id == recordId)
                    ?? throw new CloudflareDnsException($"Record '{recordId}' was not found.");
                existing.Type = request.Type;
                existing.Name = request.Name;
                existing.Content = request.Content;
                existing.Ttl = request.Ttl;
                existing.Proxied = request.Proxied;
                MutationOrder.Add($"Update:{request.Type}");
                return Clone(existing);
            }
        }

        /// <summary>
        /// Verifies delete record.
        /// </summary>
        /// <param name="zoneId">Cloudflare zone id (ignored by the no-op double).</param>
        /// <param name="recordId">The recordId argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public async Task DeleteRecordAsync(
            string zoneId,
            string recordId,
            CancellationToken cancellationToken)
        {
            DeleteCallCount++;
            cancellationToken.ThrowIfCancellationRequested();
            if (OnMutate is not null)
            {
                await OnMutate(cancellationToken).ConfigureAwait(false);
            }

            if (DeleteException is not null && DeleteFailRemaining != 0)
            {
                if (DeleteFailRemaining > 0)
                {
                    DeleteFailRemaining--;
                }

                if (ApplyDeleteThenFailUncertain)
                {
                    lock (_sync)
                    {
                        _records.RemoveAll(r => r.Id == recordId);
                        SuccessfulDeleteCount++;
                        MutationOrder.Add("Delete");
                    }
                }

                throw DeleteException;
            }

            lock (_sync)
            {
                _records.RemoveAll(r => r.Id == recordId);
                SuccessfulDeleteCount++;
                MutationOrder.Add("Delete");
            }

            await Task.CompletedTask.ConfigureAwait(false);
        }

        /// <summary>
        /// Supports Clone for the surrounding StorageService test.
        /// </summary>
        /// <param name="record">The record argument.</param>
        private static CloudflareDnsRecord Clone(CloudflareDnsRecord record) =>
            new()
            {
                Id = record.Id,
                Type = record.Type,
                Name = record.Name,
                Content = record.Content,
                Ttl = record.Ttl,
                Proxied = record.Proxied,
            };
    }
}
