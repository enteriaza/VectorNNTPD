using VectorNNTPD.Common.Cloudflare;

namespace VectorNNTPD.BackFillerService.Tests.TestDoubles
{
    /// <summary>
    /// In-memory Cloudflare DNS provider that records every list, create, update, and delete operation.
    /// </summary>
    internal sealed class InstrumentedCloudflareDnsClient : ICloudflareDnsClient
    {
        private readonly object _gate = new();
        private readonly List<CloudflareDnsRecord> _records = [];
        private readonly List<DnsOperation> _operations = [];
        private int _nextId = 1;

        /// <summary>Number of authoritative TXT lookups observed by the test resolver.</summary>
        internal int TxtLookups;

        /// <summary>One observed Cloudflare DNS API call.</summary>
        /// <param name="Operation">list, create, update, or delete.</param>
        /// <param name="Type">Record type involved in the call.</param>
        /// <param name="Name">Record name involved in the call.</param>
        /// <param name="RecordId">Record identifier, or empty when the call did not identify one.</param>
        /// <param name="Content">Record content, or empty when the call did not carry content.</param>
        internal sealed record DnsOperation(string Operation, string Type, string Name, string RecordId, string Content);

        /// <summary>Stores a pre-existing record without recording a mutation.</summary>
        /// <param name="record">Existing Cloudflare record.</param>
        internal void Seed(CloudflareDnsRecord record)
        {
            lock (_gate)
            {
                _records.Add(Clone(record));
            }
        }

        /// <summary>Returns a copy of the stored records.</summary>
        internal IReadOnlyList<CloudflareDnsRecord> Snapshot()
        {
            lock (_gate)
            {
                return _records.Select(Clone).ToArray();
            }
        }

        /// <summary>Returns a copy of the observed operations.</summary>
        internal IReadOnlyList<DnsOperation> Operations()
        {
            lock (_gate)
            {
                return _operations.ToArray();
            }
        }

        /// <summary>Create, update, and delete operations whose record type is A or AAAA.</summary>
        internal IReadOnlyList<DnsOperation> AddressMutations()
        {
            lock (_gate)
            {
                return _operations
                    .Where(static operation =>
                        operation.Operation is "create" or "update" or "delete"
                        && IsAddressType(operation.Type))
                    .ToArray();
            }
        }

        /// <summary>Create, update, and delete operations of the requested record type.</summary>
        /// <param name="operation">create, update, or delete.</param>
        /// <param name="type">DNS record type.</param>
        internal IReadOnlyList<DnsOperation> Mutations(string operation, string type)
        {
            lock (_gate)
            {
                return _operations
                    .Where(item =>
                        string.Equals(item.Operation, operation, StringComparison.Ordinal)
                        && string.Equals(item.Type, type, StringComparison.OrdinalIgnoreCase))
                    .ToArray();
            }
        }

        /// <inheritdoc />
        public Task<IReadOnlyList<CloudflareDnsRecord>> ListRecordsAsync(
            string zoneId,
            string fqdn,
            string type,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                _operations.Add(new DnsOperation("list", type, fqdn, string.Empty, string.Empty));
                IReadOnlyList<CloudflareDnsRecord> matches = _records
                    .Where(record =>
                        SameName(record.Name, fqdn)
                        && string.Equals(record.Type, type, StringComparison.OrdinalIgnoreCase))
                    .Select(Clone)
                    .ToArray();
                return Task.FromResult(matches);
            }
        }

        /// <inheritdoc />
        public Task<IReadOnlyList<CloudflareDnsRecord>> ListAllRecordsForNameAsync(
            string zoneId,
            string fqdn,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                _operations.Add(new DnsOperation("list", "*", fqdn, string.Empty, string.Empty));
                IReadOnlyList<CloudflareDnsRecord> matches = _records
                    .Where(record => SameName(record.Name, fqdn))
                    .Select(Clone)
                    .ToArray();
                return Task.FromResult(matches);
            }
        }

        /// <inheritdoc />
        public Task<CloudflareDnsRecord> CreateRecordAsync(
            string zoneId,
            CloudflareDnsRecordWriteRequest request,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                var record = new CloudflareDnsRecord
                {
                    Id = "rec-" + _nextId++,
                    Type = request.Type,
                    Name = request.Name,
                    Content = request.Content,
                    Ttl = request.Ttl,
                    Proxied = request.Proxied,
                };
                _records.Add(record);
                _operations.Add(new DnsOperation("create", record.Type, record.Name, record.Id, record.Content));
                return Task.FromResult(Clone(record));
            }
        }

        /// <inheritdoc />
        public Task<CloudflareDnsRecord> UpdateRecordAsync(
            string zoneId,
            string recordId,
            CloudflareDnsRecordWriteRequest request,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                var index = _records.FindIndex(record => record.Id == recordId);
                var previousType = index >= 0 ? _records[index].Type : request.Type;
                var updated = new CloudflareDnsRecord
                {
                    Id = recordId,
                    Type = request.Type,
                    Name = request.Name,
                    Content = request.Content,
                    Ttl = request.Ttl,
                    Proxied = request.Proxied,
                };
                if (index >= 0)
                {
                    _records[index] = updated;
                }
                else
                {
                    _records.Add(updated);
                }

                _operations.Add(new DnsOperation("update", previousType, updated.Name, recordId, updated.Content));
                if (!string.Equals(previousType, request.Type, StringComparison.OrdinalIgnoreCase))
                {
                    _operations.Add(new DnsOperation("update", request.Type, updated.Name, recordId, updated.Content));
                }

                return Task.FromResult(Clone(updated));
            }
        }

        /// <inheritdoc />
        public Task DeleteRecordAsync(string zoneId, string recordId, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                var index = _records.FindIndex(record => record.Id == recordId);
                if (index < 0)
                {
                    _operations.Add(new DnsOperation("delete", "unknown", string.Empty, recordId, string.Empty));
                    return Task.CompletedTask;
                }

                var existing = _records[index];
                _records.RemoveAt(index);
                _operations.Add(new DnsOperation("delete", existing.Type, existing.Name, recordId, existing.Content));
                return Task.CompletedTask;
            }
        }

        /// <summary>True when <paramref name="type"/> is A or AAAA.</summary>
        internal static bool IsAddressType(string type) =>
            string.Equals(type, CloudflareDnsRecordTypes.A, StringComparison.OrdinalIgnoreCase)
            || string.Equals(type, CloudflareDnsRecordTypes.AAAA, StringComparison.OrdinalIgnoreCase);

        private static bool SameName(string left, string right) =>
            string.Equals(left.TrimEnd('.'), right.TrimEnd('.'), StringComparison.OrdinalIgnoreCase);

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
