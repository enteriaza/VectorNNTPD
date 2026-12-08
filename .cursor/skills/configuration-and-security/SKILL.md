---
name: configuration-and-security
description: >-
  Safely implements VectorNNTPD configuration binding, validation, secrets handling,
  bind-address NIC checks, and shared ACME/Cloudflare/RabbitMQ/NntpDB settings for
  every service. Use when changing options types or validators, service JSON files,
  VectorNNTPD.RabbitMQ.json, environment variables, nntpsharedconfig projections,
  secrets, or configuration docs/tests.
---

# Configuration and security

## Purpose

Keep configuration correct in every service, fail fast on mandatory errors, and never leak secrets.

## When to use

- Options / `{entry assembly name}.json` / environment variable changes in any service
- Validation, bind addresses, ServerId/FQDN, ACME and Cloudflare settings
- Secret handling in logs, exceptions, tests, or docs

## Authoritative contracts

Inspect current sources and the component's document before editing. Each service has its own section and validator; shared types come from Common.

| Component | Section | Options / validator | FQDN | Document |
|---|---|---|---|---|
| BackFiller | `BackFiller` | `BackFillerOptions`, `BackFillerOptionsValidator` | `backfiller{ServerId:00}.{DnsSuffix}` | `docs/configuration.md` |
| Storage | `StorageServer` | `StorageServerOptions`, `StorageServerOptionsValidator` | `cache{ServerId:00}.{DnsSuffix}` | `docs/storage.md` |
| Reader / Transit | `Nntpd` (plus `NntpDb`, `Redis`, `Moderation`, `Email`, `Control`) | `NntpdOptions`, `NntpdOptionsValidator` (one copy per host) | `reader` / `transit` host-label prefix | `docs/nntpd-reader-transit.md` |
| Common (shared) | `RabbitMQ` (top-level), `ConnectionStrings:NntpDB` | `AcmeCloudflareOptions`, `RabbitMqOptions`, `NntpDbOptions` and their validators; `VectorEnvironment`, `ApplicationLocalPath`, `ApplicationJsonConfiguration`, `ILocalIpAddressAssignee` | `ApplicationFqdn`, `ServerIdRules` | `docs/common/configuration.md` |

Registration is in each host's service-collection extension (`BackFillerServiceCollectionExtensions`, `StorageServerServiceCollectionExtensions`, `NntpdServiceCollectionExtensions`) with `ValidateOnStart`. FQDNs are generated, not independently configurable.

## Shared naming (verify in repo)

- PascalCase keys. Do not hardcode obsolete snake_case keys, `nntpd__`, or `backfiller__` names; `VectorEnvironment` does not register those prefixes as aliases. (Reader/Transit `NNTPD__XTRACEKEY` binds through the ordinary double-underscore mapping of section `Nntpd`; it is not a prefix alias.)
- JSON is `{entry assembly name}.json` plus the shared `VectorNNTPD.RabbitMQ.json`, loaded from `AppContext.BaseDirectory`.
- RabbitMQ connectivity binds from the top-level `RabbitMQ` section. Username and password come from MySQL `nntpsharedconfig`; values bound from JSON or environment are cleared or projected (see each component document).
- Storage additionally takes `DnsSuffix`, `CloudFlareZoneId`, and ACME settings from `nntpsharedconfig` and does not trust them from JSON after projection.

Shared secrets use the `VECTOR__` prefix (`AddVectorEnvironmentVariables`). Exact names include:

```text
VECTOR__CLOUDFLAREAPIKEY
VECTOR__CLOUDFLAREZONEID
VECTOR__RABBITMQ__USERNAME
VECTOR__RABBITMQ__PASSWORD
VECTOR__ACMEACCOUNT
VECTOR__ACMECERTIFICATEPASSWORD
```

Without the `VECTOR__` prefix:

- `ConnectionStrings__NntpDB` (every service; normally in `/etc/vectornntp/<role>.env`).
- `NNTPD__XTRACEKEY` (Reader and Transit; 32-byte key as 64 hex or Base64; mandatory).

## Component-specific notes

- **BackFiller**: `ServerId` is `int?`; `BindPortTls` only, there is no `BackFiller:BindPort`. Upstream provider credentials are loaded from the database; upstream `AUTHINFO` over clear TCP is a deliberate requirement.
- **Storage**: `ServerId` 1-255 (missing is not `0`) and `BindPortTls` required; `BindPort` is never listened on. `DbDir`, `LogDir`, ACME directories, and each `SegmentPools:Directories` entry must be writable; `DbDir` must not coincide with a spool root.
- **Reader / Transit**: plain `BindPort` and TLS `BindPortTls` listeners, `AllowCleartextAuth`, and `ProxyHosts` (trusted PROXY protocol sources) are deliberate operational settings. Review changes to them for credential exposure and trust-boundary effects, not for their existence. Transit peer catalogue settings apply to Transit only.

## Mandatory workflow

1. Identify the component(s) and read their existing options registration and validation path.
2. Distinguish **defaults** vs **required** settings; preserve missing-vs-zero distinctions (e.g. `ServerId` as `int?`).
3. Ensure invalid mandatory config fails **startup** clearly (`ValidateOnStart` / `IValidateOptions`).
4. Keep secrets out of `{entry assembly name}.json`, tracked samples, logs, exceptions, and test output.
5. Validate bind addresses: wildcards vs explicit IPs assigned to local NICs; no `IsGlobal` requirement.
6. Do not call Cloudflare or mutate DNS during ordinary validation.
7. Add deterministic validation tests with injected NIC data (`ILocalIpAddressAssignee`).
8. When a Common configuration type changes, check every service that adapts it.
9. Update the component's configuration document when the contract changes.

## Avoid

- Logging entire options objects that contain API keys, passwords, connection strings, or the XTRACE key
- Inventing restrictive API-key format validators
- Silent defaults for required settings
- Retaining undocumented obsolete aliases
- Committing `.env` files with secrets
- Applying one service's section, FQDN, or validation rule to another

## Related skills

- `testing` for deterministic options tests
- `documentation` for config docs accuracy

## Validation checklist

- [ ] Current contract inspected for each affected component (not memorized)
- [ ] Required vs default behavior correct
- [ ] Startup validation fails clearly without secret leakage
- [ ] Env var names match documented exact strings
- [ ] Tests deterministic; no live Cloudflare
- [ ] Docs updated if behavior changed
