# Archive receipt

How the service takes an official Claude archive into custody: who may hand one over, how the bytes are
counted, where they land and what the caller is told. The caller is Platform, over loopback.

## Who may deliver

- A receipt names exactly one scope, an account or an organization. A claim that names both, neither, or an
  unknown tenant is refused before any byte is read or stored.
- The Platform route takes scope and operation claims only from its loopback listener. A request with an
  `Authorization` header is refused, and nothing is stored or reported.
- The user sends the archive with an export agent or in a browser session of the Ratatoskr web client. The Platform
  route asks for the claims `x-ratatoskr-user-id`, `x-correlation-id`, `x-ratatoskr-operation-id`,
  `x-ratatoskr-archive-sha256` and `x-ratatoskr-archive-byte-size`. `x-ratatoskr-device-id` can be absent, because a
  browser session has no device. When it is there, every value must be a UUID. The service does not store it, and it
  never decides who owns the archive. Both ways are recorded as `consumer_export`.
- On the Platform route the configured account mapping decides who is known: a Platform user outside it is
  refused. The first receipt from a mapped user creates the archive account in the receipt transaction, with
  `external_account_id` equal to `platform-account:` followed by the account id. An existing row is never
  changed.
- A tenant-token receipt creates no tenant: without an existing account or organization it is refused as an
  unknown tenant.

## The bytes

- The archive is read as a stream. SHA-256 and byte count are computed on the way, and the limit
  `RATATOSKR__LIMITS__MAX_ARCHIVE_BYTES` (default 10 GiB) is enforced during the stream.
- An archive over the limit, an empty archive, and bytes that differ from the SHA-256 or size Platform
  declared are refused. A refused stream leaves no export record, no complete stored object and no
  operation report.
- The accepted original is stored immutably under its digest and stays readable through a reference with
  the fleet `blob-references` shape. The export records its exact digest and length.
- Every artifact derived from the archive cites the raw digest and its validated entry path. It never
  replaces, alters or stands in for the raw archive.

## Outcomes

- **Stored:** one new export and exactly one import run, in state `received`.
- **Duplicate:** the same tenant already holds this digest. The outcome names the existing export, and no
  second export or object is written. A new Platform operation is still bound to the existing import and
  gets its own result. When that import ended without one it gets a
  [new import](import-state.md#an-archive-that-is-sent-again) instead.
- Bytes that were lost from the store are stored again by a duplicate.
- Different bytes give a distinct export, and both stay readable.
- For a Platform receipt, the raw evidence, the operation binding and the import work commit together. This
  is a checkpoint, not a result: it creates no terminal operation report, and a restart finds the same
  pending work.

## HTTP

`POST /v1/ai-archives/receipt` answers `202` with an empty body. `GET /v1/capabilities` needs no header or
claim and answers `200`, `application/json`, `{"service":"claude","capabilities":["ai_archive.receipt"]}`
while the receipt route is mounted. Every non-2xx answer of the receipt route is `application/json` with an
`ErrorEnvelope`, and `retryable` is false:

| Status | Code | Cause |
|---|---|---|
| 401 | `claude.auth.unauthenticated` | A missing claim that is not the device, a malformed claim, or an `Authorization` header |
| 403 | `claude.account.unmapped` | The Platform user is not in the mapping |
| 400 | `claude.request.invalid` | Wrong content type, or bytes that differ from the declared identity |
| 413 | `claude.request.too_large` | The archive passes the limit |
| 405 | `claude.request.method_not_allowed` | Any method but `POST`, for example `PUT` |
| 500 | `claude.server.internal` | The archive could not be stored or recorded |

Tests: `crates/claude-archive/tests/receipt.rs`, `crates/claude-archive/tests/platform_account.rs`,
`services/claude-archive/tests/admin.rs`, `services/claude-archive/tests/boot.rs`.
