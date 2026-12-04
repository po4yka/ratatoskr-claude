## Why

`apply_schema` holds the advisory lock `SCHEMA_LOCK = 0x7261_7461_736b_7206` while it decides and applies the schema. `ratatoskr-threads` holds the same key for its own schema application. All services share one PostgreSQL database
(`ratatoskr-workspace/docs/DEPLOYMENT_TARGET.md`), and an advisory lock is scoped to a database, so
the two services can wait for each other. The comment on the constant says "ordinal 06 belongs to this repository". That is false: threads took the ordinal first. Threads held the key first (commit `d30ac84`, 2026-08-25 21:19 +0400); this service copied it about 90 minutes later (commit `f8dac24`).

## What Changes

- `SCHEMA_LOCK` becomes `0x7261_7461_636c_6101`, the ASCII of `ratacla` followed by `01`, in the
  same form as the keys of Vault, Sites, Notes and Telegram. No fixed key in the fleet survey equals it.
- The comment states the real guarantee: the key differs from the keys the fleet held on
  2026-12-04, and a test checks that.
- The other locks of this service use `hashtextextended` keys and do not change.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `claude-archive-schema`: the service does not wait on an advisory lock that another service holds in the
  shared database.

## Impact

- `crates/claude-archive/src/database.rs`: the constant and its comment.
- New test `another_services_advisory_lock_does_not_block_the_schema` in `crates/claude-archive/tests/schema.rs`.
- No schema, contract, configuration, or provider change. No change in `ratatoskr-threads`.
- During one rollout, an old process of this service and a new one hold different keys, so they do
  not exclude each other. This matters only on an empty database, where both could try to create
  the schema at the same time. Each application is one transaction, so the loser fails its startup
  and leaves nothing behind; its next start finds the schema present.
