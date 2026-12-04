## Context

Advisory-lock keys in the single-`bigint` space, as found with `git grep` for `pg_advisory` and the
key constants in every fleet repository at `origin/main` on 2026-12-04:

| Key | Holder on 2026-12-04, before this change |
|---|---|
| `0x7261_7461_736b_7201` | platform schema, chatgpt schema |
| `0x7261_7461_736b_7202` | extractor schema |
| `0x7261_7461_736b_7203` | github schema |
| `0x7261_7461_736b_7204` | knowledge schema, threads relation lock |
| `0x7261_7461_736b_7205` | instagram schema |
| `0x7261_7461_736b_7206` | threads schema, claude schema |
| `0x7261_7461_7465_6c01` | telegram schema |
| `0x7261_7461_7369_7401` | sites schema |
| `0x7261_7461_6e6f_7401` | notes schema |
| `0x7261_7461_7661_7501`, `…7504` | vault schema, vault mirror lifecycle |
| `0x596f_7574_7562_654d` | extractor media budget |
| `6_941_023_317_588_530_517` | x schema |

The same change gives three services new keys: chatgpt schema `0x7261_7461_6368_6101` (`ratacha` +
`01`), claude schema `0x7261_7461_636c_6101` (`ratacla` + `01`), and threads relation lock
`0x7261_7461_7468_7202` (`ratathr` + `02`). Each test holds the other two as well, so the three new
keys are checked against each other. No repository held any of them before.

Many other locks use `hashtextextended(<text>, 0)` keys. Those are hashes of service-specific text,
so a collision with a fixed key is possible but improbable. Telegram's outbound claim lock uses the
two-`int4` space, which `PostgreSQL` keeps apart from the `bigint` space.

## Goals / Non-Goals

**Goals:**
- This service's `SCHEMA_LOCK` no longer matches any other service's key.
- A test fails if the key matches one of the surveyed keys again.

**Non-Goals:**
- A fleet-wide registry of advisory-lock keys.
- The other collisions in the table. Each belongs to the repository that copied the key, and the
  same changeset fixes it there.

## Decisions

- **This service changes, not `ratatoskr-threads`.** Threads held the key first (commit `d30ac84`, 2026-08-25 21:19 +0400); this service copied it about 90 minutes later (commit `f8dac24`). The repository that copied the key
  changes.
- **The value `0x7261_7461_636c_6101` (`ratacla` + `01`).** The `rataskr` + counter form is the
  one that collided, because two services took the same counter. A service-name form, which Vault,
  Sites, Notes and Telegram already use, cannot repeat unless two services share a name prefix.
- **The test holds every surveyed key of the other services, not only the colliding one.** It costs
  nothing more and also catches a future edit that picks another taken key. It holds the keys in the
  test's own database, because an advisory lock is scoped to a database.

## Risks / Trade-offs

- [The surveyed list goes stale when another service adds a key] → The comment on the constant
  says that a new key must be checked against the list, and names the test that holds it.
- [Old and new processes do not exclude each other during one rollout] → See `proposal.md`.
