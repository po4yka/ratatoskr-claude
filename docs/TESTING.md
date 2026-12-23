# Claude archive testing strategy

Synthetic fixtures cover personal/org exports, projects/instructions, Project Knowledge, branches, files, Artifacts with versions, external references, unknown records, missing/orphan relations, duplicates, malformed/large archives, and partial assets.

Required tests:

- Hash/idempotent intake, import-state idempotency, crash recovery, archive path/symlink/count/size/decompression/MIME limits.
- Personal and organization schema detection, parser version and unknown preservation.
- Project/instruction/knowledge/conversation graph (branches, edits, cycles, orphans, duplicates) and Artifact version reconciliation with content hashes.
- Heterogeneous content parts, asset hashing and missing references.
- External reference local-backed-up truthfulness.
- Completeness and missing/access/deletion semantics.
- Deterministic portable export, manifest, collisions and safe paths/viewers.
- Privacy deletion, authorization, schema initialization, outbox/inbox, redacted telemetry.
- Compliance cursor/redelivery/organization-isolation/auth with fakes, when an adapter exists.
- Workspace flows F1 and F6 (`integration/native` in `ratatoskr-workspace`) for the upload through Edge and the privacy deletion.

No real personal export is committed; sanitized owner fixtures need explicit review. The complete
owner-only discovery, minimization, review, admission, golden, and source-disposition process is in
[`testing/OWNER_FIXTURE_DISCOVERY.md`](testing/OWNER_FIXTURE_DISCOVERY.md).

## Test-first

A change is planned before it is built, and the plan is a task list in which behaviour arrives in
pairs: one task adds a failing test, the next makes it pass. `openspec/config.yaml` carries that
rule, which is what puts it into every planning and implementation request rather than only into this
document.

The loop:

1. Write the test the scenario names. Run it. Confirm it fails, and read the failure — a test that
   fails because it does not compile has proved nothing about the behaviour.
2. Write the smallest change that makes it pass. Run it again.
3. Refactor only once it is green, adding no test and changing no behaviour.

Two checks stand behind this, and neither of them can see the order:

- `openspec validate --archived`, in `.github/workflows/openspec.yml`, fails when a change was
  archived with a task left unticked.
- A step in `.github/workflows/fleet.yml` fails when this repository holds a manifest and a `ci.yml`
  that never runs a test.

`ratatoskr-workspace/docs/QUALITY_GATES.md` records why the order itself is not checkable, rather
than leaving the gap to be discovered.
