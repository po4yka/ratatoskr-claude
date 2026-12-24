# Artifact archive projection

How Claude Artifacts and their versions are kept, and how they are written out without executing,
flattening or misrepresenting content.

## Identity and versions

- An Artifact keeps its provider identity, type, optional title and language, its project, conversation or
  message owner when the export names one, the parser stamp and the raw record.
- Every observed version is a separate immutable record with the provider revision id and, when supplied,
  its predecessor. An available payload goes through the blob store and is exposed only as a verified
  `BlobRef` with hash and length. A payload that is text of the export itself is covered by the verified digest of
  the raw archive and needs no declared digest.
- Snapshots reconcile by Artifact identity and version identity. A repeated observation adds nothing, a
  changed version is added beside the earlier ones, and a replay gives the same chain.
- An Artifact that is absent from a later snapshot is not deleted, and no version is removed.

## Portable output

- Each Artifact and version has a normalized JSON record with its `BlobRef`, provenance, predecessor and
  rendering status.
- A rendered copy exists only for `text/plain` and `text/markdown` with a verified UTF-8 payload. Active
  HTML is never rendered, nothing is executed, and no representation is invented for another type.
- Anything else keeps its raw evidence and is marked `unrenderable` with a reason:
  `unsupported_artifact_type`, `unsupported_artifact_media_type`, `payload_not_verified` or
  `payload_not_utf8`.
- Records, versions, paths and object fields have a fixed order. The same input gives identical bytes, with
  no timestamp, random id, host path or process-dependent order.

Tests: `crates/claude-archive/tests/artifacts.rs`, `crates/claude-archive/tests/artifact_portable.rs`,
`crates/claude-archive/tests/artifact_identity.rs`.
