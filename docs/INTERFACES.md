# Claude archive interfaces

## Inbound

Platform archive receipt (from a device or a browser session), import/retry/cancel/reparse, portable export, privacy delete, optional organization/Compliance cursor/pull commands, and operation context.

`POST /internal/library/restatements` on the receipt listener, with which Edge on the same host has one unchanged
[source stated again](specs/claude-knowledge-events.md#restatement). No public path of Edge maps to it.

## Outbound

Export/import/completeness, project/knowledge/conversation/Artifact/file/reference upsert, snapshot/access status, privacy-deletion, and Knowledge indexing events plus safe progress/results.

## Internal boundaries

- `ArchiveInspector` and `ArchiveExtractor`: inventory, limits, extraction into the BlobStore, structure signals.
- `ParserRegistry`: acquisition/schema -> versioned parser.
- `ArtifactReconciler`: immutable Artifact-version chains across exports.
- `external_reference` module: local-backed-up status of Claude projects, conversations and Artifacts. A resolver for GitHub and Drive sources is planned; their owning services keep the content.
- `PortableArchiveExporter`: deterministic manifest, JSON/Markdown/files/Artifacts.
- planned Compliance adapter with independent auth/cursor policy.

Errors distinguish archive/limits/schema/parser/relation/asset/reference/completeness/storage/privacy/Compliance failures without exposing content.
