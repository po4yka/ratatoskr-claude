# Owner fixture discovery

How a real Claude export, authorized by its owner, becomes a reviewed synthetic test fixture without private
data reaching Git. The procedure is in
[`../testing/OWNER_FIXTURE_DISCOVERY.md`](../testing/OWNER_FIXTURE_DISCOVERY.md).

## The private source

- A real export is accepted only through a private, owner-controlled location, after explicit authorization
  for parser discovery.
- Acquisition mode, receive time, digest, schema signals, access scope and disposition are recorded outside
  Git.
- The original archive, conversations, filenames, account or organization ids, project knowledge, Artifact
  content and embedded assets are never copied into the repository.

## The derived fixture

- The export first passes the production hostile-input inspector in private storage.
- The fixture keeps the smallest structure that exercises each observed variant. Content and ids are
  synthetic; order and unknown variants stay where they matter.
- Compared with the source it gives the same schema signals, parser choice, record variants and relationship
  shape, and holds no source value.
- Its non-sensitive manifest links the private evidence record to the decision. Ordinary test output never
  shows the private digest.

## Admission

- `fixture-admit --candidate PATH` reads the candidate and changes nothing. It prints `admitted`, or
  `rejected` with content-free finding codes and a non-zero exit.
- The manifest must record that every gate passed: consent, license, secret scan, personal-data scan, path
  safety, deterministic comparison, independent review and owner approval. One missing gate rejects.
- A raw archive, a link or special file, a secret or an owner identifier, an unlisted file, or an observed
  structure that differs from the expected one also rejects. A rejected candidate changes neither the golden
  fixtures nor the parser support.
- Golden output changes only by an explicit, reviewed update.

## Support claims

- The evidence for the [Claude consumer export](claude-consumer-export.md) is public: descriptions of its files
  and fields, and fixtures written by hand from them. The parser claims that shape and nothing more. No real
  export was read, so the first import of the owner is the proof, and its completeness report names what the
  descriptions missed.
- A difference that a real import shows becomes a fixture only by the procedure above.
- A schema without public evidence stays unsupported until an admitted golden exercises its detector and
  parser, including unknown-record preservation and the completeness output. The import then fails and keeps the
  raw archive.
- A new incompatible shape starts a new private discovery record. It never widens an existing parser
  declaration silently.

Tests: `crates/claude-archive/tests/fixture_admission.rs`.
