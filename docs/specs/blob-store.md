# Blob store

The local content-addressed store of this service. Other repositories see only the reference, which follows
the workspace `blob-references` contract, so no shared blob service is needed.

## Storing

- An object lives under the configured root at a path derived only from the SHA-256 of its bytes. The store
  never reads or writes outside that root.
- The reference carries this service as owner, the algorithm `sha256`, the lowercase hex digest, the media
  type the caller declared and the exact byte length.
- Identical bytes give the same reference and one object. Different bytes give different references.
- Objects are immutable. A write that would change an existing object fails and leaves it as it was.
- A stream is read in bounded chunks and hashed on the way. It gives the same reference as the buffered
  path. It is refused when it passes the caller's maximum (the limit is named) or carries no bytes, and it
  then leaves no object and no staging file.

## Reading

A read returns exactly the stored bytes. When the bytes at the reference no longer hash to the recorded
digest, the read fails with an integrity error.

## Erasing

- Erasure takes one exact, locally owned reference and is idempotent: an absent object is a success. It
  touches nothing but that content address.
- It refuses a foreign owner, an unsupported algorithm, a malformed digest and a target that resolves
  outside the object root, and deletes nothing.
- Privacy deletion erases only after a fresh check that no retained raw archive, extracted artifact,
  normalized asset or other remaining row references the address. A shared object stays, is recorded as
  `retain_shared`, and still verifies for the other tenant. See [privacy deletion](privacy-deletion.md).

Tests: `crates/claude-archive/tests/blob_store.rs`, `crates/claude-archive/tests/privacy_deletion.rs`.
