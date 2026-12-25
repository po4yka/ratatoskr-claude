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

## Blobs that no row names

A process can end between the commit or the rollback of its work and the erasure of the bytes that the work left, and
an erasure can fail. A deletion does not find such a blob, because no row names it. So the service looks through its
store at every start and then every 24 hours.

| File | Erased when |
|---|---|
| A blob that no row names | It was not written for 1 day |
| A raw archive that no row names, which is any blob that begins like a ZIP | 31 days after a pass of this database saw it first |
| A file of an upload in `staging` | It was not written for 1 day |
| A blob from before the database was created | Never |
| A file or a folder with a name that this store does not write | Never |

- The month is the retention of a raw archive without a row. It is for a restore: after a backup is restored, the
  database does not know the archives that came after the backup, and nothing can make them again. Everything else can
  be read from its archive again. An operator who restores a backup has at least 30 days to copy the files or to send
  the archives again, however old the backup is.
- `claude_archive.database_origin` holds when the last complete pass began, and a restored database holds the time from
  its backup. A raw archive without a row that was written later is new to the database: the pass sets its file time to
  its own start. All others go by the file time. When a pass stops early or cannot read or renew such a file, the time
  stays as it was, and the next pass renews them again.
- A pass looks at no file of the last day. So a raw archive that came within a day before a pass can count from its
  file time, which is why the limit has one day more than the month.
- The same row holds the time when the database was created. A new database over an old store
  erases nothing of it.
- The pass reads the names of one folder at a time and looks up 100 blobs at once, without a lock. Those that no row
  names go through the erasure protocol, 100 in one transaction at most. It takes the erasure gate alone and the lock
  of each digest, and then looks at the rows and at the age again. So it waits for a running import, whatever the age of
  its blobs.
- One check decides whether a row names a blob, for the pass, a deletion and an import. It reads every column of the
  schema that names one, the evidence of a deletion included. Only the items of a deletion do not count, because they
  name what it erases.
- Bytes that are stored again under an existing file make the file new.
- An upload in progress writes to its file all the time, and nothing reads a staging file after a restart.
- A damaged blob is not erased and is counted as failed. The pass goes on with the others.
- Each pass logs `blob sweep finished` with the numbers `erased`, `erased_staging`, `raw_archives_without_row`, `failed`,
  `unrecognized` and `older_than_database`, without a digest or a path. `claude_archive_swept_blobs_total` counts the
  erased blobs. A pass that the database or the store stops logs `blob sweep deferred`, and the next one looks again.

Tests: `crates/claude-archive/tests/blob_sweep.rs`, `services/claude-archive/tests/blob_sweep.rs`,
`crates/claude-archive/tests/blob_store.rs`, `crates/claude-archive/tests/privacy_deletion.rs`.
