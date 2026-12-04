## 1. The lock key is the service's own

- [x] 1.1 RED: add `another_services_advisory_lock_does_not_block_the_schema` to `crates/claude-archive/tests/schema.rs`; another session holds every surveyed key of the other services, and the operation must finish within 10 seconds; run only this test and confirm it fails with `Elapsed`, because `ratatoskr-threads`'s key `0x7261_7461_736b_7206` is in the list
- [x] 1.2 GREEN: set `SCHEMA_LOCK` in `crates/claude-archive/src/database.rs` to `0x7261_7461_636c_6101` and replace the comment with the real guarantee; rerun 1.1 and observe green

## 2. Gate

- [x] 2.1 Run the complete `DEVELOPMENT.md` gate, `cargo deny check`, and `openspec validate separate-schema-lock-key --strict`, and observe green
