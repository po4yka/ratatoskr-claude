//! The `claude_archive` schema contract: inventory, boundary, and identity
//! constraints, proven against disposable databases created from the one
//! definition file.
//!
//! Harness helpers run outside `#[test]` bodies, so the suite-wide test
//! allowances do not reach them; this file states that once instead of
//! scattering per-function expectations.
#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use std::collections::BTreeSet;

use sqlx::Row as _;
use uuid::Uuid;

use ratatoskr_claude_archive::test_support::TestDatabase;

/// The tables the service owns, from the AGENTS.md conceptual data list.
const OWNED_TABLES: [&str; 34] = [
    "database_origin",
    "accounts",
    "organizations",
    "exports",
    "import_runs",
    "platform_operation_imports",
    "projects",
    "project_sources",
    "conversations",
    "messages",
    "operation_cancels",
    "message_relations",
    "content_parts",
    "artifacts",
    "artifact_versions",
    "external_references",
    "backup_status_audits",
    "assets",
    "revisions",
    "tombstones",
    "completeness_reports",
    "export_observations",
    "entity_versions",
    "extracted_artifacts",
    "portable_exports",
    "privacy_deletion_requests",
    "privacy_deletion_items",
    "privacy_deletion_audits",
    "reparse_runs",
    "parser_migration_reports",
    "outbox_events",
    "announced_subjects",
    "knowledge_analysis_links",
    "inbox",
];

const LIFECYCLE_TABLES: [&str; 8] = [
    "export_observations",
    "extracted_artifacts",
    "portable_exports",
    "privacy_deletion_requests",
    "privacy_deletion_items",
    "privacy_deletion_audits",
    "reparse_runs",
    "parser_migration_reports",
];

async fn table_inventory(pool: &sqlx::PgPool) -> BTreeSet<String> {
    let rows = sqlx::query(
        "select table_name from information_schema.tables
         where table_schema = 'claude_archive' and table_type = 'BASE TABLE'",
    )
    .fetch_all(pool)
    .await
    .expect("the catalog query succeeds");
    rows.into_iter()
        .map(|row| row.get::<String, _>(0))
        .collect()
}

async fn column_inventory(pool: &sqlx::PgPool, table: &str) -> BTreeSet<String> {
    let rows = sqlx::query(
        "select column_name from information_schema.columns
         where table_schema = 'claude_archive' and table_name = $1",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .expect("the column catalog query succeeds");
    rows.into_iter()
        .map(|row| row.get::<String, _>(0))
        .collect()
}

async fn assert_lifecycle_columns(pool: &sqlx::PgPool) {
    for (relation, required_columns) in [
        (
            "export_observations",
            &["export_id", "subject_kind", "subject_id", "content_digest"][..],
        ),
        (
            "extracted_artifacts",
            &["export_id", "blob_ref", "content_hash"][..],
        ),
        (
            "portable_exports",
            &[
                "portable_export_id",
                "tenant_ref",
                "state",
                "manifest_hash",
                "correlation_id",
            ][..],
        ),
        (
            "privacy_deletion_requests",
            &[
                "request_id",
                "tenant_ref",
                "request_key",
                "scope_kind",
                "state",
                "correlation_id",
            ][..],
        ),
        (
            "privacy_deletion_items",
            &["request_id", "item_kind", "subject_id", "state"][..],
        ),
        (
            "privacy_deletion_audits",
            &[
                "request_id",
                "scope_kind",
                "category_counts",
                "correlation_id",
                "outcome",
                "evidence_blob_ref",
            ][..],
        ),
        (
            "reparse_runs",
            &[
                "reparse_run_id",
                "tenant_ref",
                "export_id",
                "parser_name",
                "parser_version",
                "plan_fingerprint",
                "dry_run",
                "state",
            ][..],
        ),
        (
            "parser_migration_reports",
            &[
                "migration_report_id",
                "tenant_ref",
                "parser_name",
                "parser_version",
                "plan_fingerprint",
                "state",
                "report",
            ][..],
        ),
    ] {
        let columns = column_inventory(pool, relation).await;
        for column in required_columns {
            assert!(
                columns.contains(*column),
                "{relation} must expose the {column} column"
            );
        }
    }
}

async fn assert_lifecycle_constraints(pool: &sqlx::PgPool) {
    let constraints = sqlx::query(
        "select table_name, constraint_type
         from information_schema.table_constraints
         where constraint_schema = 'claude_archive' and table_name = any($1)",
    )
    .bind(LIFECYCLE_TABLES.as_slice())
    .fetch_all(pool)
    .await
    .expect("the constraint catalog query succeeds");
    for relation in LIFECYCLE_TABLES {
        let kinds: BTreeSet<String> = constraints
            .iter()
            .filter(|row| row.get::<String, _>("table_name") == relation)
            .map(|row| row.get::<String, _>("constraint_type"))
            .collect();
        assert!(
            kinds.contains("PRIMARY KEY"),
            "{relation} needs a primary key"
        );
        assert!(kinds.contains("CHECK"), "{relation} needs closed checks");
    }
}

async fn assert_privacy_tombstone_deduplication(pool: &sqlx::PgPool) {
    let index: Option<String> = sqlx::query_scalar(
        "select indexdef from pg_indexes
         where schemaname = 'claude_archive'
           and tablename = 'outbox_events'
           and indexdef ilike '%unique%'
           and indexdef like '%ai_archive.subject.tombstoned.v1%'
         limit 1",
    )
    .fetch_optional(pool)
    .await
    .expect("the outbox index catalog query succeeds");
    assert!(
        index.is_some(),
        "privacy deletion needs outbox tombstone uniqueness"
    );
}

#[tokio::test]
async fn fresh_database_provisions_every_owned_table() {
    let db = TestDatabase::create()
        .await
        .expect("a fresh disposable database applies the definition");

    let inventory = table_inventory(db.database.pool()).await;
    let expected: BTreeSet<String> = OWNED_TABLES.iter().map(ToString::to_string).collect();
    assert_eq!(
        inventory, expected,
        "the definition provisions exactly the owned tables"
    );

    db.cleanup().await.expect("cleanup succeeds");
}

#[tokio::test]
async fn second_database_has_same_inventory() {
    let first = TestDatabase::create()
        .await
        .expect("the first database provisions");
    let second = TestDatabase::create()
        .await
        .expect("an independent second database provisions");

    let a = table_inventory(first.database.pool()).await;
    let b = table_inventory(second.database.pool()).await;
    assert_eq!(a, b, "independent databases expose the same inventory");
    assert_eq!(a.len(), OWNED_TABLES.len());

    first.cleanup().await.expect("first cleanup succeeds");
    second.cleanup().await.expect("second cleanup succeeds");
}

#[tokio::test]
async fn artifact_versions_retain_provider_lineage_evidence() {
    let db = TestDatabase::create()
        .await
        .expect("a fresh disposable database applies the definition");

    let columns = column_inventory(db.database.pool(), "artifact_versions").await;
    for expected in [
        "artifact_id",
        "external_version_id",
        "previous_external_version_id",
        "blob_ref",
        "content_hash",
        "raw_record",
    ] {
        assert!(
            columns.contains(expected),
            "Artifact-version lineage needs the {expected} column"
        );
    }

    db.cleanup().await.expect("cleanup succeeds");
}

#[tokio::test]
async fn fresh_schema_exposes_backup_status_and_transition_audits() {
    let db = TestDatabase::create()
        .await
        .expect("a fresh disposable database applies the definition");
    let pool = db.database.pool();
    let inventory = table_inventory(pool).await;

    for table in ["external_references", "backup_status_audits"] {
        assert!(
            inventory.contains(table),
            "backup status requires the {table} table"
        );
    }
    for table in ["projects", "conversations", "artifacts"] {
        let columns = column_inventory(pool, table).await;
        assert!(
            columns.contains("local_backup_status"),
            "{table} must expose its evidence-derived local backup status"
        );
    }
    let audit_columns = column_inventory(pool, "backup_status_audits").await;
    for column in [
        "reference_id",
        "external_entity_id",
        "previous_status",
        "new_status",
        "evidence_kind",
        "observed_at",
    ] {
        assert!(
            audit_columns.contains(column),
            "backup-status audit requires the {column} column"
        );
    }

    db.cleanup().await.expect("cleanup succeeds");
}

#[tokio::test]
async fn schema_exposes_portable_privacy_reparse_and_provenance_relations() {
    let db = TestDatabase::create()
        .await
        .expect("a fresh disposable database applies the definition");
    db.database
        .apply_schema()
        .await
        .expect("the current definition applies idempotently a second time");
    let pool = db.database.pool();

    let inventory = table_inventory(pool).await;
    let missing_relations: Vec<&str> = LIFECYCLE_TABLES
        .iter()
        .copied()
        .filter(|relation| !inventory.contains(*relation))
        .collect();
    assert!(
        missing_relations.is_empty(),
        "the current schema is missing lifecycle relations: {missing_relations:?}"
    );
    assert_lifecycle_columns(pool).await;
    assert_lifecycle_constraints(pool).await;
    assert_privacy_tombstone_deduplication(pool).await;

    db.cleanup().await.expect("cleanup succeeds");
}

/// The projection reads the latest fact of one subject on every import, once per subject, so the
/// lookup must be an index probe and not a scan of the whole outbox.
#[tokio::test]
async fn the_latest_fact_lookup_of_a_subject_has_an_index() {
    let db = TestDatabase::create()
        .await
        .expect("a disposable database applies the definition");
    let index: Option<String> = sqlx::query_scalar(
        "select indexdef from pg_indexes
         where schemaname = 'claude_archive' and tablename = 'outbox_events'
           and indexdef like '%(tenant_ref, aggregate_type, aggregate_id, occurred_at DESC)%'
         limit 1",
    )
    .fetch_optional(db.database.pool())
    .await
    .expect("the outbox index catalog query succeeds");
    db.cleanup().await.expect("cleanup succeeds");

    assert!(
        index.is_some(),
        "the latest fact of a subject is found by tenant, aggregate and newest occurrence"
    );
}

#[tokio::test]
async fn duplicate_archive_hash_rejected() {
    let db = TestDatabase::create()
        .await
        .expect("a disposable database applies the definition");
    let pool = db.database.pool();
    let account_id = Uuid::now_v7();

    let insert_export = |export_id: Uuid, hash: Vec<u8>| {
        let pool = pool.clone();
        async move {
            sqlx::query(
                "insert into claude_archive.exports
                     (export_id, ai_archive_id, account_ref, acquisition, archive_hash, blob_ref, byte_size, received_at)
                 values ($1, $2, $3, 'consumer_export', $4, 'sha256/aa/bb', 10, now())",
            )
            .bind(export_id)
            .bind(Uuid::now_v7())
            .bind(account_id)
            .bind(hash)
            .execute(&pool)
            .await
        }
    };

    sqlx::query(
        "insert into claude_archive.accounts (account_id, external_account_id) values ($1, $2)",
    )
    .bind(account_id)
    .bind("acct-dup-hash")
    .execute(pool)
    .await
    .expect("the account inserts");

    insert_export(Uuid::now_v7(), vec![1, 2, 3])
        .await
        .expect("the first export with a given archive hash inserts");
    let refused = insert_export(Uuid::now_v7(), vec![1, 2, 3]).await;
    assert!(
        refused.is_err(),
        "a second export row with the same archive content hash must violate uniqueness"
    );

    db.cleanup().await.expect("cleanup succeeds");
}

#[tokio::test]
async fn duplicate_conversation_external_id_within_account_rejected() {
    let db = TestDatabase::create()
        .await
        .expect("a disposable database applies the definition");
    let pool = db.database.pool();

    let account_id = Uuid::now_v7();
    sqlx::query(
        "insert into claude_archive.accounts (account_id, external_account_id) values ($1, $2)",
    )
    .bind(account_id)
    .bind("acct-dup-conv")
    .execute(pool)
    .await
    .expect("the account inserts");

    for attempt in 0..2 {
        let inserted = sqlx::query(
            "insert into claude_archive.conversations
                 (conversation_id, account_id, external_conversation_id, upstream_state)
             values ($1, $2, 'chat-same-id', 'present')",
        )
        .bind(Uuid::now_v7())
        .bind(account_id)
        .execute(pool)
        .await;
        if attempt == 0 {
            inserted.expect("the first conversation with an identity inserts");
        } else {
            assert!(
                inserted.is_err(),
                "a duplicate conversation external id inside one account must violate uniqueness"
            );
        }
    }

    // The same identity under a DIFFERENT account is not a collision.
    let other_account = Uuid::now_v7();
    sqlx::query(
        "insert into claude_archive.accounts (account_id, external_account_id) values ($1, $2)",
    )
    .bind(other_account)
    .bind("acct-other")
    .execute(pool)
    .await
    .expect("the second account inserts");
    sqlx::query(
        "insert into claude_archive.conversations
             (conversation_id, account_id, external_conversation_id, upstream_state)
         values ($1, $2, 'chat-same-id', 'present')",
    )
    .bind(Uuid::now_v7())
    .bind(other_account)
    .execute(pool)
    .await
    .expect("scoping makes the same provider id distinct across accounts");

    db.cleanup().await.expect("cleanup succeeds");
}

#[tokio::test]
async fn definition_creates_nothing_outside_claude_archive() {
    let db = TestDatabase::create()
        .await
        .expect("a disposable database applies the definition");
    let pool = db.database.pool();

    let rows = sqlx::query(
        "select table_schema, table_name from information_schema.tables
         where table_schema not in ('pg_catalog', 'information_schema')
           and table_type = 'BASE TABLE'",
    )
    .fetch_all(pool)
    .await
    .expect("the catalog query succeeds");
    assert!(
        !rows.is_empty(),
        "the definition creates the owned tables in the first place"
    );
    for row in rows {
        assert_eq!(
            row.get::<String, _>("table_schema"),
            "claude_archive",
            "no table appears outside the owned schema"
        );
    }

    // Every foreign key resolves inside the schema: no cross-schema edge.
    let fk_rows = sqlx::query(
        "select distinct ccu.table_schema as referenced_schema
         from information_schema.table_constraints tc
         join information_schema.constraint_column_usage ccu
           on tc.constraint_name = ccu.constraint_name
          and tc.constraint_schema = ccu.constraint_schema
         where tc.constraint_type = 'FOREIGN KEY'
           and tc.constraint_schema = 'claude_archive'",
    )
    .fetch_all(pool)
    .await
    .expect("the constraint query succeeds");
    for row in fk_rows {
        assert_eq!(
            row.get::<String, _>("referenced_schema"),
            "claude_archive",
            "no foreign key crosses the schema boundary"
        );
    }

    db.cleanup().await.expect("cleanup succeeds");
}

/// The single-`bigint` advisory-lock keys the other Ratatoskr services hold, as surveyed across the
/// fleet on 2026-12-04. All services share one database, so a service that holds one of these keys
/// must not stop this one from applying its schema.
const OTHER_SERVICES_LOCK_KEYS: [i64; 15] = [
    0x7261_7461_736b_7201,     // platform schema
    0x7261_7461_736b_7202,     // extractor schema
    0x7261_7461_736b_7203,     // github schema
    0x7261_7461_736b_7204,     // knowledge schema
    0x7261_7461_736b_7205,     // instagram schema
    0x7261_7461_736b_7206,     // threads schema
    0x7261_7461_7468_7202,     // threads relation
    0x7261_7461_6368_6101,     // chatgpt schema
    0x7261_7461_7465_6c01,     // telegram schema
    0x7261_7461_7369_7401,     // sites schema
    0x7261_7461_6e6f_7401,     // notes schema
    0x7261_7461_7661_7501,     // vault schema
    0x7261_7461_7661_7504,     // vault mirror lifecycle
    0x596f_7574_7562_654d,     // extractor media budget
    6_941_023_317_588_530_517, // x schema
];

/// Another service that holds its own advisory-lock key does not block this schema application.
#[tokio::test]
async fn another_services_advisory_lock_does_not_block_the_schema() {
    let db = TestDatabase::create_raw()
        .await
        .expect("a fresh disposable database is created");

    // A separate session in the same database holds every other service's key, the way a
    // neighbour's long `apply_schema` or claim would. Advisory locks are scoped to a database, so
    // the keys must be held in the one this test applies to.
    let neighbour = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&ratatoskr_claude_archive::test_support::database_url(
            db.name(),
        ))
        .await
        .expect("the disposable database is connectable");
    let mut held = neighbour.acquire().await.expect("a connection is free");
    sqlx::query("select pg_advisory_lock(key) from unnest($1::bigint[]) as key")
        .bind(OTHER_SERVICES_LOCK_KEYS.as_slice())
        .execute(&mut *held)
        .await
        .expect("the neighbour takes its keys");

    let applied = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        db.database.apply_schema(),
    )
    .await;

    drop(held);
    neighbour.close().await;
    db.cleanup().await.expect("cleanup succeeds");

    applied
        .expect("apply_schema must not wait on another service's advisory-lock key")
        .expect("the schema applies");
}

/// No data of an earlier system is imported, so no mode names one.
#[tokio::test]
async fn the_code_and_the_schema_know_the_same_acquisition_modes() {
    let database = TestDatabase::create().await.expect("a disposable database");
    let check: String = sqlx::query_scalar(
        "select pg_get_constraintdef(oid) from pg_constraint
         where conname = 'exports_acquisition_check'",
    )
    .fetch_one(database.database.pool())
    .await
    .expect("the check is readable");
    database.cleanup().await.expect("cleanup succeeds");
    // The definition quotes each value as 'value'::text.
    let allowed: Vec<&str> = check.split('\'').skip(1).step_by(2).collect();

    assert_eq!(
        allowed,
        [
            "consumer_export",
            "organization_export",
            "compliance_api",
            "manual_conversation_capture"
        ]
    );
    for mode in allowed {
        assert_eq!(
            ratatoskr_claude_archive::AcquisitionMode::parse(mode)
                .map(ratatoskr_claude_archive::AcquisitionMode::as_str),
            Some(mode)
        );
    }
    assert_eq!(
        ratatoskr_claude_archive::AcquisitionMode::parse("legacy_import"),
        None
    );
}
