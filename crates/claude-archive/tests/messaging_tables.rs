//! The inbox of `schema.sql` is the table that `ratatoskr-service-runtime` reads and writes. The
//! crate never applies its definition, so a new revision of it must be copied.

#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use ratatoskr_claude_archive::test_support::TestDatabase;
use ratatoskr_service_runtime::SchemaName;
use sqlx::AssertSqlSafe;

/// The columns, the constraints and the indexes of the inbox in `schema`, without its name.
async fn inbox(pool: &sqlx::PgPool, schema: &str) -> Vec<String> {
    let lines: Vec<String> = sqlx::query_scalar(
        "select format('column %s %s null=%s default=%s', column_name, data_type, is_nullable,
                       column_default)
           from information_schema.columns where table_schema = $1 and table_name = 'inbox'
         union all
         select format('constraint %s %s', c.conname, pg_get_constraintdef(c.oid))
           from pg_constraint c join pg_class r on r.oid = c.conrelid
          where r.relnamespace = $1::regnamespace and r.relname = 'inbox'
         union all
         select indexdef from pg_indexes where schemaname = $1 and tablename = 'inbox'
         order by 1",
    )
    .bind(schema)
    .fetch_all(pool)
    .await
    .expect("the catalogue is readable");
    lines
        .into_iter()
        .map(|line| line.replace(&format!("{schema}."), ""))
        .collect()
}

#[tokio::test]
async fn the_schema_holds_the_inbox_of_the_runtime_crate() {
    let db = TestDatabase::create().await.expect("a disposable database");
    let reference = SchemaName::parse("reference").expect("the name is plain");
    sqlx::raw_sql(AssertSqlSafe(format!(
        "create schema {reference}; {}",
        reference.table_definitions()
    )))
    .execute(db.database.pool())
    .await
    .expect("the definition of the crate applies");
    let stored = inbox(db.database.pool(), "claude_archive").await;
    let wanted = inbox(db.database.pool(), "reference").await;
    db.cleanup().await.expect("cleanup succeeds");

    assert!(wanted.len() > 5, "the reference table exists: {wanted:?}");
    assert_eq!(stored, wanted);
}
