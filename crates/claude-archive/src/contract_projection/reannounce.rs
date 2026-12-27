//! Facts for the subjects a deletion keeps (XR-021 CONTRACTS.md S07).
//!
//! A project, conversation or Artifact is announced under the archive of the export that first saw
//! it, and a later export that sees the same record announces nothing. When a deletion tombstones
//! that archive, Knowledge drops everything announced under it, including what a retained export
//! still holds. Each such survivor is announced again as an update whose provenance names the
//! earliest retained export that presented the content the survivor holds now, stamped after the
//! tombstone so the pump publishes it afterwards.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::loaders::{
    ARCHIVE_IMPORTED, ARTIFACT_ADDED, ARTIFACT_UPDATED, ArtifactScope, CONVERSATION_ADDED,
    CONVERSATION_UPDATED, PROJECT_ADDED, PROJECT_UPDATED, ProjectRecord, fact_ids, load_artifacts,
    load_conversations, load_projects, timestamp_text,
};
use super::*;
use crate::announced_subjects;
use crate::stream_erasure::{ErasureRequest, drop_published_fact_rows};
use crate::{DigestAlgorithm, MediaType};

/// The rows a deletion keeps because an export that stays observed them.
#[derive(Debug, Default)]
pub(crate) struct Survivors {
    pub(crate) projects: Vec<Uuid>,
    pub(crate) conversations: Vec<Uuid>,
    pub(crate) artifacts: Vec<Uuid>,
}

impl Survivors {
    pub(crate) fn is_empty(&self) -> bool {
        self.projects.is_empty() && self.conversations.is_empty() && self.artifacts.is_empty()
    }
}

/// The deletion whose survivors are announced again.
pub(crate) struct Deletion<'a> {
    /// The archives the deletion tombstones.
    pub(crate) archives: &'a [Uuid],
    /// The instant of the archive tombstones; every fact is stamped after it.
    pub(crate) tombstoned_at: WireTimestamp,
    /// The request on whose behalf published facts that are replaced or dropped are erased from
    /// the stream (XR-021 CONTRACTS.md R5-12 rule 3).
    pub(crate) erasure: &'a ErasureRequest,
    /// The largest serialized envelope of a fact.
    pub(crate) max_event_bytes: usize,
}

/// What a fact needs to name the retained export it is announced under.
pub(super) struct RetainedImport {
    export_id: Uuid,
    archive_id: Uuid,
    /// The Platform user the retained archive was announced under (XR-021 CONTRACTS.md R5-06
    /// rule 3), read from the ledger and never from the configured mapping.
    pub(super) owner: TenantRef,
    source_export: ratatoskr_identifiers::BlobRef,
    imported_at: WireTimestamp,
}

impl RetainedImport {
    /// The retained export a survivor is announced under, or `None` when its archive was never
    /// announced: Knowledge holds nothing for it, so there is nothing to repair. `unannounced` is
    /// the import time of an archive whose head is not stored.
    pub(super) async fn load(
        transaction: &mut Transaction<'_, Postgres>,
        export_id: Uuid,
        unannounced: WireTimestamp,
    ) -> Result<Option<Self>, ReparseError> {
        let (archive_id, hash, byte_size): (Uuid, String, i64) = sqlx::query_as(
            "select ai_archive_id, encode(archive_hash, 'hex'), byte_size
             from claude_archive.exports where export_id = $1",
        )
        .bind(export_id)
        .fetch_one(&mut **transaction)
        .await?;
        let Some(owner) = announced_subjects::owner_of_archive(transaction, archive_id).await?
        else {
            return Ok(None);
        };
        let raw = BlobRef {
            owner_service: crate::blob_store::OWNER_SERVICE.to_owned(),
            algorithm: DigestAlgorithm::Sha256,
            digest_hex: hash,
            media_type: MediaType::parse("application/zip")?,
            length_bytes: u64::try_from(byte_size).map_err(|_| ReparseError::Conflict)?,
        };
        // The instant the import head announced, so the fact agrees with the head it points at.
        let announced: Option<String> = sqlx::query_scalar(
            "select envelope #>> '{payload,imported_at}' from claude_archive.outbox_events
             where tenant_ref = $1 and aggregate_type = 'archive' and aggregate_id = $2
               and event_type = $3
             order by occurred_at, event_id limit 1",
        )
        .bind(owner.to_string())
        .bind(AiArchiveId(archive_id).as_entity_ref().to_string())
        .bind(ARCHIVE_IMPORTED)
        .fetch_optional(&mut **transaction)
        .await?
        .flatten();
        Ok(Some(Self {
            export_id,
            archive_id,
            owner,
            source_export: contract_blob_ref(&raw)?,
            imported_at: announced
                .and_then(|value| WireTimestamp::parse(&value).ok())
                .unwrap_or(unannounced),
        }))
    }

    fn provenance(
        &self,
        provider: &AiProvider,
        stamp: (ParserName, ParserVersion),
    ) -> AiArchiveProvenance {
        AiArchiveProvenance {
            ai_archive_id: AiArchiveId(self.archive_id),
            provider: provider.clone(),
            owner: self.owner,
            source_export: self.source_export.clone(),
            imported_at: self.imported_at,
            parser_name: stamp.0,
            parser_version: stamp.1,
            extensions: Extensions::new(),
        }
    }

    /// Loads one conversation as it is announced now. They are loaded one at a time, because
    /// together they can be larger than the memory of the process.
    pub(super) async fn conversation(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        provider: &AiProvider,
        conversation_id: Uuid,
        max_event_bytes: usize,
    ) -> Result<Option<AiConversation>, ReparseError> {
        let loaded = load_conversations(
            transaction,
            self.export_id,
            self.owner,
            provider,
            &mut Omitted::default(),
            Some(&[conversation_id]),
            max_event_bytes,
        )
        .await?;
        Ok(loaded.into_iter().next())
    }

    pub(super) fn conversation_fact(
        &self,
        provider: &AiProvider,
        conversation: AiConversation,
    ) -> ArchiveEventFact {
        let stamp = (
            conversation.parser_name.clone(),
            conversation.parser_version.clone(),
        );
        ArchiveEventFact::ConversationUpdated(AiConversationUpdated {
            import_provenance: self.provenance(provider, stamp),
            conversation,
            extensions: Extensions::new(),
        })
    }

    pub(super) fn project_fact(
        &self,
        provider: &AiProvider,
        record: ProjectRecord,
    ) -> Result<ArchiveEventFact, ReparseError> {
        Ok(ArchiveEventFact::ProjectUpdated(AiProjectUpdated {
            import_provenance: self.provenance(provider, record.stamp),
            content_digest: digest(&record.project)?,
            project: record.project,
            extensions: Extensions::new(),
        }))
    }
}

/// What the earlier facts of one survivor ask for.
#[derive(Default)]
struct Repair {
    /// Whether the survivor is announced again.
    again: bool,
    /// The facts that leave the outbox of this service, because they do not say what the restored
    /// row says.
    stale: Vec<Uuid>,
}

/// Compares every fact of one subject with the restored row.
///
/// The survivor is announced again when its latest fact names a deleted archive or says something
/// else than the row. An import of an older archive announces the current content under its own
/// name, so a fact under a retained archive can hold text that only the deleted one had, also when
/// a later fact follows it. The facts are read one at a time, because together they can be larger
/// than the memory of the process.
async fn repair<T: serde::de::DeserializeOwned + PartialEq>(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: &Deletion<'_>,
    owner: TenantRef,
    (kind, aggregate_id): (&str, &str),
    (event_types, scope): ([&str; 2], Option<&ArtifactScope>),
    restored: &T,
) -> Result<Repair, ReparseError> {
    let facts = fact_ids(transaction, owner, kind, aggregate_id, event_types, scope).await?;
    let mut repair = Repair::default();
    for (place, fact) in facts.iter().enumerate() {
        let (archive, said): (Option<String>, Option<serde_json::Value>) = sqlx::query_as(
            "select envelope #>> '{payload,import_provenance,ai_archive_id}',
                    envelope #> array['payload', $2::text]
             from claude_archive.outbox_events where event_id = $1",
        )
        .bind(fact)
        .bind(kind)
        .fetch_one(&mut **transaction)
        .await?;
        let differs = said
            .and_then(|said| serde_json::from_value::<T>(said).ok())
            .is_none_or(|said| said != *restored);
        if place == 0 {
            let under_deleted = archive
                .and_then(|archive| Uuid::parse_str(&archive).ok())
                .is_some_and(|archive| deletion.archives.contains(&archive));
            repair.again = under_deleted || differs;
            if differs {
                // The new fact replaces all of them.
                repair.stale = facts;
                return Ok(repair);
            }
        } else if differs {
            repair.stale.push(*fact);
        }
    }
    Ok(repair)
}

/// The earliest retained export that presented the content each subject holds now, by
/// `received_at` and then export id.
///
/// A row holds one version, and an export presented it when its observation names the digest of
/// the row. A record no retained export presented, which a restored row never is, falls back to
/// the earliest retained export that observed it.
pub(super) async fn earliest_retained(
    transaction: &mut Transaction<'_, Postgres>,
    kind: &str,
    ids: &[Uuid],
) -> Result<BTreeMap<Uuid, Vec<Uuid>>, sqlx::Error> {
    let rows: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "select (array_agg(o.export_id order by (o.content_digest is not distinct from cur.digest) desc,
                                                e.received_at, e.export_id))[1], o.subject_id
         from claude_archive.export_observations o
         join claude_archive.exports e on e.export_id = o.export_id
         left join (select project_id as id, content_digest as digest
                    from claude_archive.projects
                    union all
                    select conversation_id, content_digest
                    from claude_archive.conversations
                    union all
                    select artifact_id, content_digest
                    from claude_archive.artifacts) cur on cur.id = o.subject_id
         where o.subject_kind = $1 and o.subject_id = any($2)
         group by o.subject_id order by 1, 2",
    )
    .bind(kind)
    .bind(ids)
    .fetch_all(&mut **transaction)
    .await?;
    let mut by_export: BTreeMap<Uuid, Vec<Uuid>> = BTreeMap::new();
    for (export_id, subject_id) in rows {
        by_export.entry(export_id).or_default().push(subject_id);
    }
    Ok(by_export)
}

/// Announces again every survivor whose latest fact names a deleted archive or says something else
/// than the restored row, removes the earlier facts that do, and returns how many it announced.
///
/// Runs in the row-removal transaction, after the rows are gone, so a survivor is read as the rows
/// now stand. Projects come first, then conversations and Artifacts, the order an import uses.
pub(crate) async fn reannounce(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: &Deletion<'_>,
    survivors: &Survivors,
) -> Result<usize, ReparseError> {
    if survivors.is_empty() || deletion.archives.is_empty() {
        return Ok(0);
    }
    let provider = claude()?;
    let mut queue = Queue {
        deletion,
        enqueued: 0,
    };
    let (facts, outdated) = projects(transaction, deletion, &provider, &survivors.projects).await?;
    drop_published_fact_rows(transaction, deletion.erasure, &outdated).await?;
    for fact in facts {
        queue.push(transaction, &fact).await?;
    }
    let (again, outdated) =
        conversations(transaction, deletion, &provider, &survivors.conversations).await?;
    drop_published_fact_rows(transaction, deletion.erasure, &outdated).await?;
    for (import, conversation_id) in again {
        let loaded = import
            .conversation(
                transaction,
                &provider,
                conversation_id,
                deletion.max_event_bytes,
            )
            .await?;
        if let Some(conversation) = loaded {
            let fact = import.conversation_fact(&provider, conversation);
            queue.push(transaction, &fact).await?;
        }
    }
    let (facts, outdated) =
        artifacts(transaction, deletion, &provider, &survivors.artifacts).await?;
    drop_published_fact_rows(transaction, deletion.erasure, &outdated).await?;
    for fact in facts {
        queue.push(transaction, &fact).await?;
    }
    Ok(queue.enqueued)
}

/// The facts of one deletion, stamped in the order in which they are enqueued.
struct Queue<'a> {
    deletion: &'a Deletion<'a>,
    enqueued: usize,
}

impl Queue<'_> {
    async fn push(
        &mut self,
        transaction: &mut Transaction<'_, Postgres>,
        fact: &ArchiveEventFact,
    ) -> Result<(), ReparseError> {
        let at = after(transaction, self.deletion.tombstoned_at, self.enqueued).await?;
        ArchiveOutbox::enqueue_again_in(transaction, fact, at, self.deletion.erasure).await?;
        self.enqueued += 1;
        Ok(())
    }
}

/// The project facts to announce again, and the earlier facts that leave ([`repair`]).
async fn projects(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: &Deletion<'_>,
    provider: &AiProvider,
    ids: &[Uuid],
) -> Result<(Vec<ArchiveEventFact>, Vec<Uuid>), ReparseError> {
    let mut facts = Vec::new();
    let mut stale = Vec::new();
    let mut omitted = Omitted::default();
    for (export_id, ids) in earliest_retained(transaction, "project", ids).await? {
        let Some(import) =
            RetainedImport::load(transaction, export_id, deletion.tombstoned_at).await?
        else {
            continue;
        };
        let records =
            load_projects(transaction, export_id, provider, &mut omitted, Some(&ids)).await?;
        for record in records {
            let aggregate = record.project.ai_project_id.as_entity_ref().to_string();
            let mut repair = repair(
                transaction,
                deletion,
                import.owner,
                ("project", &aggregate),
                ([PROJECT_ADDED, PROJECT_UPDATED], None),
                &record.project,
            )
            .await?;
            stale.append(&mut repair.stale);
            if repair.again {
                facts.push(import.project_fact(provider, record)?);
            }
        }
    }
    Ok((facts, stale))
}

/// The conversations to announce again with the export that names each, and the earlier facts that
/// leave ([`repair`]).
///
/// The event id of each fact is minted inside the transaction that holds the lock of the tenant,
/// and Knowledge takes the greatest event id as the head. The `imported_at` of the provenance does
/// not decide: it is that of the earliest retained archive, which can be older than the archive of
/// the head that Knowledge holds.
async fn conversations(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: &Deletion<'_>,
    provider: &AiProvider,
    ids: &[Uuid],
) -> Result<(Vec<(Arc<RetainedImport>, Uuid)>, Vec<Uuid>), ReparseError> {
    let mut again = Vec::new();
    let mut stale = Vec::new();
    for (export_id, ids) in earliest_retained(transaction, "conversation", ids).await? {
        let Some(import) =
            RetainedImport::load(transaction, export_id, deletion.tombstoned_at).await?
        else {
            continue;
        };
        let import = Arc::new(import);
        for id in ids {
            let loaded = import
                .conversation(transaction, provider, id, deletion.max_event_bytes)
                .await?;
            let Some(conversation) = loaded else {
                continue;
            };
            let aggregate = conversation.ai_conversation_id.as_entity_ref().to_string();
            let mut repair = repair(
                transaction,
                deletion,
                import.owner,
                ("conversation", &aggregate),
                ([CONVERSATION_ADDED, CONVERSATION_UPDATED], None),
                &conversation,
            )
            .await?;
            stale.append(&mut repair.stale);
            if repair.again {
                again.push((Arc::clone(&import), id));
            }
        }
    }
    Ok((again, stale))
}

/// The Artifact facts to announce again, and the earlier facts that leave ([`repair`]).
async fn artifacts(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: &Deletion<'_>,
    provider: &AiProvider,
    ids: &[Uuid],
) -> Result<(Vec<ArchiveEventFact>, Vec<Uuid>), ReparseError> {
    let mut facts = Vec::new();
    let mut stale = Vec::new();
    let mut omitted = Omitted::default();
    for (export_id, ids) in earliest_retained(transaction, "artifact", ids).await? {
        let Some(import) =
            RetainedImport::load(transaction, export_id, deletion.tombstoned_at).await?
        else {
            continue;
        };
        let records = load_artifacts(
            transaction,
            export_id,
            import.owner,
            provider,
            &mut omitted,
            Some(&ids),
        )
        .await?;
        for record in records {
            let identity = format!("artifact:{}", record.artifact.external_artifact_id);
            let aggregate = EntityRef::parse(&identity)
                .map_err(|_| ArchiveEventError::Identifier)?
                .to_string();
            let scope = ArtifactScope::of(&record.artifact);
            let mut repair = repair(
                transaction,
                deletion,
                import.owner,
                ("artifact", &aggregate),
                ([ARTIFACT_ADDED, ARTIFACT_UPDATED], Some(&scope)),
                &record.artifact,
            )
            .await?;
            stale.append(&mut repair.stale);
            if repair.again {
                facts.push(ArchiveEventFact::ArtifactUpdated(AiArtifactUpdated {
                    import_provenance: import
                        .provenance(provider, (record.parser_name, record.parser_version)),
                    artifact: record.artifact,
                    extensions: Extensions::new(),
                }));
            }
        }
    }
    Ok((facts, stale))
}

/// An instant a millisecond after `tombstoned_at`, plus `ordinal` microseconds so the facts of one
/// deletion keep their order under the pump's `occurred_at, event_id` ordering.
async fn after(
    transaction: &mut Transaction<'_, Postgres>,
    tombstoned_at: WireTimestamp,
    ordinal: usize,
) -> Result<WireTimestamp, ReparseError> {
    let rendered: String = sqlx::query_scalar(concat!(
        "select to_char(($1::timestamptz + interval '1 millisecond'
                         + $2::int * interval '1 microsecond') at time zone 'UTC',
                        ",
        timestamp_text!(),
        ")"
    ))
    .bind(tombstoned_at.to_string())
    .bind(i32::try_from(ordinal).unwrap_or(i32::MAX))
    .fetch_one(&mut **transaction)
    .await?;
    instant(Some(rendered)).ok_or(ReparseError::Conflict)
}
