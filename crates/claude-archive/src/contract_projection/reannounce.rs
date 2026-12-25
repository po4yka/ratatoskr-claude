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
    CONVERSATION_UPDATED, PROJECT_ADDED, PROJECT_UPDATED, fact_ids, latest_envelope,
    load_artifacts, load_conversations, load_projects, timestamp_text,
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
struct RetainedImport {
    export_id: Uuid,
    archive_id: Uuid,
    /// The Platform user the retained archive was announced under (XR-021 CONTRACTS.md R5-06
    /// rule 3), read from the ledger and never from the configured mapping.
    owner: TenantRef,
    source_export: ratatoskr_identifiers::BlobRef,
    imported_at: WireTimestamp,
}

impl RetainedImport {
    /// The retained export a survivor is announced under, or `None` when its archive was never
    /// announced: Knowledge holds nothing for it, so there is nothing to repair.
    async fn load(
        transaction: &mut Transaction<'_, Postgres>,
        export_id: Uuid,
        deletion: &Deletion<'_>,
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
                .unwrap_or(deletion.tombstoned_at),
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
    async fn conversation(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        deletion: &Deletion<'_>,
        provider: &AiProvider,
        conversation_id: Uuid,
    ) -> Result<Option<AiConversation>, ReparseError> {
        let loaded = load_conversations(
            transaction,
            self.export_id,
            self.owner,
            provider,
            &mut Omitted::default(),
            Some(&[conversation_id]),
            deletion.max_event_bytes,
        )
        .await?;
        Ok(loaded.into_iter().next())
    }

    fn conversation_fact(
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
}

/// The provenance a fact was announced with, which is all the latest fact is read for here.
#[derive(serde::Deserialize)]
struct Announced {
    import_provenance: AiArchiveProvenance,
}

/// The provenance and conversation a fact was announced with.
#[derive(serde::Deserialize)]
struct AnnouncedConversation {
    import_provenance: AiArchiveProvenance,
    conversation: AiConversation,
}

/// The provenance and Artifact a fact was announced with.
#[derive(serde::Deserialize)]
struct AnnouncedArtifact {
    import_provenance: AiArchiveProvenance,
    artifact: AiArtifact,
}

/// Whether the latest fact of this project names one of the archives being tombstoned.
async fn announced_under_deleted(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: &Deletion<'_>,
    owner: TenantRef,
    aggregate_id: &str,
) -> Result<bool, ReparseError> {
    let latest = latest_envelope(
        transaction,
        owner,
        "project",
        aggregate_id,
        [PROJECT_ADDED, PROJECT_UPDATED],
        None,
    )
    .await?;
    Ok(latest
        .and_then(|envelope| {
            serde_json::from_value::<Announced>(serde_json::Value::Object(envelope.payload)).ok()
        })
        .is_some_and(|fact| {
            deletion
                .archives
                .contains(&fact.import_provenance.ai_archive_id.0)
        }))
}

/// The earliest retained export that presented the content each subject holds now, by
/// `received_at` and then export id.
///
/// A row holds one version, and an export presented it when its observation names the digest of
/// the row. A record no retained export presented, which a restored row never is, falls back to
/// the earliest retained export that observed it.
async fn earliest_retained(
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

/// Announces again every survivor whose latest fact names a deleted archive, and returns how many.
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
    for fact in projects(transaction, deletion, &provider, &survivors.projects).await? {
        queue.push(transaction, &fact).await?;
    }
    let (again, outdated) =
        conversations(transaction, deletion, &provider, &survivors.conversations).await?;
    drop_published_fact_rows(transaction, deletion.erasure, &outdated).await?;
    for (import, conversation_id) in again {
        let loaded = import
            .conversation(transaction, deletion, &provider, conversation_id)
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

async fn projects(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: &Deletion<'_>,
    provider: &AiProvider,
    ids: &[Uuid],
) -> Result<Vec<ArchiveEventFact>, ReparseError> {
    let mut facts = Vec::new();
    let mut omitted = Omitted::default();
    for (export_id, ids) in earliest_retained(transaction, "project", ids).await? {
        let Some(import) = RetainedImport::load(transaction, export_id, deletion).await? else {
            continue;
        };
        let records =
            load_projects(transaction, export_id, provider, &mut omitted, Some(&ids)).await?;
        for record in records {
            let aggregate = record.project.ai_project_id.as_entity_ref().to_string();
            if announced_under_deleted(transaction, deletion, import.owner, &aggregate).await? {
                let project = record.project;
                facts.push(ArchiveEventFact::ProjectUpdated(AiProjectUpdated {
                    import_provenance: import.provenance(provider, record.stamp),
                    content_digest: digest(&project)?,
                    project,
                    extensions: Extensions::new(),
                }));
            }
        }
    }
    Ok(facts)
}

/// The conversations to announce again with the export that names each, and the earlier facts of
/// those whose latest fact no longer says what the restored row says.
///
/// A conversation is announced again when its latest fact names a deleted archive, and also when
/// that fact, under a retained archive, differs from the restored conversation: messages that the
/// current content does not hold stay, so a fact built after the deleted export was imported can
/// carry a message that only the deleted export had. The new fact replaces the earlier ones, which
/// leave this service's outbox.
/// A fact under a retained archive carries that archive's original `imported_at`, the same instant
/// as the head Knowledge holds; Knowledge replaces the head on an equal `observed_at` when the
/// event id is later (XR-021 CONTRACTS.md R5-08 rule 2), and this fact's id is minted at deletion
/// time. The rule is tested in Knowledge; no end-to-end proof is claimed here beyond the workspace
/// F6 run.
async fn conversations(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: &Deletion<'_>,
    provider: &AiProvider,
    ids: &[Uuid],
) -> Result<(Vec<(Arc<RetainedImport>, Uuid)>, Vec<Uuid>), ReparseError> {
    let mut again = Vec::new();
    let mut stale = Vec::new();
    for (export_id, ids) in earliest_retained(transaction, "conversation", ids).await? {
        let Some(import) = RetainedImport::load(transaction, export_id, deletion).await? else {
            continue;
        };
        let import = Arc::new(import);
        for id in ids {
            let loaded = import
                .conversation(transaction, deletion, provider, id)
                .await?;
            let Some(conversation) = loaded else {
                continue;
            };
            let aggregate = conversation.ai_conversation_id.as_entity_ref().to_string();
            let latest = latest_envelope(
                transaction,
                import.owner,
                "conversation",
                &aggregate,
                [CONVERSATION_ADDED, CONVERSATION_UPDATED],
                None,
            )
            .await?
            .and_then(|envelope| {
                serde_json::from_value::<AnnouncedConversation>(serde_json::Value::Object(
                    envelope.payload,
                ))
                .ok()
            });
            let under_deleted = latest.as_ref().is_some_and(|fact| {
                deletion
                    .archives
                    .contains(&fact.import_provenance.ai_archive_id.0)
            });
            let outdated = latest
                .as_ref()
                .is_some_and(|fact| fact.conversation != conversation);
            if !(under_deleted || outdated) {
                continue;
            }
            if outdated {
                stale.extend(
                    fact_ids(
                        transaction,
                        import.owner,
                        "conversation",
                        &aggregate,
                        [CONVERSATION_ADDED, CONVERSATION_UPDATED],
                        None,
                    )
                    .await?,
                );
            }
            again.push((Arc::clone(&import), id));
        }
    }
    Ok((again, stale))
}

/// The Artifact facts to announce again, and the earlier facts they replace, as for
/// [`conversations`]: a fact under a retained archive can name the latest version that only the
/// deleted export had.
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
        let Some(import) = RetainedImport::load(transaction, export_id, deletion).await? else {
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
            let event_types = [ARTIFACT_ADDED, ARTIFACT_UPDATED];
            let latest = latest_envelope(
                transaction,
                import.owner,
                "artifact",
                &aggregate,
                event_types,
                Some(&scope),
            )
            .await?
            .and_then(|envelope| {
                serde_json::from_value::<AnnouncedArtifact>(serde_json::Value::Object(
                    envelope.payload,
                ))
                .ok()
            });
            let Some(latest) = latest else {
                continue;
            };
            let outdated = latest.artifact != record.artifact;
            if outdated {
                stale.extend(
                    fact_ids(
                        transaction,
                        import.owner,
                        "artifact",
                        &aggregate,
                        event_types,
                        Some(&scope),
                    )
                    .await?,
                );
            }
            if outdated
                || deletion
                    .archives
                    .contains(&latest.import_provenance.ai_archive_id.0)
            {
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
