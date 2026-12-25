//! Loaders that read the persisted import rows back as contract records, and the decision
//! whether each record is a new fact, a changed fact or nothing.

use super::attachments;
use super::messages::load_messages;
use super::*;

pub(super) const CONVERSATION_ADDED: &str = "ai_archive.conversation.added.v1";
pub(super) const CONVERSATION_UPDATED: &str = "ai_archive.conversation.updated.v1";
pub(super) const PROJECT_ADDED: &str = "ai_archive.project.added.v1";
pub(super) const PROJECT_UPDATED: &str = "ai_archive.project.updated.v1";
pub(super) const ARTIFACT_ADDED: &str = "ai_archive.artifact.added.v1";
pub(super) const ARTIFACT_UPDATED: &str = "ai_archive.artifact.updated.v1";
pub(super) const ARCHIVE_IMPORTED: &str = "ai_archive.archive.imported.v1";

type ConversationRow = (
    Uuid,
    String,
    Option<String>,
    Option<Uuid>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
type ProjectRow = (
    Uuid,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
type ArtifactRow = (
    Uuid,
    String,
    Option<String>,
    Option<Uuid>,
    Option<Uuid>,
    Option<String>,
    Option<String>,
);

/// The `to_char` format of a wire timestamp. A macro rather than a constant, so that `concat!`
/// keeps each query that uses it one static string, which is the only SQL text `sqlx` accepts.
macro_rules! timestamp_text {
    () => {
        "'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'"
    };
}
pub(super) use timestamp_text;

pub(super) struct ProjectRecord {
    pub(super) project: AiProject,
    pub(super) stamp: (ParserName, ParserVersion),
}

pub(super) async fn load_projects(
    transaction: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
    provider: &AiProvider,
    omitted: &mut Omitted,
    only: Option<&[Uuid]>,
) -> Result<Vec<ProjectRecord>, ReparseError> {
    let rows: Vec<ProjectRow> = sqlx::query_as(
        "select p.project_id, p.external_project_id, p.title, p.description, p.instructions,
                p.parser_name, p.parser_version
         from claude_archive.projects p
         join claude_archive.export_observations o
           on o.subject_kind = 'project' and o.subject_id = p.project_id
         where o.export_id = $1 and ($2::uuid[] is null or p.project_id = any($2))
         order by p.external_project_id",
    )
    .bind(export_id)
    .bind(only)
    .fetch_all(&mut **transaction)
    .await?;
    let mut records = Vec::new();
    for (project_id, external, title, description, instructions, name, version) in rows {
        let Some(stamp) = stamp(name, version)? else {
            tracing::warn!(
                class = "project_unstamped",
                "a project row has no parser stamp"
            );
            omitted.projects += 1;
            continue;
        };
        let Some(title) = title
            .as_deref()
            .and_then(|value| AiTitle::parse(value).ok())
            .or_else(|| AiTitle::parse(&external).ok())
        else {
            // The contract requires a title, and neither the name nor the provider id can be one.
            // The project is named as a gap; failing the import would be retried forever.
            tracing::warn!(
                class = "project_unnamed",
                "a project has neither a name nor an id the contract can hold"
            );
            omitted.projects += 1;
            continue;
        };
        records.push(ProjectRecord {
            project: AiProject {
                ai_project_id: AiProjectId(project_id),
                provider: provider.clone(),
                external_project_id: EntityLocalId::parse(&external).ok(),
                title,
                description: description
                    .as_deref()
                    .and_then(|value| AiText::parse(value).ok()),
                instructions: instructions
                    .as_deref()
                    .and_then(|value| AiText::parse(value).ok()),
                provider_created_at: None,
                provider_updated_at: None,
                parser_name: stamp.0.clone(),
                parser_version: stamp.1.clone(),
                extensions: Extensions::new(),
            },
            stamp,
        });
    }
    Ok(records)
}

/// The decision for one subject against the latest fact already enqueued for its identity.
enum Decision {
    Unchanged,
    Added,
    Updated,
}

/// The part of an Artifact fact that tells two Artifacts of one provider id apart.
///
/// A provider Artifact id such as `react-component` is minted per conversation or project, so it
/// recurs inside one tenant and the aggregate (`artifact:<id>`) alone cannot say which Artifact an
/// earlier fact described. The scope refs are what the wire carries to separate them.
pub(super) struct ArtifactScope {
    conversation_ref: Option<String>,
    project_ref: Option<String>,
}

impl ArtifactScope {
    pub(super) fn of(artifact: &AiArtifact) -> Self {
        Self {
            conversation_ref: artifact.conversation_ref.as_ref().map(ToString::to_string),
            project_ref: artifact.project_ref.as_ref().map(ToString::to_string),
        }
    }
}

/// The latest fact already enqueued for one identity of one tenant.
///
/// The lookup never crosses tenants: another tenant's facts for the same aggregate id (an Artifact
/// id recurs across tenants) must not decide whether this tenant's subject is new. An Artifact
/// lookup additionally matches the scope, so two Artifacts that share an id are not each other's
/// previous revision.
pub(super) async fn latest_envelope(
    transaction: &mut Transaction<'_, Postgres>,
    owner: TenantRef,
    aggregate_type: &str,
    aggregate_id: &str,
    event_types: [&str; 2],
    scope: Option<&ArtifactScope>,
) -> Result<Option<EventEnvelope>, ReparseError> {
    let stored: Option<serde_json::Value> = sqlx::query_scalar(
        "select envelope from claude_archive.outbox_events
         where tenant_ref = $1 and aggregate_type = $2 and aggregate_id = $3
           and event_type = any($4)
           and (not $5
                or ((envelope #>> '{payload,artifact,conversation_ref}') is not distinct from $6
                    and (envelope #>> '{payload,artifact,project_ref}') is not distinct from $7))
         order by occurred_at desc, event_id desc limit 1",
    )
    .bind(owner.to_string())
    .bind(aggregate_type)
    .bind(aggregate_id)
    .bind(event_types.as_slice())
    .bind(scope.is_some())
    .bind(scope.and_then(|scope| scope.conversation_ref.as_deref()))
    .bind(scope.and_then(|scope| scope.project_ref.as_deref()))
    .fetch_optional(&mut **transaction)
    .await?;
    stored
        .map(serde_json::from_value)
        .transpose()
        .map_err(ReparseError::from)
}

/// Every fact row of one identity of one tenant, found as [`latest_envelope`] finds the latest one.
pub(super) async fn fact_ids(
    transaction: &mut Transaction<'_, Postgres>,
    owner: TenantRef,
    aggregate_type: &str,
    aggregate_id: &str,
    event_types: [&str; 2],
    scope: Option<&ArtifactScope>,
) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar(
        "select event_id from claude_archive.outbox_events
         where tenant_ref = $1 and aggregate_type = $2 and aggregate_id = $3
           and event_type = any($4)
           and (not $5
                or ((envelope #>> '{payload,artifact,conversation_ref}') is not distinct from $6
                    and (envelope #>> '{payload,artifact,project_ref}') is not distinct from $7))",
    )
    .bind(owner.to_string())
    .bind(aggregate_type)
    .bind(aggregate_id)
    .bind(event_types.as_slice())
    .bind(scope.is_some())
    .bind(scope.and_then(|scope| scope.conversation_ref.as_deref()))
    .bind(scope.and_then(|scope| scope.project_ref.as_deref()))
    .fetch_all(&mut **transaction)
    .await
}

/// Whether the latest head enqueued for this archive already says what `head` says about
/// completeness.
pub(super) async fn head_already_announced(
    transaction: &mut Transaction<'_, Postgres>,
    head: &AiArchiveImport,
) -> Result<bool, ReparseError> {
    let aggregate = head.ai_archive_id.as_entity_ref().to_string();
    let latest = latest_envelope(
        transaction,
        head.owner,
        "archive",
        &aggregate,
        [ARCHIVE_IMPORTED, ARCHIVE_IMPORTED],
        None,
    )
    .await?
    .and_then(|envelope| envelope.payload_as::<AiArchiveImport>().ok());
    Ok(latest.is_some_and(|known| known.completeness_report == head.completeness_report))
}

pub(super) async fn project_fact(
    transaction: &mut Transaction<'_, Postgres>,
    provenance: AiArchiveProvenance,
    record: ProjectRecord,
) -> Result<Option<ArchiveEventFact>, ReparseError> {
    let project = record.project;
    let content_digest = digest(&project)?;
    let aggregate = project.ai_project_id.as_entity_ref().to_string();
    let latest = latest_envelope(
        transaction,
        provenance.owner,
        "project",
        &aggregate,
        [PROJECT_ADDED, PROJECT_UPDATED],
        None,
    )
    .await?
    .and_then(|envelope| {
        envelope
            .payload_as::<AiProjectAdded>()
            .map(|added| added.project)
            .or_else(|_| {
                envelope
                    .payload_as::<AiProjectUpdated>()
                    .map(|updated| updated.project)
            })
            .ok()
    });
    Ok(match decide(latest, &project) {
        Decision::Unchanged => None,
        Decision::Added => Some(ArchiveEventFact::ProjectAdded(AiProjectAdded {
            import_provenance: provenance,
            project,
            content_digest,
            extensions: Extensions::new(),
        })),
        Decision::Updated => Some(ArchiveEventFact::ProjectUpdated(AiProjectUpdated {
            import_provenance: provenance,
            project,
            content_digest,
            extensions: Extensions::new(),
        })),
    })
}

fn decide<T: PartialEq>(latest: Option<T>, current: &T) -> Decision {
    match latest {
        None => Decision::Added,
        Some(known) if &known == current => Decision::Unchanged,
        Some(_) => Decision::Updated,
    }
}

/// The conversations an export observed, in the order their facts are announced.
pub(super) async fn observed_conversations(
    transaction: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar(
        "select c.conversation_id from claude_archive.conversations c
         join claude_archive.export_observations o
           on o.subject_kind = 'conversation' and o.subject_id = c.conversation_id
         where o.export_id = $1 order by c.external_conversation_id",
    )
    .bind(export_id)
    .fetch_all(&mut **transaction)
    .await
}

/// How large a conversation is before it is loaded.
pub(super) struct ConversationSize {
    pub(super) messages: u32,
    /// The bytes that its fact carries for certain, so without the text of attachments, which can
    /// be left out. JSON escapes only add to them.
    pub(super) bytes: usize,
}

pub(super) async fn conversation_size(
    transaction: &mut Transaction<'_, Postgres>,
    conversation_id: Uuid,
) -> Result<ConversationSize, sqlx::Error> {
    let (messages, bytes): (i64, i64) = sqlx::query_as(
        "select count(distinct m.message_id),
                coalesce(sum(coalesce(octet_length(p.body), 0)
                    + case when p.part_kind = 'unknown'
                           then coalesce(octet_length(p.payload::text), 0) else 0 end), 0)::bigint
         from claude_archive.messages m
         left join claude_archive.content_parts p on p.message_id = m.message_id
         where m.conversation_id = $1",
    )
    .bind(conversation_id)
    .fetch_one(&mut **transaction)
    .await?;
    Ok(ConversationSize {
        messages: u32::try_from(messages).unwrap_or(u32::MAX),
        bytes: usize::try_from(bytes).unwrap_or(usize::MAX),
    })
}

pub(super) async fn load_conversations(
    transaction: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
    owner: TenantRef,
    provider: &AiProvider,
    omitted: &mut Omitted,
    only: Option<&[Uuid]>,
    max_event_bytes: usize,
) -> Result<Vec<AiConversation>, ReparseError> {
    let rows: Vec<ConversationRow> = sqlx::query_as(concat!(
        "select c.conversation_id, c.external_conversation_id, c.title, c.project_id,
                to_char(c.provider_created_at at time zone 'UTC', ",
        timestamp_text!(),
        "),
                to_char(c.provider_updated_at at time zone 'UTC', ",
        timestamp_text!(),
        "),
                c.parser_name, c.parser_version
         from claude_archive.conversations c
         join claude_archive.export_observations o
           on o.subject_kind = 'conversation' and o.subject_id = c.conversation_id
         where o.export_id = $1 and ($2::uuid[] is null or c.conversation_id = any($2))
         order by c.external_conversation_id"
    ))
    .bind(export_id)
    .bind(only)
    .fetch_all(&mut **transaction)
    .await?;
    let mut conversations = Vec::new();
    for (conversation_id, external, title, project_id, created, updated, name, version) in rows {
        let Some(stamp) = stamp(name, version)? else {
            tracing::warn!(
                class = "conversation_unstamped",
                "a conversation row has no parser stamp"
            );
            omitted.conversations += 1;
            continue;
        };
        let Some(messages) = load_messages(transaction, conversation_id, max_event_bytes).await?
        else {
            omitted.conversations += 1;
            continue;
        };
        let digest_of = |messages: &[AiMessage]| {
            AiConversation::compute_content_digest(messages)
                .map_err(|_| ArchiveEventError::Identifier)
        };
        let mut conversation = AiConversation {
            ai_conversation_id: AiConversationId(conversation_id),
            provider: provider.clone(),
            external_conversation_id: EntityLocalId::parse(&external).ok(),
            owner,
            project_ref: project_id.map(|id| AiProjectId(id).as_entity_ref()),
            title: title
                .as_deref()
                .and_then(|value| AiTitle::parse(value).ok()),
            provider_created_at: instant(created),
            provider_updated_at: instant(updated),
            content_digest: digest_of(&messages.items)?,
            messages: messages.items,
            parser_name: stamp.0,
            parser_version: stamp.1,
            warnings: messages.warnings,
            extensions: Extensions::new(),
        };
        if attachments::insert(&mut conversation, messages.attachments, max_event_bytes)? {
            omitted.attachments += 1;
        }
        conversation.content_digest = digest_of(&conversation.messages)?;
        conversations.push(conversation);
    }
    Ok(conversations)
}

pub(super) async fn conversation_fact(
    transaction: &mut Transaction<'_, Postgres>,
    provenance: AiArchiveProvenance,
    conversation: AiConversation,
) -> Result<Option<ArchiveEventFact>, ReparseError> {
    let aggregate = conversation.ai_conversation_id.as_entity_ref().to_string();
    let latest = latest_envelope(
        transaction,
        conversation.owner,
        "conversation",
        &aggregate,
        [CONVERSATION_ADDED, CONVERSATION_UPDATED],
        None,
    )
    .await?
    .and_then(|envelope| {
        envelope
            .payload_as::<AiConversationAdded>()
            .map(|added| added.conversation)
            .or_else(|_| {
                envelope
                    .payload_as::<AiConversationUpdated>()
                    .map(|updated| updated.conversation)
            })
            .ok()
    });
    Ok(match decide(latest, &conversation) {
        Decision::Unchanged => None,
        Decision::Added => Some(ArchiveEventFact::ConversationAdded(AiConversationAdded {
            import_provenance: provenance,
            conversation,
            extensions: Extensions::new(),
        })),
        Decision::Updated => Some(ArchiveEventFact::ConversationUpdated(
            AiConversationUpdated {
                import_provenance: provenance,
                conversation,
                extensions: Extensions::new(),
            },
        )),
    })
}

pub(super) struct ArtifactRecord {
    pub(super) artifact: AiArtifact,
    pub(super) parser_name: ParserName,
    pub(super) parser_version: ParserVersion,
}

pub(super) async fn load_artifacts(
    transaction: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
    owner: TenantRef,
    provider: &AiProvider,
    omitted: &mut Omitted,
    only: Option<&[Uuid]>,
) -> Result<Vec<ArtifactRecord>, ReparseError> {
    let rows: Vec<ArtifactRow> = sqlx::query_as(
        "select a.artifact_id, a.external_artifact_id, a.title,
                coalesce(a.conversation_id, m.conversation_id), a.project_id,
                a.parser_name, a.parser_version
         from claude_archive.artifacts a
         left join claude_archive.messages m on m.message_id = a.message_id
         join claude_archive.export_observations o
           on o.subject_kind = 'artifact' and o.subject_id = a.artifact_id
         where o.export_id = $1 and ($2::uuid[] is null or a.artifact_id = any($2))
         order by a.external_artifact_id",
    )
    .bind(export_id)
    .bind(only)
    .fetch_all(&mut **transaction)
    .await?;
    let mut records = Vec::new();
    for (artifact_id, external, title, conversation_id, project_id, name, version) in rows {
        let Some((parser_name, parser_version)) = stamp(name, version)? else {
            tracing::warn!(
                class = "artifact_unstamped",
                "an Artifact row has no parser stamp"
            );
            omitted.artifacts += 1;
            continue;
        };
        let latest: Option<(String, Option<String>, Option<i64>)> = sqlx::query_as(
            "select blob_ref, media_type, byte_size from claude_archive.artifact_versions
             where artifact_id = $1 and blob_ref is not null
             order by version_index desc limit 1",
        )
        .bind(artifact_id)
        .fetch_optional(&mut **transaction)
        .await?;
        let Some((blob_key, Some(media_type), Some(length))) = latest else {
            // No verified bytes: the contract carries an Artifact by content blob only.
            omitted.artifacts += 1;
            continue;
        };
        let Some(hex) = blob_key.strip_prefix("sha256/") else {
            omitted.artifacts += 1;
            continue;
        };
        let content_digest = ContentDigest {
            algorithm: DigestAlgorithm::Sha256,
            hex: DigestHex::parse(hex).map_err(|_| ArchiveEventError::Identifier)?,
        };
        let content_blob = serde_json::from_value(serde_json::json!({
            "owner_service": crate::blob_store::OWNER_SERVICE,
            "digest": {"algorithm": "sha256", "hex": hex},
            "media_type": media_type,
            "length_bytes": length,
        }));
        let Ok(content_blob) = content_blob else {
            // A provider type the contract does not accept as a media type.
            omitted.artifacts += 1;
            continue;
        };
        let Ok(external_artifact_id) = EntityLocalId::parse(&external) else {
            omitted.artifacts += 1;
            continue;
        };
        records.push(ArtifactRecord {
            artifact: AiArtifact {
                external_artifact_id,
                provider: provider.clone(),
                owner,
                title: title
                    .as_deref()
                    .and_then(|value| AiTitle::parse(value).ok()),
                artifact_kind: ratatoskr_ai_archive_contracts::AiAssetKind::parse("artifact")
                    .map_err(|_| ArchiveEventError::Identifier)?,
                content_blob,
                content_digest,
                project_ref: project_id.map(|id| AiProjectId(id).as_entity_ref()),
                conversation_ref: conversation_id.map(|id| AiConversationId(id).as_entity_ref()),
                parser_name: parser_name.clone(),
                parser_version: parser_version.clone(),
                extensions: Extensions::new(),
            },
            parser_name,
            parser_version,
        });
    }
    Ok(records)
}

pub(super) async fn artifact_fact(
    transaction: &mut Transaction<'_, Postgres>,
    provenance: AiArchiveProvenance,
    record: ArtifactRecord,
) -> Result<Option<ArchiveEventFact>, ReparseError> {
    let artifact = record.artifact;
    let aggregate = EntityRef::parse(&format!("artifact:{}", artifact.external_artifact_id))
        .map_err(|_| ArchiveEventError::Identifier)?
        .to_string();
    let scope = ArtifactScope::of(&artifact);
    let latest = latest_envelope(
        transaction,
        artifact.owner,
        "artifact",
        &aggregate,
        [ARTIFACT_ADDED, ARTIFACT_UPDATED],
        Some(&scope),
    )
    .await?
    .and_then(|envelope| {
        envelope
            .payload_as::<AiArtifactAdded>()
            .map(|added| added.artifact)
            .or_else(|_| {
                envelope
                    .payload_as::<AiArtifactUpdated>()
                    .map(|updated| updated.artifact)
            })
            .ok()
    });
    Ok(match decide(latest, &artifact) {
        Decision::Unchanged => None,
        Decision::Added => Some(ArchiveEventFact::ArtifactAdded(AiArtifactAdded {
            import_provenance: provenance,
            artifact,
            extensions: Extensions::new(),
        })),
        Decision::Updated => Some(ArchiveEventFact::ArtifactUpdated(AiArtifactUpdated {
            import_provenance: provenance,
            artifact,
            extensions: Extensions::new(),
        })),
    })
}
