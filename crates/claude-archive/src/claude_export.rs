//! The parser of the publicly described Claude consumer export.
//!
//! Public sources describe the export as JSON files in one or several ZIP archives: arrays of
//! conversations, projects and users, or one file per project. A record is recognized by its own
//! shape and a file by its base name, so a folder above the files or a new split changes nothing.
//! One record is parsed at a time, see [`reader`].
//!
//! `docs/specs/claude-consumer-export.md` says what each field becomes. The raw archive
//! keeps everything, also the fields that the projection leaves out.

use serde_json::{Map, Value};

use crate::completeness::CompletenessCounts;
use crate::parser_registry::{ParserCapability, ParserDescriptor};
use crate::{
    AcquisitionMode, ContentPart, Conversation, Message, ParsedExport, ParserStamp, Project,
    ProjectInstruction, ProjectKnowledgeFile, UnknownField,
};

mod artifacts;
mod escapes;
mod manifest;
pub(crate) mod reader;
mod records;

pub(crate) use manifest::ListedPart;

/// The schema and the parser share one name: the export itself names neither.
pub(crate) const SCHEMA_IDENTIFIER: &str = "claude-consumer-export";
const PARSER_IDENTIFIER: &str = "claude-consumer-export";
const PARSER_VERSION: &str = "2026-12-25";
/// What the first message of a conversation names as its parent.
const ROOT_PARENT: &str = "00000000-0000-4000-8000-000000000000";

const CONVERSATION_FIELDS: &[&str] = &[
    "uuid",
    "name",
    "summary",
    "created_at",
    "updated_at",
    "account",
    "chat_messages",
    "settings",
    "is_starred",
    "current_leaf_message_uuid",
    "conversation_id",
    "model",
    "project_uuid",
    "workspace_id",
];
const MESSAGE_FIELDS: &[&str] = &[
    "uuid",
    "text",
    "content",
    "sender",
    "created_at",
    "updated_at",
    "attachments",
    "files",
    "files_v2",
    "sync_sources",
    "index",
    "truncated",
    "parent_message_uuid",
];
const PROJECT_FIELDS: &[&str] = &[
    "uuid",
    "name",
    "description",
    "is_private",
    "is_starter_project",
    "prompt_template",
    "created_at",
    "updated_at",
    "creator",
    "docs",
];
const DOCUMENT_FIELDS: &[&str] = &["uuid", "filename", "content", "created_at"];
const TEXT_FIELDS: &[&str] = &[
    "type",
    "text",
    "title",
    "start_timestamp",
    "stop_timestamp",
    "citations",
];
const TOOL_FIELDS: &[&str] = &[
    "type",
    "id",
    "tool_use_id",
    "name",
    "input",
    "content",
    "is_error",
    "message",
    "integration_name",
    "integration_icon_url",
    "context",
    "display_content",
    "approval_options",
    "approval_key",
    "start_timestamp",
    "stop_timestamp",
];
const THINKING_FIELDS: &[&str] = &[
    "type",
    "thinking",
    "summaries",
    "cut_off",
    "start_timestamp",
    "stop_timestamp",
];

/// What one record of the export holds, and what was wrong with it.
#[derive(Debug, Default)]
pub(crate) struct Fragment {
    pub(crate) parsed: ParsedExport,
    /// Only the counts of losses the parsed records do not show themselves.
    pub(crate) findings: CompletenessCounts,
}

/// Declares the exact source boundary of the parser.
pub(crate) fn descriptor() -> ParserDescriptor {
    ParserDescriptor::new(
        PARSER_IDENTIFIER,
        PARSER_VERSION,
        vec![AcquisitionMode::ConsumerExport],
        vec![SCHEMA_IDENTIFIER.to_owned()],
        vec![
            ParserCapability::Projects,
            ParserCapability::ProjectInstructions,
            ParserCapability::ProjectKnowledgeFiles,
            ParserCapability::Conversations,
            ParserCapability::Messages,
            ParserCapability::ContentParts,
            ParserCapability::Artifacts,
        ],
    )
}

fn stamp() -> ParserStamp {
    ParserStamp {
        schema_identifier: SCHEMA_IDENTIFIER.to_owned(),
        parser_identifier: PARSER_IDENTIFIER.to_owned(),
        parser_version: PARSER_VERSION.to_owned(),
    }
}

/// What the shape of one record says it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordKind {
    Conversation,
    Project,
    User,
    Unknown,
}

impl RecordKind {
    fn of(record: &Value) -> Self {
        let has = |name: &str| record.get(name).is_some();
        if has("chat_messages") {
            Self::Conversation
        } else if has("prompt_template") || has("docs") {
            Self::Project
        } else if has("email_address") || (has("full_name") && has("uuid")) {
            Self::User
        } else {
            Self::Unknown
        }
    }
}

/// Parses one record. `None` means that its shape is known and it has no usable id, so nothing can
/// be stored under it. `limit` bounds the bytes that Artifact updates may add up to.
fn parse_record(record: Value, limit: usize) -> Option<(RecordKind, Fragment)> {
    let kind = RecordKind::of(&record);
    let mut fragment = Fragment::default();
    fragment.parsed.parser = stamp();
    let Value::Object(object) = record else {
        fragment.findings.unknown_variants = 1;
        return Some((RecordKind::Unknown, fragment));
    };
    match kind {
        RecordKind::Conversation => conversation(object, limit, &mut fragment)?,
        RecordKind::Project => project(object, &mut fragment)?,
        // The account holder's name and address are not archive content, so they are not projected.
        RecordKind::User => {}
        RecordKind::Unknown => fragment.findings.unknown_variants = 1,
    }
    Some((kind, fragment))
}

fn conversation(
    mut object: Map<String, Value>,
    limit: usize,
    fragment: &mut Fragment,
) -> Option<()> {
    let external_id = identifier(&mut object, "uuid")?;
    let Some(Value::Array(records)) = object.remove("chat_messages") else {
        return None;
    };
    let mut messages: Vec<Message> = Vec::with_capacity(records.len());
    let mut unreadable = Vec::new();
    let mut seen = std::collections::HashSet::with_capacity(records.len());
    for (index, record) in records.into_iter().enumerate() {
        match message(record, index, &mut fragment.findings) {
            Ok(message) if seen.insert(message.external_id.clone()) => messages.push(message),
            // A second message under one id cannot be a second node of the graph.
            Ok(message) => unreadable.push(UnknownField {
                location: "/chat_messages".to_owned(),
                name: index.to_string(),
                value: serde_json::to_value(message).unwrap_or_default(),
            }),
            Err(value) => unreadable.push(UnknownField {
                location: "/chat_messages".to_owned(),
                name: index.to_string(),
                value,
            }),
        }
    }
    fragment.findings.unlinked_messages = messages
        .iter()
        .filter_map(|message| message.parent_external_id.as_ref())
        .filter(|parent| !seen.contains(*parent))
        .count()
        .try_into()
        .unwrap_or(u64::MAX);
    let project_external_id = identifier(&mut object, "project_uuid");
    fragment.parsed.artifacts = artifacts::of_conversation(
        &external_id,
        &messages,
        limit,
        &stamp(),
        &mut fragment.findings,
    );
    let title = string(&mut object, "name").unwrap_or_default();
    let created_at = string(&mut object, "created_at");
    let updated_at = string(&mut object, "updated_at");
    let mut unknown_fields = unknown(
        &mut object,
        CONVERSATION_FIELDS,
        &["name", "created_at", "updated_at", "project_uuid"],
        "",
    );
    unknown_fields.append(&mut unreadable);
    fragment.parsed.conversations.push(Conversation {
        external_id,
        project_external_id,
        title,
        created_at,
        updated_at,
        messages,
        parser: stamp(),
        unknown_fields,
    });
    Some(())
}

/// One message, or the record itself when it has no id to store it under.
fn message(
    record: Value,
    index: usize,
    findings: &mut CompletenessCounts,
) -> Result<Message, Value> {
    let mut object = match record {
        Value::Object(object) if object.get("uuid").is_some_and(is_identifier) => object,
        other => return Err(other),
    };
    let location = format!("/chat_messages/{index}");
    let external_id = identifier(&mut object, "uuid").unwrap_or_default();
    let role = match string(&mut object, "sender").as_deref() {
        Some("human") => "user",
        Some("assistant") => "assistant",
        _ => {
            findings.unknown_variants += 1;
            "unknown"
        }
    };
    let text = string(&mut object, "text").unwrap_or_default();
    let mut content = Vec::new();
    // `text` is a flat copy that replaces what it cannot show, so it counts only without blocks.
    match object.remove("content") {
        Some(Value::Array(blocks)) if !blocks.is_empty() => {
            for (part, value) in blocks.into_iter().enumerate() {
                block(
                    value,
                    role,
                    &format!("{location}/content/{part}"),
                    &mut content,
                );
            }
        }
        Some(Value::Array(_) | Value::Null) | None => {
            if !text.is_empty() {
                content.push(prose(text, role, Vec::new()));
            }
        }
        Some(other) => content.push(ContentPart::Unknown {
            raw: other,
            parser: stamp(),
        }),
    }
    for attachment in list(&mut object, "attachments") {
        content.push(kept("attachment", attachment, Vec::new()));
    }
    let mut named = std::collections::HashSet::new();
    for key in ["files", "files_v2"] {
        for file in list(&mut object, key) {
            // Both lists name the same upload. A file without an id is kept each time.
            let id = file.get("file_uuid").and_then(Value::as_str);
            if id.is_some_and(|id| !named.insert(id.to_owned())) {
                continue;
            }
            findings.missing_uploads += 1;
            content.push(kept("file", file, Vec::new()));
        }
    }
    let parent = identifier(&mut object, "parent_message_uuid");
    let created_at = string(&mut object, "created_at");
    Ok(Message {
        external_id,
        parent_external_id: parent.filter(|parent| parent != ROOT_PARENT),
        role: role.to_owned(),
        model: None,
        created_at,
        content,
        parser: stamp(),
        unknown_fields: unknown(
            &mut object,
            MESSAGE_FIELDS,
            &[
                "text",
                "created_at",
                "attachments",
                "files",
                "files_v2",
                "parent_message_uuid",
            ],
            &location,
        ),
    })
}

/// Appends the parts of one content block.
fn block(value: Value, role: &str, location: &str, content: &mut Vec<ContentPart>) {
    let name = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    match (name.as_str(), value) {
        ("text" | "voice_note", Value::Object(mut object))
            if object.get("text").is_some_and(Value::is_string) =>
        {
            let text = string(&mut object, "text").unwrap_or_default();
            let citations = list(&mut object, "citations");
            let unknown_fields = unknown(&mut object, TEXT_FIELDS, &["citations"], location);
            content.push(prose(text, role, unknown_fields));
            content.extend(
                citations
                    .into_iter()
                    .map(|citation| kept("citation", citation, Vec::new())),
            );
        }
        ("tool_use", value) => content.push(known("tool_call", value, TOOL_FIELDS, location)),
        ("tool_result", value) => content.push(known("tool_result", value, TOOL_FIELDS, location)),
        ("thinking", value) => content.push(known("thinking", value, THINKING_FIELDS, location)),
        ("image", value) => content.push(kept("image", value, Vec::new())),
        ("document", value) => content.push(kept("document", value, Vec::new())),
        ("injected_prompt_block", value) => {
            content.push(kept("injected_prompt", value, Vec::new()));
        }
        (_, raw) => content.push(ContentPart::Unknown {
            raw,
            parser: stamp(),
        }),
    }
}

/// What a person typed is plain text, and what the assistant wrote is Markdown.
fn prose(text: String, role: &str, unknown_fields: Vec<UnknownField>) -> ContentPart {
    if role == "assistant" {
        ContentPart::Markdown {
            markdown: text,
            parser: stamp(),
            unknown_fields,
        }
    } else {
        ContentPart::Text {
            text,
            parser: stamp(),
            unknown_fields,
        }
    }
}

fn known(block: &str, raw: Value, fields: &[&str], location: &str) -> ContentPart {
    let unknown_fields = raw.as_object().map_or_default(|object| {
        object
            .iter()
            .filter(|(name, _)| !fields.contains(&name.as_str()))
            .map(|(name, value)| UnknownField {
                location: location.to_owned(),
                name: name.clone(),
                value: value.clone(),
            })
            .collect()
    });
    kept(block, raw, unknown_fields)
}

fn kept(block: &str, raw: Value, unknown_fields: Vec<UnknownField>) -> ContentPart {
    ContentPart::Block {
        block: block.to_owned(),
        raw,
        parser: stamp(),
        unknown_fields,
    }
}

fn project(mut object: Map<String, Value>, fragment: &mut Fragment) -> Option<()> {
    let external_id = identifier(&mut object, "uuid")?;
    if let Some(text) = string(&mut object, "prompt_template").filter(|text| !text.is_empty()) {
        fragment
            .parsed
            .project_instructions
            .push(ProjectInstruction {
                project_external_id: external_id.clone(),
                text,
                parser: stamp(),
            });
    }
    let mut unknown_documents = Vec::new();
    for (index, document) in list(&mut object, "docs").into_iter().enumerate() {
        let location = format!("/docs/{index}");
        let mut document = match document {
            Value::Object(document) if document.get("uuid").is_some_and(is_identifier) => document,
            value => {
                unknown_documents.push(UnknownField {
                    location: "/docs".to_owned(),
                    name: index.to_string(),
                    value,
                });
                continue;
            }
        };
        let document_id = identifier(&mut document, "uuid").unwrap_or_default();
        let filename = string(&mut document, "filename").unwrap_or_default();
        let bytes = string(&mut document, "content").map(String::into_bytes);
        fragment
            .parsed
            .project_knowledge_files
            .push(ProjectKnowledgeFile {
                external_id: document_id,
                project_external_id: external_id.clone(),
                filename,
                // The export holds the text of a document, not the file that was uploaded.
                media_type: "text/plain".to_owned(),
                declared_sha256: None,
                bytes,
                embedded: true,
                unknown_fields: unknown(
                    &mut document,
                    DOCUMENT_FIELDS,
                    &["filename", "content"],
                    &location,
                ),
                location,
                parser: stamp(),
            });
    }
    let name = string(&mut object, "name").unwrap_or_default();
    let description = string(&mut object, "description");
    let updated_at = string(&mut object, "updated_at");
    let mut unknown_fields = unknown(
        &mut object,
        PROJECT_FIELDS,
        &[
            "name",
            "description",
            "prompt_template",
            "updated_at",
            "docs",
        ],
        "",
    );
    unknown_fields.append(&mut unknown_documents);
    fragment.parsed.projects.push(Project {
        external_id,
        name,
        description,
        updated_at,
        parser: stamp(),
        unknown_fields,
    });
    Some(())
}

fn is_identifier(value: &Value) -> bool {
    value.as_str().is_some_and(|text| !text.is_empty())
}

/// Takes a non-empty string. Any other value stays in the object.
fn identifier(object: &mut Map<String, Value>, key: &str) -> Option<String> {
    if object.get(key).is_some_and(is_identifier) {
        string(object, key)
    } else {
        None
    }
}

/// Takes a string. Any other value stays in the object.
fn string(object: &mut Map<String, Value>, key: &str) -> Option<String> {
    if !object.get(key).is_some_and(Value::is_string) {
        return None;
    }
    match object.remove(key) {
        Some(Value::String(text)) => Some(text),
        _ => None,
    }
}

/// Takes an array. Any other value stays in the object.
fn list(object: &mut Map<String, Value>, key: &str) -> Vec<Value> {
    if !object.get(key).is_some_and(Value::is_array) {
        return Vec::new();
    }
    match object.remove(key) {
        Some(Value::Array(items)) => items,
        _ => Vec::new(),
    }
}

/// Takes every field the parser has no rule for. A field in `read` was taken by its reader, so when
/// it is still here with a value, that value has a type the reader does not know.
fn unknown(
    object: &mut Map<String, Value>,
    known: &[&str],
    read: &[&str],
    location: &str,
) -> Vec<UnknownField> {
    let names: Vec<String> = object
        .iter()
        .filter(|(name, value)| {
            !known.contains(&name.as_str())
                || (read.contains(&name.as_str()) && !value.is_null() && value.as_str() != Some(""))
        })
        .map(|(name, _)| name.clone())
        .collect();
    names
        .into_iter()
        .filter_map(|name| {
            object.remove(&name).map(|value| UnknownField {
                location: location.to_owned(),
                name,
                value,
            })
        })
        .collect()
}
