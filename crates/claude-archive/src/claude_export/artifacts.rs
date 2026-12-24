//! Rebuilds the versions of the Artifacts of one conversation.
//!
//! A newer chat holds a call of the Artifact tool per version: `create` and `rewrite` carry the
//! whole text, `update` replaces one passage of the version before it. An older chat holds an
//! `<antArtifact>` element in the answer. "Before" follows the branch: two answers to one question
//! may both change the same version. A version whose text cannot be rebuilt is kept without bytes
//! and counted, never guessed.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Map, Value, json};

use crate::completeness::CompletenessCounts;
use crate::{Artifact, ArtifactVersion, ContentPart, MediaType, Message, ParserStamp};

/// The steps that all walks along the branches of one conversation may take together, so that a
/// hostile graph cannot make the parser quadratic.
const MAX_STEPS: usize = 10_000_000;

/// One operation on an Artifact, in the order of the export.
struct Operation<'a> {
    message: usize,
    artifact: &'a str,
    version: String,
    action: Action<'a>,
    kind: Option<&'a str>,
    title: Option<String>,
    language: Option<&'a str>,
    raw: Value,
}

enum Action<'a> {
    Whole(&'a str),
    Replace { old: &'a str, new: &'a str },
    Unreadable,
}

/// A version that was built, with its text when that could be rebuilt.
struct Built {
    version: String,
    previous: Option<String>,
    text: Option<String>,
    raw: Value,
}

#[derive(Default)]
struct Chain {
    kind: Option<String>,
    title: Option<String>,
    language: Option<String>,
    built: Vec<Built>,
    /// The newest version made in each message, as an index into `built`.
    newest: HashMap<usize, usize>,
}

/// The Artifacts of one conversation, each with every version in the order of the export.
pub(super) fn of_conversation(
    conversation: &str,
    messages: &[Message],
    limit: usize,
    parser: &ParserStamp,
    findings: &mut CompletenessCounts,
) -> Vec<Artifact> {
    let mut operations = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        for (part, content) in message.content.iter().enumerate() {
            let version = format!("{}.{part}", message.external_id);
            match content {
                ContentPart::Block { block, raw, .. } if block == "tool_call" => {
                    match called(raw, index, version) {
                        Called::Operation(operation) => operations.push(operation),
                        Called::Unreadable => findings.unresolved_artifact_versions += 1,
                        Called::OtherTool => {}
                    }
                }
                ContentPart::Markdown { markdown, .. } => {
                    inline(markdown, index, &version, &mut operations);
                }
                _ => {}
            }
        }
    }
    if operations.is_empty() {
        return Vec::new();
    }
    let parents = parents(messages);
    let mut chains: BTreeMap<&str, Chain> = BTreeMap::new();
    let mut steps = MAX_STEPS;
    let mut held = 0_usize;
    for operation in operations {
        let chain = chains.entry(operation.artifact).or_default();
        let previous = previous(chain, operation.message, &parents, &mut steps);
        let text = match operation.action {
            Action::Whole(text) => Some(text.to_owned()),
            Action::Replace { old, new } => previous
                .and_then(|index| chain.built.get(index))
                .and_then(|built| built.text.as_deref())
                .and_then(|text| replace_once(text, old, new, limit.saturating_sub(held))),
            Action::Unreadable => None,
        }
        .filter(|text| held.saturating_add(text.len()) <= limit);
        held = held.saturating_add(text.as_ref().map_or(0, String::len));
        if text.is_none() {
            findings.unresolved_artifact_versions += 1;
        }
        let previous = previous
            .and_then(|index| chain.built.get(index))
            .map(|built| built.version.clone());
        chain.kind = chain
            .kind
            .take()
            .or_else(|| operation.kind.map(str::to_owned));
        chain.title = operation.title.or_else(|| chain.title.take());
        chain.language = operation
            .language
            .map(str::to_owned)
            .or_else(|| chain.language.take());
        chain.newest.insert(operation.message, chain.built.len());
        chain.built.push(Built {
            version: operation.version,
            previous,
            text,
            raw: operation.raw,
        });
    }
    chains
        .into_iter()
        .map(|(id, chain)| artifact(conversation, id, chain, parser))
        .collect()
}

fn artifact(conversation: &str, id: &str, chain: Chain, parser: &ParserStamp) -> Artifact {
    let kind = chain.kind.unwrap_or_else(|| "text/plain".to_owned());
    // The type of an Artifact is a media type in every known case. Another value stays the type
    // and does not become a media type nobody can read.
    let media_type = if MediaType::parse(&kind).is_ok() {
        kind.clone()
    } else {
        "text/plain".to_owned()
    };
    let versions = chain
        .built
        .into_iter()
        .map(|built| ArtifactVersion {
            previous_external_id: built.previous,
            location: built.version.clone(),
            external_id: built.version,
            media_type: media_type.clone(),
            declared_sha256: None,
            bytes: built.text.map(String::into_bytes),
            embedded: true,
            raw: built.raw,
            parser: parser.clone(),
            unknown_fields: Vec::new(),
        })
        .collect();
    Artifact {
        external_id: id.to_owned(),
        artifact_type: kind,
        title: chain.title,
        language: chain.language,
        project_external_id: None,
        conversation_external_id: Some(conversation.to_owned()),
        message_external_id: None,
        versions,
        location: String::new(),
        raw: Value::Null,
        parser: parser.clone(),
        unknown_fields: Vec::new(),
    }
}

/// The parent of each message by index. An export without parents is one line of messages.
fn parents(messages: &[Message]) -> Vec<Option<usize>> {
    if messages
        .iter()
        .all(|message| message.parent_external_id.is_none())
    {
        return (0..messages.len())
            .map(|index| index.checked_sub(1))
            .collect();
    }
    let index: HashMap<&str, usize> = messages
        .iter()
        .enumerate()
        .map(|(index, message)| (message.external_id.as_str(), index))
        .collect();
    messages
        .iter()
        .map(|message| {
            message
                .parent_external_id
                .as_deref()
                .and_then(|parent| index.get(parent).copied())
        })
        .collect()
}

/// The newest version on the way from `message` to the root.
fn previous(
    chain: &Chain,
    message: usize,
    parents: &[Option<usize>],
    steps: &mut usize,
) -> Option<usize> {
    if chain.newest.is_empty() {
        return None;
    }
    let mut at = Some(message);
    while let Some(current) = at {
        *steps = steps.checked_sub(1)?;
        if let Some(found) = chain.newest.get(&current) {
            return Some(*found);
        }
        at = parents.get(current).copied().flatten();
    }
    None
}

/// `text` with its only occurrence of `old` replaced, when there is exactly one and it fits.
fn replace_once(text: &str, old: &str, new: &str, room: usize) -> Option<String> {
    if old.is_empty() {
        return None;
    }
    let (before, after) = text.split_once(old)?;
    let overlaps = text.rfind(old) != Some(before.len());
    let length = before
        .len()
        .checked_add(new.len())?
        .checked_add(after.len())?;
    (!overlaps && length <= room).then(|| [before, new, after].concat())
}

enum Called<'a> {
    Operation(Operation<'a>),
    /// A call of the Artifact tool that names no Artifact.
    Unreadable,
    OtherTool,
}

fn called(raw: &Value, message: usize, version: String) -> Called<'_> {
    if raw.get("name").and_then(Value::as_str) != Some("artifacts") {
        return Called::OtherTool;
    }
    let Some(input) = raw.get("input").and_then(Value::as_object) else {
        return Called::Unreadable;
    };
    let text = |name: &str| input.get(name).and_then(Value::as_str);
    let Some(artifact) = text("id").filter(|id| !id.is_empty()) else {
        return Called::Unreadable;
    };
    let action = match text("command") {
        Some("create" | "rewrite") => text("content").map(Action::Whole),
        Some("update") => match (text("old_str"), text("new_str")) {
            (Some(old), Some(new)) => Some(Action::Replace { old, new }),
            _ => None,
        },
        _ => None,
    }
    .unwrap_or(Action::Unreadable);
    // The text is the blob of the version, so the record beside it does not repeat it.
    let raw: Map<String, Value> = input
        .iter()
        .filter(|(name, _)| name.as_str() != "content")
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    Called::Operation(Operation {
        message,
        artifact,
        version,
        action,
        kind: text("type").filter(|kind| !kind.is_empty()),
        title: text("title").map(str::to_owned),
        language: text("language"),
        raw: Value::Object(raw),
    })
}

/// Finds every `<antArtifact>` element of an answer.
fn inline<'a>(
    markdown: &'a str,
    message: usize,
    version: &str,
    operations: &mut Vec<Operation<'a>>,
) {
    let mut rest = markdown;
    let mut index = 0_usize;
    while let Some((_, after)) = rest.split_once("<antArtifact ") {
        rest = after;
        let Some((attributes, body)) = opening(after) else {
            continue;
        };
        let Some(artifact) = attribute(attributes, "identifier").filter(|id| !id.is_empty()) else {
            // Prose that mentions the element is not an Artifact.
            continue;
        };
        let (content, next) = match body.split_once("</antArtifact>") {
            Some((content, next)) => (Some(content), next),
            None => (None, body),
        };
        rest = next;
        operations.push(Operation {
            message,
            artifact,
            version: format!("{version}.{index}"),
            action: content.map_or(Action::Unreadable, Action::Whole),
            kind: attribute(attributes, "type").filter(|kind| !kind.is_empty()),
            title: attribute(attributes, "title").map(unescape),
            language: attribute(attributes, "language"),
            raw: json!({"element": "antArtifact", "id": artifact}),
        });
        index += 1;
    }
}

/// Splits an opening tag at the `>` that is outside its quotes.
fn opening(text: &str) -> Option<(&str, &str)> {
    let mut quoted = false;
    for (index, byte) in text.bytes().enumerate() {
        match byte {
            b'"' => quoted = !quoted,
            b'>' if !quoted => return Some((text.get(..index)?, text.get(index + 1..)?)),
            _ => {}
        }
    }
    None
}

/// The raw value of `name="..."`.
fn attribute<'a>(attributes: &'a str, name: &str) -> Option<&'a str> {
    let mut rest = attributes;
    loop {
        let (key, after) = rest.split_once("=\"")?;
        let (value, next) = after.split_once('"')?;
        if key.trim() == name {
            return Some(value);
        }
        rest = next;
    }
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&amp;", "&")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_passage_is_replaced_only_when_it_stands_once() {
        assert_eq!(
            replace_once("a b c", "b", "x", 100).as_deref(),
            Some("a x c")
        );
        assert_eq!(replace_once("a b b", "b", "x", 100), None);
        assert_eq!(replace_once("aaa", "aa", "x", 100), None, "overlapping");
        assert_eq!(replace_once("a", "b", "x", 100), None);
        assert_eq!(replace_once("a", "", "x", 100), None);
        assert_eq!(replace_once("a b c", "b", "long", 4), None);
    }

    #[test]
    fn an_element_is_read_with_its_quoted_attributes() {
        let (attributes, body) =
            opening("identifier=\"a\" title=\"1 > 0\">x").expect("the tag closes");
        assert_eq!(attribute(attributes, "title"), Some("1 > 0"));
        assert_eq!(attribute(attributes, "language"), None);
        assert_eq!(body, "x");
        assert_eq!(unescape("&amp;lt;"), "&lt;");
    }
}
